import gzip
import json
from collections.abc import Callable, Iterator
from importlib.metadata import PackageNotFoundError, version
from typing import Any
from unittest.mock import patch

import httpx
import pytest

from pyscopedb import (
    APIError,
    AppendResult,
    CatalogResult,
    CatalogSnapshot,
    Client,
    DiagnosticAnnotation,
    ProtocolError,
    StatementCancelled,
    StatementFailed,
    StatementTimeoutDetails,
    TableStats,
    TransportError,
    WaitTimeoutError,
)
from pyscopedb._client import _sdk_version

STATEMENT_ID = "01940000-0000-7000-8000-000000000001"


def snapshot(status: str = "pending", **extra: Any) -> dict[str, Any]:
    return {
        "statement_id": STATEMENT_ID,
        "created_at": "2026-01-01T00:00:00Z",
        "status": status,
        "progress": {"total_percentage": 0, "nanos_from_submitted": 0},
        **extra,
    }


def finished(
    fields: list[tuple[str, str]] | None = None,
    rows: list[list[str | None]] | None = None,
    **extra: Any,
) -> dict[str, Any]:
    if fields is None:
        fields = [("ready", "int")]
    if rows is None:
        rows = [["1"]]
    return snapshot(
        "finished",
        **extra,
        result_set={
            "metadata": {
                "fields": [{"name": name, "data_type": kind} for name, kind in fields],
                "num_rows": len(rows),
            },
            "format": "json",
            "rows": rows,
        },
    )


@pytest.fixture
def make_client() -> Iterator[Callable[..., Client]]:
    clients = []

    def create(handler: Callable[[httpx.Request], httpx.Response], **options: Any) -> Client:
        http = httpx.Client(transport=httpx.MockTransport(handler))
        client = Client("https://example.com/service", http_client=http, **options)
        clients.append((client, http))
        return client

    yield create
    for client, http in clients:
        client.close()
        http.close()


def test_sdk_version_without_package_metadata() -> None:
    with patch("pyscopedb._client.version", side_effect=PackageNotFoundError):
        assert _sdk_version() == "dev"


def test_query_uses_current_protocol_and_caches_terminal_response(make_client: Any) -> None:
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.headers["authorization"] == "Bearer test-key"
        assert request.headers["x-scopedb-client"] == f"pyscopedb/{version('pyscopedb')}"
        if request.method == "POST":
            assert request.url.path == "/service/v1/statements"
            body = gzip.decompress(request.content)
            assert "x-scopedb-uncompressed-content-length" not in request.headers
            assert json.loads(body) == {
                "statement": "SELECT 1 AS ready",
                "format": "json",
                "timeout_seconds": 30,
            }
            return httpx.Response(202, json=snapshot())
        assert request.url.path == f"/service/v1/statements/{STATEMENT_ID}"
        assert not request.url.query
        return httpx.Response(200, json=finished())

    client = make_client(handler, api_key="test-key")
    handle = client.submit("SELECT 1 AS ready", max_elapsed_seconds=30)
    cached = handle.snapshot()
    cached["status"] = "cancelled"
    assert handle.snapshot()["status"] == "pending"
    assert handle.wait().first() == {"ready": 1}
    assert handle.wait().to_values() == [[1]]
    assert handle.cancel() == {"statement_id": STATEMENT_ID, "status": "finished"}
    assert len(requests) == 2


@pytest.mark.parametrize("delivery", [{}, {"delivery": "inline"}])
def test_query_accepts_immediate_results_without_polling(make_client: Any, delivery: Any) -> None:
    payload = finished()
    payload["result_set"].update(delivery)
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.method)
        return httpx.Response(200, json=payload)

    assert make_client(handler).query("SELECT 1 AS ready").to_objects() == [{"ready": 1}]
    assert calls == ["POST"]


def chunked(*counts: int) -> dict[str, Any]:
    payload = finished()
    result = payload["result_set"]
    del result["rows"]
    result["metadata"]["num_rows"] = sum(counts)
    result.update(
        delivery="chunked",
        chunks=[{"num_rows": count, "uncompressed_bytes": 32} for count in counts],
    )
    return payload


@pytest.mark.parametrize("immediate", [False, True])
@pytest.mark.parametrize("empty", [False, True])
def test_chunked_delivery(make_client: Any, immediate: bool, empty: bool) -> None:
    manifest = chunked() if empty else chunked(1, 2)
    rows = [] if empty else [["1"], [None], ["3"]]
    expected = finished(rows=rows)
    expected["result_set"]["delivery"] = "inline"
    base = "/service/v1/statements"
    path = f"{base}/{STATEMENT_ID}"
    calls = []
    replies = [manifest if immediate else snapshot()]
    if not immediate:
        replies.append(manifest)
    if not empty:
        replies.extend([{"rows": rows[:1]}, {"rows": rows[1:]}])

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        assert not request.url.query
        body = replies.pop(0)
        status = 202 if request.method == "POST" and body.get("status") == "pending" else 200
        return httpx.Response(status, json=body)

    handle = make_client(handler).submit("SELECT ready")
    assert calls == [("POST", base)]
    summary = {"statement_id": STATEMENT_ID, "status": "finished"}
    if immediate:
        assert handle.snapshot() is None
        assert handle.cancel() == summary
        assert calls == [("POST", base)]
        assert handle.refresh() == expected
    assert handle.wait().to_values() == ([] if empty else [[1], [None], [3]])
    assert handle.snapshot() == expected
    assert handle.refresh() == expected
    assert handle.cancel() == summary
    expected_calls = [("POST", base)]
    if not immediate:
        expected_calls.append(("GET", path))
    if not empty:
        expected_calls.extend([("GET", path + "/chunks/0"), ("GET", path + "/chunks/1")])
    assert calls == expected_calls


@pytest.mark.parametrize("failure", ["between", "read_timeout", "late_final", "http_503"])
def test_chunk_failure_preserves_manifest_for_retry(
    make_client: Any, monkeypatch: Any, failure: str
) -> None:
    clock = [0.0]
    monkeypatch.setattr("pyscopedb._client.time.monotonic", lambda: clock[0])
    path = f"/service/v1/statements/{STATEMENT_ID}"
    calls = []
    retry = False

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == path:
            assert request.extensions["timeout"]["read"] == 4
            clock[0] += 2
            return httpx.Response(200, json=chunked(1, 1))
        if request.url.path == path + "/chunks/0":
            if not retry:
                assert request.extensions["timeout"]["read"] == 3
                clock[0] += 3 if failure == "between" else 1
            return httpx.Response(200, json={"rows": [["1"]]})
        assert request.url.path == path + "/chunks/1"
        if not retry:
            assert request.extensions["timeout"]["read"] == 2
            if failure == "http_503":
                return httpx.Response(
                    503, json={"error": {"code": "service_unavailable", "message": "busy"}}
                )
            clock[0] += 3
            if failure == "read_timeout":
                raise httpx.ReadTimeout("read timed out", request=request)
        return httpx.Response(200, json={"rows": [["2"]]})

    handle = make_client(handler, timeout=4).statement_handle(STATEMENT_ID)
    with pytest.raises(APIError if failure == "http_503" else WaitTimeoutError) as caught:
        handle.wait(timeout=5)
    assert caught.value.statement_id == STATEMENT_ID
    assert handle.snapshot() is None
    chunks = [path + "/chunks/0", path + "/chunks/1"]
    assert calls == [path, *(chunks[:1] if failure == "between" else chunks)]
    calls.clear()
    retry = True
    assert handle.wait().to_values() == [[1], [2]]
    assert calls == chunks


@pytest.mark.parametrize(
    "change",
    [
        {"delivery": "unknown", "rows": [["1"]]},
        {"delivery": None, "rows": [["1"]]},
        {"format": "csv"},
        {"metadata": {"fields": {}, "num_rows": 1}},
        {"metadata": {"fields": [], "num_rows": True}},
        {"metadata": {"fields": [], "num_rows": -1}},
        {"chunks": {}},
        {"chunks": [None]},
        {"chunks": [{"num_rows": 2, "uncompressed_bytes": 0}]},
        {"chunks": [{"num_rows": -1, "uncompressed_bytes": 0}]},
        {"chunks": [{"num_rows": True, "uncompressed_bytes": 0}]},
        {"chunks": [{"num_rows": 1, "uncompressed_bytes": -1}]},
        {"chunks": [{"num_rows": 1, "uncompressed_bytes": False}]},
    ],
)
def test_invalid_result_delivery_on_submission(make_client: Any, change: Any) -> None:
    payload = chunked(1)
    payload["result_set"].update(change)

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        return httpx.Response(200, json=payload)

    with pytest.raises(ProtocolError) as caught:
        make_client(handler).submit("SELECT 1")
    assert caught.value.statement_id == STATEMENT_ID
    assert caught.value.outcome == "unknown"


@pytest.mark.parametrize(
    "payload",
    [[], {}, {"rows": {}}, {"rows": []}, {"rows": ["1"]}, {"rows": [[]]}, {"rows": [[1]]}],
)
def test_invalid_chunk_rows_preserve_pending_result(make_client: Any, payload: Any) -> None:
    replies = iter([chunked(1), payload, {"rows": [["1"]]}])
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        return httpx.Response(200, json=next(replies))

    handle = make_client(handler).submit("SELECT 1")
    with pytest.raises(ProtocolError, match="invalid statement result set") as caught:
        handle.refresh()
    assert caught.value.statement_id == STATEMENT_ID
    assert handle.snapshot() is None
    assert handle.refresh()["result_set"]["rows"] == [["1"]]
    base = "/service/v1/statements"
    assert calls == [("POST", base)] + [("GET", f"{base}/{STATEMENT_ID}/chunks/0")] * 2


def test_submission_keeps_server_confirmed_id_on_invalid_result(make_client: Any) -> None:
    payload = finished()
    payload["result_set"]["metadata"]["num_rows"] = 2
    client = make_client(lambda _: httpx.Response(200, json=payload))
    with pytest.raises(ProtocolError) as caught:
        client.submit("SELECT 1")
    assert caught.value.statement_id == STATEMENT_ID
    assert caught.value.outcome == "unknown"


def test_statement_ids_are_opaque(make_client: Any) -> None:
    signed_id = STATEMENT_ID + "." + "a" * 64

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(202, json=snapshot(statement_id=signed_id))
        assert request.url.path == f"/service/v1/statements/{signed_id}"
        return httpx.Response(200, json=finished(statement_id=signed_id))

    client = make_client(handler)
    handle = client.submit("SELECT 1 AS ready")
    assert handle.statement_id == signed_id
    assert handle.snapshot() == snapshot(statement_id=signed_id)
    assert handle.wait().first() == {"ready": 1}
    assert client.statement_handle(signed_id).statement_id == signed_id


@pytest.mark.parametrize("status", ["cancelled", "finished"])
def test_resume_and_cancel_use_existing_statement(make_client: Any, status: str) -> None:
    requests = []
    running = snapshot("running")
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        requests.append(request)
        if request.url.path.endswith("/cancel"):
            assert request.headers["x-scopedb-client"] == f"pyscopedb/{version('pyscopedb')}"
            assert request.method == "POST"
            assert not request.url.query
            return httpx.Response(200, json={"statement_id": STATEMENT_ID, "status": status})
        assert request.method == "GET"
        return httpx.Response(200, json=running if calls == 1 else finished())

    handle = make_client(handler).statement_handle(STATEMENT_ID)
    assert handle.snapshot() is None
    assert handle.refresh()["status"] == "running"
    assert handle.cancel() == {"statement_id": STATEMENT_ID, "status": status}
    assert handle.snapshot() == running
    if status == "cancelled":
        with pytest.raises(StatementCancelled) as caught:
            handle.wait()
        assert caught.value.statement_id == STATEMENT_ID
        assert len(requests) == 2
    else:
        assert handle.wait().first() == {"ready": 1}
        assert len(requests) == 3


@pytest.mark.parametrize("cached", [False, True])
def test_slim_cancelled_preserves_snapshot(make_client: Any, cached: bool) -> None:
    summary = {"statement_id": STATEMENT_ID, "status": "cancelled"}
    path = f"/service/v1/statements/{STATEMENT_ID}"
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append((request.method, request.url.path))
        return httpx.Response(200, json=snapshot("running") if request.method == "GET" else summary)

    handle = make_client(handler).statement_handle(STATEMENT_ID)
    previous = handle.refresh() if cached else None
    result = handle.cancel()
    assert result == summary
    result["status"] = "finished"
    assert handle.cancel() == summary
    assert handle.snapshot() == previous
    with pytest.raises(StatementCancelled) as caught:
        handle.wait()
    assert caught.value.statement_id == STATEMENT_ID
    assert requests == ([("GET", path)] if cached else []) + [("POST", path + "/cancel")]


@pytest.mark.parametrize("status", ["finished", "failed"])
def test_wait_fetches_details_after_slim_cancel(make_client: Any, status: str) -> None:
    summary = {"statement_id": STATEMENT_ID, "status": status}
    payload = (
        finished()
        if status == "finished"
        else snapshot("failed", error={"message": "execution failed", "code": "query_error"})
    )
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append((request.method, request.url.path))
        return httpx.Response(200, json=summary if request.method == "POST" else payload)

    handle = make_client(handler).statement_handle(STATEMENT_ID)
    assert handle.cancel() == summary
    assert handle.cancel() == summary
    assert handle.snapshot() is None
    if status == "finished":
        assert handle.wait().first() == {"ready": 1}
    else:
        with pytest.raises(StatementFailed, match="execution failed") as caught:
            handle.wait()
        assert caught.value.code == "query_error"
        assert caught.value.statement_id == STATEMENT_ID
    path = f"/service/v1/statements/{STATEMENT_ID}"
    assert requests == [("POST", path + "/cancel"), ("GET", path)]


@pytest.mark.parametrize(
    "payload",
    [
        [],
        {"statement_id": "01940000-0000-7000-8000-000000000002", "status": "cancelled"},
        {"statement_id": "invalid", "status": "cancelled"},
        {"statement_id": 1, "status": "cancelled"},
        {"status": "cancelled"},
        {"statement_id": STATEMENT_ID, "status": "running"},
        {"statement_id": STATEMENT_ID, "status": []},
        {"statement_id": STATEMENT_ID},
    ],
)
def test_malformed_cancel_response_is_rejected(make_client: Any, payload: Any) -> None:
    handle = make_client(lambda _: httpx.Response(200, json=payload)).statement_handle(STATEMENT_ID)
    with pytest.raises(ProtocolError, match="invalid statement cancellation response") as caught:
        handle.cancel()
    assert caught.value.statement_id == STATEMENT_ID


def test_statement_failure_preserves_unknown_server_code(make_client: Any) -> None:
    payload = snapshot(
        "failed",
        error={"code": "future_error", "message": "execution failed", "details": {"limit": 12}},
    )
    client = make_client(lambda _: httpx.Response(200, json=payload))
    with pytest.raises(StatementFailed, match="execution failed") as caught:
        client.query("SELECT 1")
    assert caught.value.code == "future_error"
    assert caught.value.details == {"limit": 12}
    assert caught.value.statement_id == STATEMENT_ID


def test_local_wait_timeout_preserves_handle_and_does_not_cancel(
    make_client: Any, monkeypatch: Any
) -> None:
    clock = [100.0]
    methods = []

    def sleep(seconds: float) -> None:
        clock[0] += seconds

    def handler(request: httpx.Request) -> httpx.Response:
        methods.append(request.method)
        return httpx.Response(200, json=snapshot("running"))

    monkeypatch.setattr("pyscopedb._client.time.monotonic", lambda: clock[0])
    monkeypatch.setattr("pyscopedb._client.time.sleep", sleep)
    handle = make_client(handler).statement_handle(STATEMENT_ID)
    with pytest.raises(WaitTimeoutError) as caught:
        handle.wait(timeout=0.25)
    assert caught.value.statement_id == STATEMENT_ID
    assert clock[0] == 100.25
    assert methods == ["GET", "GET", "GET"]
    assert handle.snapshot()["status"] == "running"


def test_failed_observation_preserves_cache_and_can_be_resumed(make_client: Any) -> None:
    replies = iter(
        [
            httpx.Response(200, json=snapshot("running")),
            httpx.Response(503, json={"error": {"code": "service_unavailable", "message": "busy"}}),
            httpx.Response(200, json=finished()),
        ]
    )
    handle = make_client(lambda _: next(replies)).statement_handle(STATEMENT_ID)
    handle.refresh()
    with pytest.raises(APIError) as caught:
        handle.wait()
    assert caught.value.statement_id == STATEMENT_ID
    assert handle.snapshot()["status"] == "running"
    assert handle.wait().to_values() == [[1]]


def test_result_conversion_preserves_integer_and_timestamp_precision(make_client: Any) -> None:
    timestamp = "2026-01-01T00:00:00.123456789Z"
    fields = [
        ("signed", "int"),
        ("unsigned", "uint"),
        ("time", "timestamp"),
        ("ok", "boolean"),
        ("nested", "object"),
        ("missing", "string"),
    ]
    wire_row = [str(-(2**63)), str(2**64 - 1), timestamp, "true", '{"n": 1}', None]
    client = make_client(lambda _: httpx.Response(200, json=finished(fields, [wire_row])))
    result = client.query("SELECT ...")
    assert result.num_rows == 1
    assert result.raw_rows == (tuple(wire_row),)
    assert result.to_values() == [[-(2**63), 2**64 - 1, timestamp, True, '{"n": 1}', None]]


def test_duplicate_columns_do_not_discard_values(make_client: Any) -> None:
    client = make_client(
        lambda _: httpx.Response(200, json=finished([("x", "int"), ("x", "int")], [["1", "2"]]))
    )
    result = client.query("SELECT 1 AS x, 2 AS x")
    assert result.to_values() == [[1, 2]]
    with pytest.raises(ValueError, match="duplicate"):
        result.to_objects()
    with pytest.raises(ValueError, match="duplicate"):
        result.first()


@pytest.mark.parametrize(
    "kind,cell", [("uint", "-1"), ("int", str(2**63)), ("int", "1.5"), ("boolean", "yes")]
)
def test_invalid_primitive_cells_are_reported(make_client: Any, kind: str, cell: str) -> None:
    result = make_client(
        lambda _: httpx.Response(200, json=finished([("value", kind)], [[cell]]))
    ).query("SELECT ...")
    with pytest.raises(ProtocolError, match="column 'value'"):
        result.to_values()


@pytest.mark.parametrize(
    "payload",
    [
        {**finished(), "statement_id": "01940000-0000-7000-8000-000000000002"},
        snapshot("unexpected"),
        snapshot("finished", result_set={"format": "json"}),
        snapshot("failed", error={"message": "missing code"}),
    ],
)
def test_malformed_observation_is_rejected(make_client: Any, payload: Any) -> None:
    handle = make_client(lambda _: httpx.Response(200, json=payload)).statement_handle(STATEMENT_ID)
    with pytest.raises(ProtocolError) as caught:
        handle.refresh()
    assert caught.value.statement_id == STATEMENT_ID
    assert handle.snapshot() is None


def test_append_encodes_rows_and_url_segments(make_client: Any) -> None:
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.method == "POST"
        assert (
            request.url.raw_path
            == b"/service/v1/catalog/databases/scopedb/schemas/public/tables/a%2Fb%3F%23/ingest"
        )
        assert request.headers["content-type"] == "application/x-ndjson"
        assert request.headers["x-scopedb-client"] == f"pyscopedb/{version('pyscopedb')}"
        assert gzip.decompress(request.content) == '{"name":"测试"}\n{"name":"next"}\n'.encode()
        return httpx.Response(200, json={"status": "committed", "num_rows_inserted": 2})

    result = make_client(handler).table("a/b?#").append(iter([{"name": "测试"}, {"name": "next"}]))
    assert result.num_rows_inserted == 2
    assert len(requests) == 1


@pytest.mark.parametrize(
    "name,options,path",
    [
        ("events", {}, b"scopedb/schemas/public/tables/events/stats"),
        (
            "events#1",
            {"database": "a/b", "schema": "x ?"},
            b"a%2Fb/schemas/x%20%3F/tables/events%231/stats",
        ),
    ],
)
def test_table_stats(make_client: Any, name: str, options: dict[str, str], path: bytes) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.raw_path == b"/service/v1/catalog/databases/" + path
        return httpx.Response(
            200, json={"num_rows": 9, "compressed_bytes": 20, "uncompressed_bytes": 40}
        )

    assert make_client(handler).table(name, **options).stats() == TableStats(9, 20, 40)


@pytest.mark.parametrize(
    "payload,expected",
    [
        (
            {"num_rows": None, "compressed_bytes": None, "uncompressed_bytes": None},
            TableStats(0, 0, 0),
        ),
        ({"num_rows": 8, "compressed_bytes": None, "uncompressed_bytes": 17}, TableStats(8, 0, 17)),
    ],
)
def test_table_stats_maps_nulls_to_zero(
    make_client: Any, payload: Any, expected: TableStats
) -> None:
    table = make_client(lambda _: httpx.Response(200, json=payload)).table("events")
    assert table.stats() == expected


@pytest.mark.parametrize(
    "payload",
    [
        [],
        {"num_rows": 1, "compressed_bytes": 2},
        {"num_rows": False, "compressed_bytes": 2, "uncompressed_bytes": 3},
        {"num_rows": 1, "compressed_bytes": 2.0, "uncompressed_bytes": 3},
        {"num_rows": 1, "compressed_bytes": 2, "uncompressed_bytes": "3"},
        {"num_rows": -1, "compressed_bytes": 2, "uncompressed_bytes": 3},
    ],
)
def test_invalid_table_stats(make_client: Any, payload: Any) -> None:
    table = make_client(lambda _: httpx.Response(200, json=payload)).table("events")
    with pytest.raises(ProtocolError):
        table.stats()


@pytest.mark.parametrize("status,code", [(403, "forbidden"), (404, "not_found")])
def test_table_stats_http_error(make_client: Any, status: int, code: str) -> None:
    payload = {"error": {"code": code, "message": "table unavailable"}}
    table = make_client(lambda _: httpx.Response(status, json=payload)).table("events")
    with pytest.raises(APIError) as caught:
        table.stats()
    assert caught.value.http_status == status
    assert caught.value.code == code
    assert caught.value.outcome is None


@pytest.mark.parametrize(
    "rows",
    [[], [1], [{1: "invalid key"}], [{"value": float("nan")}], [{"x": "a" * (8 * 1024 * 1024)}]],
)
def test_invalid_append_fails_before_any_network_request(make_client: Any, rows: Any) -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        pytest.fail("invalid batch must not send a request")

    with pytest.raises(ValueError):
        make_client(handler).table("events").append(rows)


def test_row_count_bound_stops_an_unbounded_source_without_sending(make_client: Any) -> None:
    consumed = [0]

    def rows() -> Iterator[dict[str, Any]]:
        while True:
            consumed[0] += 1
            yield {}

    def handler(_: httpx.Request) -> httpx.Response:
        pytest.fail("oversized batch must not send a request")

    with pytest.raises(ValueError, match="200000 rows"):
        make_client(handler).table("events").append(rows())
    assert consumed[0] == 200001


@pytest.mark.parametrize(
    "payload",
    [
        {"num_rows_inserted": 1},
        {"status": "committed", "num_rows_inserted": 1},
    ],
)
def test_append_accepts_modern_and_transitional_confirmation(
    make_client: Any, payload: dict[str, Any]
) -> None:
    result = (
        make_client(lambda _: httpx.Response(200, json=payload)).table("events").append([{"id": 1}])
    )
    assert result == AppendResult(1)


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, json={"status": "committed", "num_rows_inserted": 0}),
        httpx.Response(200, json={"status": "unknown", "num_rows_inserted": 1}),
        httpx.Response(200, json={"status": None, "num_rows_inserted": 1}),
        httpx.Response(201, json={"num_rows_inserted": 1}),
        httpx.Response(200, content=b"invalid JSON"),
    ],
)
def test_ambiguous_success_response_does_not_confirm_append(
    make_client: Any, response: httpx.Response
) -> None:
    with pytest.raises(ProtocolError) as caught:
        make_client(lambda _: response).table("events").append([{"id": 1}])
    assert caught.value.outcome == "unknown"


@pytest.mark.parametrize(
    ("status", "body", "expected_outcome", "expected_code"),
    [
        (
            400,
            {"error": {"code": "bad_request", "message": "bad rows", "details": {"col": "id"}}},
            "rejected",
            "bad_request",
        ),
        (
            401,
            {"error": {"code": "unauthorized", "message": "missing key"}},
            "rejected",
            "unauthorized",
        ),
        (403, {"error": {"code": "forbidden", "message": "denied"}}, "rejected", "forbidden"),
        (
            413,
            {
                "error": {
                    "code": "payload_too_large",
                    "message": "request body exceeds maximum allowed size",
                    "details": {"status": "rejected", "dimension": "bytes"},
                }
            },
            "rejected",
            "payload_too_large",
        ),
        (
            429,
            {"error": {"code": "payload_too_large", "message": "mismatched"}},
            "unknown",
            "payload_too_large",
        ),
        (
            429,
            {"error": {"code": "too_many_requests", "message": "busy"}},
            "rejected",
            "too_many_requests",
        ),
        (
            408,
            {"error": {"code": "request_timeout", "message": "slow"}},
            "rejected",
            "request_timeout",
        ),
        (
            503,
            {"error": {"code": "service_unavailable", "message": "down"}},
            "unknown",
            "service_unavailable",
        ),
        (
            429,
            {"error": {"code": "bad_request", "message": "mismatched"}},
            "unknown",
            "bad_request",
        ),
        (
            400,
            {"error": {"code": "invalid_request", "message": "legacy code"}},
            "unknown",
            "invalid_request",
        ),
        (400, {"code": "bad_request", "message": "legacy unwrapped"}, "unknown", None),
    ],
)
def test_api_error_classifies_modern_and_legacy_envelopes(
    make_client: Any,
    status: int,
    body: dict[str, Any],
    expected_outcome: str,
    expected_code: str | None,
) -> None:
    envelope = {**body, "request_id": "body-id"}
    client = make_client(
        lambda _: httpx.Response(status, json=envelope, headers={"x-request-id": "header-id"})
    )
    with pytest.raises(APIError) as caught:
        client.table("events").append([{"id": "bad"}])
    assert caught.value.outcome == expected_outcome
    assert caught.value.code == expected_code
    assert caught.value.retryable is (expected_outcome == "rejected" and status == 429)
    assert caught.value.http_status == status
    assert caught.value.request_id == "body-id"


def test_malformed_gateway_error_remains_an_unknown_mutation(make_client: Any) -> None:
    client = make_client(lambda _: httpx.Response(502, json={"details": {"status": {}}}))
    with pytest.raises(APIError) as caught:
        client.table("events").append([{"id": 1}])
    assert caught.value.outcome == "unknown"
    assert caught.value.http_status == 502


@pytest.mark.parametrize("operation", ["append", "submit"])
def test_transport_failure_of_mutation_is_unknown_and_never_retried(
    make_client: Any, operation: str
) -> None:
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        raise httpx.ReadTimeout("no response", request=request)

    client = make_client(handler)
    with pytest.raises(TransportError) as caught:
        if operation == "append":
            client.table("events").append([{"id": 1}])
        else:
            client.submit("SELECT 1")
    assert caught.value.outcome == "unknown"
    if operation == "submit":
        assert caught.value.statement_id is None
    assert len(calls) == 1


def test_gateway_failure_and_redirect_are_not_replayed(make_client: Any) -> None:
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(307, headers={"location": "https://other.example/"})

    with pytest.raises(APIError) as caught:
        make_client(handler).table("events").append([{"id": 1}])
    assert caught.value.outcome == "unknown"
    assert len(calls) == 1


def test_client_resource_ownership() -> None:
    with httpx.Client(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json=finished()))
    ) as http:
        with Client("https://example.com", http_client=http) as client:
            assert client.query("SELECT 1").first() == {"ready": 1}
        assert not http.is_closed
        with pytest.raises(RuntimeError, match="closed"):
            client.query("SELECT 1")


def test_typed_error_views_retry_after_and_submit_status(make_client: Any) -> None:
    responses = [
        httpx.Response(
            200,
            json=snapshot(
                "failed",
                error={
                    "code": "statement_timeout",
                    "message": "estimated",
                    "details": {
                        "timeout_seconds": 30.0,
                        "estimated_seconds": 120.5,
                    },
                },
            ),
        ),
        httpx.Response(
            200,
            json=snapshot(
                "failed",
                error={
                    "code": "statement_timeout",
                    "message": "elapsed",
                    "details": {"timeout_seconds": 10.0},
                },
            ),
        ),
        httpx.Response(
            200,
            json=snapshot(
                "failed",
                error={
                    "code": "bad_request",
                    "message": "unknown column",
                    "details": {"annotations": [{"start": 7, "end": 11, "message": "not found"}]},
                },
            ),
        ),
        httpx.Response(
            429,
            json={"error": {"code": "too_many_requests", "message": "busy"}},
            headers={"retry-after": "2.5"},
        ),
        httpx.Response(
            408,
            json={"error": {"code": "request_timeout", "message": "slow body"}},
        ),
        httpx.Response(200, json=snapshot("pending")),
        httpx.Response(202, json=snapshot("running")),
        httpx.Response(
            503,
            json={"error": {"code": "service_unavailable", "message": "draining"}},
        ),
    ]
    client = make_client(lambda _: responses.pop(0))

    with pytest.raises(StatementFailed) as caught_est:
        client.query("SELECT 1")
    assert caught_est.value.statement_timeout() == StatementTimeoutDetails(
        timeout_seconds=30.0, estimated_seconds=120.5
    )
    assert not caught_est.value.retryable

    with pytest.raises(StatementFailed) as caught_elapsed:
        client.query("SELECT 1")
    assert caught_elapsed.value.statement_timeout() == StatementTimeoutDetails(
        timeout_seconds=10.0, estimated_seconds=None
    )

    with pytest.raises(StatementFailed) as caught_bad:
        client.query("SELECT oops")
    assert caught_bad.value.diagnostic_annotations() == [
        DiagnosticAnnotation(start=7, end=11, message="not found")
    ]

    with pytest.raises(APIError) as caught_429:
        client.table("events").append([{"id": 1}])
    assert caught_429.value.outcome == "rejected"
    assert caught_429.value.retryable is True
    assert caught_429.value.retry_after == 2.5

    with pytest.raises(APIError) as caught_submit_408:
        client.submit("SELECT 1")
    assert caught_submit_408.value.outcome == "unknown"
    assert caught_submit_408.value.retryable is False

    with pytest.raises(ProtocolError) as caught_status:
        client.submit("SELECT 1")
    assert caught_status.value.outcome == "unknown"

    with pytest.raises(APIError) as caught_query_poll:
        client.query("SELECT 1")
    assert caught_query_poll.value.statement_id == STATEMENT_ID
    assert caught_query_poll.value.retryable is False
    assert caught_query_poll.value.transient is True
    assert caught_query_poll.value.operation == "query"


def test_wait_skips_sleep_after_long_poll_and_sleeps_remainder_on_fast_reply(
    make_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = [100.0]
    sleeps: list[float] = []

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr("pyscopedb._client.time.monotonic", lambda: clock[0])
    monkeypatch.setattr("pyscopedb._client.time.sleep", sleep)

    poll_durations = iter([1.0, 0.02, 0.0, 0.0])
    responses = iter(
        [
            httpx.Response(200, json=snapshot("running")),
            httpx.Response(200, json=snapshot("running")),
            httpx.Response(200, json=snapshot("running")),
            httpx.Response(200, json=finished()),
        ]
    )

    def handler(_request: httpx.Request) -> httpx.Response:
        clock[0] += next(poll_durations)
        return next(responses)

    handle = make_client(handler).statement_handle(STATEMENT_ID)
    assert handle.wait().to_values() == [[1]]
    assert sleeps == [pytest.approx(0.08), pytest.approx(0.1)]


@pytest.mark.parametrize(
    "endpoint",
    [
        "example.com",
        "ftp://example.com",
        "https://user:pass@example.com",
        "https://example.com?token=secret",
        "https://example.com#path",
    ],
)
def test_invalid_endpoint_is_rejected(endpoint: str) -> None:
    with pytest.raises(ValueError):
        Client(endpoint)


@pytest.mark.parametrize("name", ["", ".", ".."])
def test_dot_resource_names_are_rejected(make_client: Any, name: str) -> None:
    client = make_client(lambda _: httpx.Response(200))
    with pytest.raises(ValueError):
        client.table(name)


def test_catalog_conditional_edits_preserve_unknown_fields(make_client: Any) -> None:
    original = {
        "name": "audit/logs",
        "columns": [{"name": "id", "data_type": "int", "future_option": True}],
    }
    edited = {**original, "comment": "audit"}
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.method)
        path = b"/service/v1/catalog/databases/a%2Fb/schemas/x%20%3F/tables/audit%2Flogs"
        assert request.url.raw_path.split(b"?")[0] == path
        assert "content-encoding" not in request.headers
        if request.method == "GET":
            return httpx.Response(200, json=original, headers={"etag": '"v7"'})
        if request.method == "PUT":
            assert request.headers["if-match"] == '"v7"'
            assert json.loads(request.content) == edited
            assert dict(request.url.params) == ({"dry_run": "true"} if len(calls) == 2 else {})
            result = {"before": original, "after": edited, "destructive": False}
            version = '"v7"' if len(calls) == 2 else '"v8"'
            return httpx.Response(200, json=result, headers={"etag": version})
        assert request.method == "DELETE" and not request.content
        assert request.headers["if-match"] == '"v8"'
        assert dict(request.url.params) == {"allow_destructive": "true"}
        deleted = {"before": edited, "after": None, "destructive": True}
        return httpx.Response(200, json=deleted, headers={"etag": '"v9"'})

    client = make_client(handler)
    resource = client.table("audit/logs", database="a/b", schema="x ?").catalog()
    snapshot = resource.get()
    assert snapshot == CatalogSnapshot(original, '"v7"')
    snapshot.definition["comment"] = "audit"
    plan = resource.apply(snapshot.definition, dry_run=True, expected_version=snapshot.version)
    assert plan == CatalogResult(original, edited, False, '"v7"')
    resource = client.catalog().table("a/b", "x ?", "audit/logs")
    result = resource.apply(snapshot.definition, expected_version=plan.version)
    assert result == CatalogResult(original, edited, False, '"v8"')
    deleted = resource.delete(allow_destructive=True, expected_version=result.version)
    assert deleted == CatalogResult(edited, None, True, '"v9"')
    assert calls == ["GET", "PUT", "PUT", "DELETE"]


def test_catalog_selectors_and_version_conflict(make_client: Any) -> None:
    paths = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path.removeprefix("/service/v1/"))
        if request.method == "GET":
            return httpx.Response(200, json={"databases": []}, headers={"etag": '"5"'})
        assert request.method == "PUT"
        assert request.headers["if-match"] == '"5"'
        error = {"code": "precondition_failed", "message": "stale version"}
        return httpx.Response(412, json={"error": error}, headers={"x-request-id": "request-1"})

    catalog = make_client(handler).catalog()
    version = catalog.get().version
    for resource, definition in [
        (catalog, {"databases": []}),
        (catalog.database("db"), {"name": "db"}),
        (catalog.schema("db", "app"), {"name": "app"}),
        (catalog.view("db", "app", "v"), {"name": "v", "statement": "select 42"}),
    ]:
        with pytest.raises(APIError) as caught:
            resource.apply(definition, expected_version=version)
        assert caught.value.outcome == "rejected"
        assert caught.value.request_id == "request-1"
        assert not caught.value.retryable
    assert paths == [
        "catalog",
        "catalog",
        "catalog/databases/db",
        "catalog/databases/db/schemas/app",
        "catalog/databases/db/schemas/app/views/v",
    ]


@pytest.mark.parametrize(
    "status,payload,can_read,can_write",
    [
        (429, {"error": {"code": "too_many_requests", "message": "busy"}}, True, True),
        (408, {"error": {"code": "request_timeout", "message": "timeout"}}, True, False),
        (503, {"error": {"code": "service_unavailable", "message": "busy"}}, True, False),
        (503, {"error": {"code": "bad_request", "message": "mismatch"}}, False, False),
        (502, {"message": "gateway failure"}, False, False),
    ],
)
def test_http_retry_safety(
    make_client: Any, status: int, payload: dict[str, Any], can_read: bool, can_write: bool
) -> None:
    client = make_client(lambda _: httpx.Response(status, json=payload))
    handle = client.statement_handle(STATEMENT_ID)
    catalog = client.catalog()
    with pytest.raises(APIError) as refresh:
        handle.refresh()
    with pytest.raises(APIError) as cancel:
        handle.cancel()
    with pytest.raises(APIError) as read:
        catalog.get()
    with pytest.raises(APIError) as preview:
        catalog.apply({}, dry_run=True)
    with pytest.raises(APIError) as write:
        catalog.apply({})
    assert refresh.value.retryable is can_read
    assert refresh.value.transient is can_read
    assert cancel.value.retryable is can_read
    assert read.value.retryable is can_read
    assert preview.value.retryable is can_read
    assert preview.value.outcome is None
    assert write.value.retryable is can_write
    assert write.value.outcome == ("rejected" if status == 429 else "unknown")


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize(
    "version,change",
    [
        (None, {"before": None, "after": {"name": "logs"}, "destructive": False}),
        ('"5"', {"after": {"name": "logs"}, "destructive": False}),
        ('"5"', {"before": None, "after": {"name": "other"}, "destructive": False}),
        ('"5"', {"before": None, "after": {"name": "logs"}, "destructive": 0}),
    ],
)
def test_catalog_incomplete_confirmation(
    make_client: Any, dry_run: bool, version: str | None, change: dict[str, Any]
) -> None:
    headers = {"etag": version} if version else {}
    client = make_client(lambda _: httpx.Response(200, json=change, headers=headers))
    with pytest.raises(ProtocolError) as caught:
        client.table("logs").catalog().apply({"name": "logs"}, dry_run=dry_run)
    assert caught.value.outcome == (None if dry_run else "unknown")
    assert not caught.value.retryable
