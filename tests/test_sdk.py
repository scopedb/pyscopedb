import gzip
import json
from collections.abc import Callable, Iterator
from typing import Any

import httpx
import pytest

from pyscopedb import (
    APIError,
    Client,
    ProtocolError,
    StatementCancelled,
    StatementFailed,
    TransportError,
    WaitTimeoutError,
)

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
) -> dict[str, Any]:
    if fields is None:
        fields = [("ready", "int")]
    if rows is None:
        rows = [["1"]]
    return snapshot(
        "finished",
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


def test_query_uses_current_protocol_and_caches_terminal_response(make_client: Any) -> None:
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.headers["authorization"] == "Bearer test-key"
        if request.method == "POST":
            assert request.url.path == "/service/v1/statements"
            body = gzip.decompress(request.content)
            assert request.headers["x-scopedb-uncompressed-content-length"] == str(len(body))
            assert json.loads(body) == {
                "statement": "SELECT 1 AS ready",
                "format": "json",
                "max_elapsed_seconds": 30,
                "max_estimated_seconds": 10,
            }
            return httpx.Response(200, json=snapshot())
        assert request.url.path == f"/service/v1/statements/{STATEMENT_ID}"
        assert not request.url.query
        return httpx.Response(200, json=finished())

    client = make_client(handler, api_key="test-key")
    handle = client.submit("SELECT 1 AS ready", max_elapsed_seconds=30, max_estimated_seconds=10)
    cached = handle.snapshot()
    cached["status"] = "cancelled"
    assert handle.snapshot()["status"] == "pending"
    assert handle.wait().first() == {"ready": 1}
    assert handle.wait().to_values() == [[1]]
    assert handle.cancel() == {"statement_id": STATEMENT_ID, "status": "finished"}
    assert len(requests) == 2


def test_query_accepts_immediate_results_without_polling(make_client: Any) -> None:
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.method)
        return httpx.Response(200, json=finished())

    assert make_client(handler).query("SELECT 1 AS ready").to_objects() == [{"ready": 1}]
    assert calls == ["POST"]


def test_submission_keeps_server_confirmed_id_on_invalid_result(make_client: Any) -> None:
    payload = finished()
    payload["result_set"]["metadata"]["num_rows"] = 2
    client = make_client(lambda _: httpx.Response(200, json=payload))
    with pytest.raises(ProtocolError) as caught:
        client.submit("SELECT 1")
    assert caught.value.statement_id == STATEMENT_ID
    assert caught.value.outcome == "unknown"


def test_submission_uses_server_confirmed_id(make_client: Any) -> None:
    client = make_client(lambda _: httpx.Response(200, json=finished()))
    handle = client.submit("SELECT 1", statement_id="01940000-0000-7000-8000-000000000002")
    assert handle.statement_id == STATEMENT_ID
    assert handle.wait().first() == {"ready": 1}


@pytest.mark.parametrize("status", ["cancelled", "finished"])
def test_resume_and_cancel_use_existing_statement(make_client: Any, status: str) -> None:
    requests = []
    payload = finished() if status == "finished" else snapshot(status)

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.endswith("/cancel"):
            assert request.method == "POST"
            assert not request.url.query
            return httpx.Response(200, json=payload)
        assert request.method == "GET"
        return httpx.Response(200, json=snapshot("running"))

    handle = make_client(handler).statement_handle(STATEMENT_ID)
    assert handle.snapshot() is None
    assert handle.refresh()["status"] == "running"
    assert handle.cancel() == {"statement_id": STATEMENT_ID, "status": status}
    assert handle.snapshot() == payload
    if status == "cancelled":
        with pytest.raises(StatementCancelled) as caught:
            handle.wait()
        assert caught.value.statement_id == STATEMENT_ID
    else:
        assert handle.wait().first() == {"ready": 1}
    assert len(requests) == 2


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
        handle.wait(timeout=0.25, poll_interval=0.1)
    assert caught.value.statement_id == STATEMENT_ID
    assert clock[0] == 100.25
    assert methods == ["GET", "GET", "GET"]
    assert handle.snapshot()["status"] == "running"


def test_failed_observation_preserves_cache_and_can_be_resumed(make_client: Any) -> None:
    replies = iter(
        [
            httpx.Response(200, json=snapshot("running")),
            httpx.Response(503),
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
        assert gzip.decompress(request.content) == '{"name":"测试"}\n{"name":"next"}\n'.encode()
        return httpx.Response(200, json={"status": "committed", "num_rows_inserted": 2})

    result = make_client(handler).table("a/b?#").append(iter([{"name": "测试"}, {"name": "next"}]))
    assert result.num_rows_inserted == 2
    assert len(requests) == 1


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
    "response",
    [
        httpx.Response(200, json={"status": "committed", "num_rows_inserted": 0}),
        httpx.Response(200, json={"status": "unknown", "num_rows_inserted": 1}),
        httpx.Response(200, content=b"invalid JSON"),
    ],
)
def test_ambiguous_success_response_does_not_confirm_append(
    make_client: Any, response: httpx.Response
) -> None:
    with pytest.raises(ProtocolError) as caught:
        make_client(lambda _: response).table("events").append([{"id": 1}])
    assert caught.value.outcome == "unknown"


@pytest.mark.parametrize("nested", [False, True])
def test_api_error_preserves_row_diagnostics(make_client: Any, nested: bool) -> None:
    details = {
        "status": "rejected",
        "row_errors": [{"row_index": 0, "column": "id", "message": "expected int"}],
        "row_errors_truncated": False,
    }
    payload = {"code": "invalid_schema", "message": "bad rows", "details": details}
    envelope = (
        {"error": payload, "request_id": "body-id"}
        if nested
        else {**payload, "request_id": "body-id"}
    )
    client = make_client(
        lambda _: httpx.Response(400, json=envelope, headers={"x-request-id": "header-id"})
    )
    with pytest.raises(APIError, match="bad rows") as caught:
        client.table("events").append([{"id": "bad"}])
    assert caught.value.details == details
    assert caught.value.outcome == "rejected"
    assert caught.value.http_status == 400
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
            client.submit("SELECT 1", statement_id=STATEMENT_ID)
    assert caught.value.outcome == "unknown"
    if operation == "submit":
        assert caught.value.statement_id == STATEMENT_ID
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
