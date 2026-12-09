"""Synchronous HTTP client and submitted statement lifecycle."""

from __future__ import annotations

import gzip
import json
import math
import time
from collections.abc import Iterable, Mapping
from copy import deepcopy
from importlib.metadata import PackageNotFoundError, version
from typing import Any, Self
from urllib.parse import quote
from uuid import UUID

import httpx

from ._errors import (
    APIError,
    Outcome,
    ProtocolError,
    ScopeDBError,
    StatementCancelled,
    StatementFailed,
    TransportError,
    WaitTimeoutError,
)
from ._result import ResultSet
from ._table import AppendResult, TableStats, encode_rows

_TERMINAL = {"finished", "failed", "cancelled"}
_ACTIVE = {"pending", "running"}
_HTTP_ERROR_STATUS = {
    "bad_request": 400,
    "unauthorized": 401,
    "forbidden": 403,
    "not_found": 404,
    "method_not_allowed": 405,
    "request_timeout": 408,
    "conflict": 409,
    "precondition_failed": 412,
    "too_many_requests": 429,
    "internal_server_error": 500,
    "service_unavailable": 503,
}
_LEGACY_HTTP_ERROR_CODES = {
    "statement_timeout",
    "invalid_request",
    "payload_too_large",
    "timeout",
    "unavailable",
    "internal_error",
}


def _sdk_version() -> str:
    try:
        return version("pyscopedb")
    except PackageNotFoundError:
        return "dev"


def _positive(name: str, value: float) -> float:
    if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be finite and positive")
    return value


def _segment(value: str) -> str:
    if not value or value in {".", ".."}:
        raise ValueError("resource names must not be empty or dot segments")
    return quote(value, safe="")


class Client:
    """A reusable synchronous client. Close it explicitly or use a with block.

    timeout bounds each HTTP operation's inactivity, not total query duration.
    A caller-provided http_client remains owned by the caller. Requests are never
    retried automatically and redirects are not followed.
    """

    def __init__(
        self,
        endpoint: str,
        *,
        api_key: str | None = None,
        timeout: float = 30.0,
        http_client: httpx.Client | None = None,
    ) -> None:
        url = httpx.URL(endpoint)
        if (
            url.scheme not in {"http", "https"}
            or not url.host
            or url.userinfo
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "endpoint must be an HTTP(S) URL without credentials, query, or fragment"
            )
        if api_key is not None and (not api_key.strip() or "\r" in api_key or "\n" in api_key):
            raise ValueError("api_key must be nonempty and contain no newlines")
        self._endpoint = str(url).rstrip("/") + "/"
        self._timeout = _positive("timeout", timeout)
        self._headers = {
            "Accept": "application/json",
            "User-Agent": "pyscopedb-python",
            "X-ScopeDB-Client": f"pyscopedb/{_sdk_version()}",
        }
        if api_key is not None:
            self._headers["Authorization"] = f"Bearer {api_key}"
        self._owns_http = http_client is None
        self._http = http_client if http_client is not None else httpx.Client()
        self._closed = False

    def __enter__(self) -> Self:
        if self._closed:
            raise RuntimeError("client is closed")
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        """Close SDK-owned connections; leave a caller-owned HTTP client open."""
        if not self._closed:
            self._closed = True
            if self._owns_http:
                self._http.close()

    def query(
        self,
        scopeql: str,
        *,
        wait_timeout: float | None = None,
        max_elapsed_seconds: float | None = None,
    ) -> ResultSet:
        """Submit once and wait for all rows. A wait timeout does not cancel execution.

        wait_timeout starts after submission; use max_elapsed_seconds to limit
        server execution. Exceptions during waiting retain the statement ID.
        """
        if wait_timeout is not None:
            _positive("wait_timeout", wait_timeout)
        return self.submit(
            scopeql,
            max_elapsed_seconds=max_elapsed_seconds,
        ).wait(timeout=wait_timeout)

    def submit(
        self,
        scopeql: str,
        *,
        max_elapsed_seconds: float | None = None,
    ) -> StatementHandle:
        """Submit once and return a handle using the ID assigned by the server."""
        if not scopeql.strip():
            raise ValueError("scopeql must not be empty")
        body: dict[str, Any] = {"statement": scopeql, "format": "json"}
        if max_elapsed_seconds is not None:
            body["timeout_seconds"] = _positive("max_elapsed_seconds", max_elapsed_seconds)
        try:
            snapshot = self._request("POST", "statements", body=json.dumps(body).encode())
            if not isinstance(snapshot, dict) or not isinstance(snapshot.get("statement_id"), str):
                raise ValueError("missing statement_id")
            handle = self.statement_handle(snapshot["statement_id"])
            handle._remember(snapshot)
            return handle
        except ScopeDBError as exc:
            if isinstance(exc, ProtocolError):
                exc.outcome = "unknown"
            raise
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise ProtocolError(
                "invalid statement submission response",
                outcome="unknown",
            ) from exc

    def statement_handle(self, statement_id: str | UUID) -> StatementHandle:
        """Resume observation of an existing statement without submitting it again."""
        value = str(statement_id)
        _segment(value)
        return StatementHandle(self, value)

    def table(self, name: str, *, database: str = "scopedb", schema: str = "public") -> Table:
        """Select an existing table by name."""
        return Table(self, name, database=database, schema=schema)

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: bytes | None = None,
        content_type: str = "application/json",
        request_timeout: float | None = None,
        expected_status: int | None = None,
    ) -> Any:
        if self._closed:
            raise RuntimeError("client is closed")
        headers = dict(self._headers)
        if body is not None:
            headers.update(
                {
                    "Content-Type": content_type,
                    "Content-Encoding": "gzip",
                }
            )
            body = gzip.compress(body, mtime=0)
        mutation = method != "GET"
        try:
            response = self._http.request(
                method,
                self._endpoint + "v1/" + path,
                content=body,
                headers=headers,
                timeout=self._timeout if request_timeout is None else request_timeout,
                follow_redirects=False,
            )
        except httpx.RequestError as exc:
            raise TransportError(
                "HTTP request failed", outcome="unknown" if mutation else None
            ) from exc
        if not response.is_success:
            raise _api_error(response, mutation=mutation)
        if expected_status is not None and response.status_code != expected_status:
            raise ProtocolError(
                f"unexpected HTTP status {response.status_code}; expected {expected_status}",
                http_status=response.status_code,
                request_id=response.headers.get("x-request-id"),
                outcome="unknown" if mutation else None,
            )
        try:
            return response.json()
        except ValueError as exc:
            raise ProtocolError(
                "response is not valid JSON",
                http_status=response.status_code,
                request_id=response.headers.get("x-request-id"),
                outcome="unknown" if mutation else None,
            ) from exc


class StatementHandle:
    """Observe one submitted statement. A handle is intended for sequential use."""

    def __init__(self, client: Client, statement_id: str) -> None:
        self._client = client
        self.statement_id = statement_id
        self._snapshot: dict[str, Any] | None = None
        self._pending_chunked: dict[str, Any] | None = None
        self._cancel_result: dict[str, Any] | None = None

    def snapshot(self) -> dict[str, Any] | None:
        """Return a caller-owned copy of the cached observation without HTTP."""
        return deepcopy(self._snapshot)

    def refresh(self) -> dict[str, Any]:
        """Fetch one observation, or return the cached terminal state."""
        return self._observe()

    def cancel(self) -> dict[str, Any]:
        """Request server cancellation; the returned state may already be finished."""
        if self._snapshot is not None and self._snapshot["status"] in _TERMINAL:
            return {"statement_id": self.statement_id, "status": self._snapshot["status"]}
        if self._pending_chunked is not None:
            return {"statement_id": self.statement_id, "status": "finished"}
        if self._cancel_result is not None:
            return deepcopy(self._cancel_result)

        path = "statements/" + _segment(self.statement_id) + "/cancel"
        try:
            payload = self._client._request("POST", path)
        except ScopeDBError as exc:
            exc.statement_id = self.statement_id
            raise

        try:
            if (
                not isinstance(payload, dict)
                or not isinstance(payload.get("statement_id"), str)
                or payload["statement_id"] != self.statement_id
                or not isinstance(payload.get("status"), str)
                or payload["status"] not in _TERMINAL
            ):
                raise ValueError
        except ValueError as exc:
            raise ProtocolError(
                "invalid statement cancellation response", statement_id=self.statement_id
            ) from exc

        self._cancel_result = {"statement_id": self.statement_id, "status": payload["status"]}
        return deepcopy(self._cancel_result)

    def _remaining_timeout(
        self, deadline: float | None, request_timeout: float | None
    ) -> float | None:
        if deadline is None:
            return request_timeout
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise WaitTimeoutError(self.statement_id)
        timeout = min(remaining, self._client._timeout)
        return timeout if request_timeout is None else min(timeout, request_timeout)

    def _observe(
        self, *, deadline: float | None = None, request_timeout: float | None = None
    ) -> dict[str, Any]:
        if self._snapshot is not None and self._snapshot["status"] in _TERMINAL:
            return deepcopy(self._snapshot)
        path = "statements/" + _segment(self.statement_id)
        try:
            if self._pending_chunked is None:
                snapshot = self._client._request(
                    "GET", path, request_timeout=self._remaining_timeout(deadline, request_timeout)
                )
                self._remember(snapshot)
            if self._pending_chunked is not None:
                return self._hydrate_chunks(self._pending_chunked, path, deadline, request_timeout)
            assert self._snapshot is not None
            return deepcopy(self._snapshot)
        except ScopeDBError as exc:
            exc.statement_id = self.statement_id
            raise

    def _hydrate_chunks(
        self,
        pending: dict[str, Any],
        path: str,
        deadline: float | None,
        request_timeout: float | None,
    ) -> dict[str, Any]:
        result = pending["result_set"]
        num_fields = len(result["metadata"]["fields"])
        rows = []
        for index, chunk in enumerate(result["chunks"]):
            payload = self._client._request(
                "GET",
                f"{path}/chunks/{index}",
                request_timeout=self._remaining_timeout(deadline, request_timeout),
            )
            rows.extend(
                ResultSet._validate_chunk_rows(
                    payload, num_fields=num_fields, expected_count=chunk["num_rows"]
                )
            )
        self._remaining_timeout(deadline, request_timeout)
        materialized = deepcopy(pending)
        result = materialized["result_set"]
        del result["chunks"]
        result.update(delivery="inline", rows=rows)
        ResultSet._from_wire(result)
        self._snapshot = materialized
        self._pending_chunked = None
        return deepcopy(materialized)

    def _remember(self, snapshot: Any) -> None:
        try:
            if (
                not isinstance(snapshot, dict)
                or not isinstance(snapshot.get("statement_id"), str)
                or snapshot["statement_id"] != self.statement_id
            ):
                raise ValueError("statement ID mismatch")
            if snapshot["status"] not in _TERMINAL | _ACTIVE:
                raise ValueError("unsupported statement state")
            if snapshot["status"] == "finished":
                result = snapshot["result_set"]
                if isinstance(result, dict) and result.get("delivery") == "chunked":
                    ResultSet._validate_chunked_manifest(result)
                    self._pending_chunked = deepcopy(snapshot)
                    return
                ResultSet._from_wire(result)
            if snapshot["status"] == "failed":
                error = snapshot["error"]
                if (
                    not isinstance(error, dict)
                    or not isinstance(error.get("message"), str)
                    or not isinstance(error.get("code"), str)
                    or not error["code"]
                ):
                    raise ValueError("invalid statement error")
        except (KeyError, TypeError, ValueError, AttributeError, ProtocolError) as exc:
            raise ProtocolError(
                "invalid statement response", statement_id=self.statement_id
            ) from exc
        self._snapshot = deepcopy(snapshot)

    def wait(self, *, timeout: float | None = None, poll_interval: float = 0.1) -> ResultSet:
        """Poll for a result; timeout only stops local waiting, preserving the handle.

        HTTP inactivity is capped by the remaining wait budget. This is not a
        hard wall-clock deadline for a response that continuously sends data.
        """
        _positive("poll_interval", poll_interval)
        deadline = None if timeout is None else time.monotonic() + _positive("timeout", timeout)
        if (
            self._pending_chunked is None
            and (self._snapshot is None or self._snapshot["status"] not in _TERMINAL)
            and self._cancel_result is not None
            and self._cancel_result["status"] == "cancelled"
        ):
            raise StatementCancelled("statement was cancelled", statement_id=self.statement_id)
        while True:
            try:
                snapshot = self._observe(deadline=deadline)
            except TransportError as exc:
                if deadline is not None and time.monotonic() >= deadline:
                    raise WaitTimeoutError(self.statement_id) from exc
                raise
            status = snapshot["status"]
            if status == "finished":
                return ResultSet._from_wire(snapshot["result_set"])
            if status == "failed":
                error = snapshot["error"]
                raise StatementFailed(
                    error["message"],
                    code=error["code"],
                    details=error.get("details"),
                    statement_id=self.statement_id,
                )
            if status == "cancelled":
                raise StatementCancelled("statement was cancelled", statement_id=self.statement_id)
            remaining = None if deadline is None else max(0.0, deadline - time.monotonic())
            time.sleep(poll_interval if remaining is None else min(poll_interval, remaining))


class Table:
    """An existing table selected by database, schema, and name."""

    def __init__(self, client: Client, name: str, *, database: str, schema: str) -> None:
        self._client = client
        self._path = "/".join(
            (
                "catalog",
                "databases",
                _segment(database),
                "schemas",
                _segment(schema),
                "tables",
                _segment(name),
            )
        )

    def append(self, rows: Iterable[Mapping[str, Any]]) -> AppendResult:
        """Encode JSON-compatible objects and wait for a confirmed commit.

        Accepts at most 8 MiB of NDJSON and 200,000 rows. The complete batch is
        validated locally before sending; there is no automatic splitting or retry.
        """
        body, count = encode_rows(rows)
        payload = self._client._request(
            "POST",
            self._path + "/ingest",
            body=body,
            content_type="application/x-ndjson",
            expected_status=200,
        )
        if (
            not isinstance(payload, dict)
            or payload.get("status", "committed") != "committed"
            or type(payload.get("num_rows_inserted")) is not int
            or payload["num_rows_inserted"] != count
        ):
            raise ProtocolError(
                "append response did not confirm all rows committed", outcome="unknown"
            )
        return AppendResult(count)

    def stats(self) -> TableStats:
        """Fetch the table's row count and byte sizes, treating null counts as zero."""
        payload = self._client._request("GET", self._path + "/stats")
        if not isinstance(payload, dict):
            raise ProtocolError("expected an object for table stats")

        def count(field: str) -> int:
            if field not in payload:
                raise ProtocolError(f"missing table stats field {field!r}")
            value = payload[field]
            if value is None:
                return 0
            if type(value) is not int or value < 0:
                raise ProtocolError(f"expected a non-negative integer or null for {field!r}")
            return value

        return TableStats(count("num_rows"), count("compressed_bytes"), count("uncompressed_bytes"))


def _valid_http_error_code(code: str, status: int) -> bool:
    if code in _LEGACY_HTTP_ERROR_CODES:
        return False
    expected = _HTTP_ERROR_STATUS.get(code)
    return expected is None or expected == status


def _api_error(response: httpx.Response, *, mutation: bool) -> APIError:
    try:
        envelope = response.json()
    except ValueError:
        envelope = {}
    if not isinstance(envelope, dict):
        envelope = {}
    raw_error = envelope.get("error")
    payload = raw_error if isinstance(raw_error, dict) else {}
    raw_code = payload.get("code")
    code = raw_code if isinstance(raw_code, str) and raw_code else None
    raw_message = payload.get("message")
    message = raw_message if isinstance(raw_message, str) else None
    details = payload.get("details")
    valid_modern = (
        isinstance(raw_error, dict)
        and message is not None
        and code is not None
        and _valid_http_error_code(code, response.status_code)
    )
    outcome: Outcome | None = None
    if mutation:
        # Only a validated modern 4xx response (except 408) proves the server rejected the mutation.
        outcome = (
            "rejected"
            if valid_modern and 400 <= response.status_code < 500 and response.status_code != 408
            else "unknown"
        )
    return APIError(
        message if message is not None else f"HTTP {response.status_code}",
        code=code,
        details=details,
        request_id=envelope.get("request_id") or response.headers.get("x-request-id"),
        http_status=response.status_code,
        outcome=outcome,
    )
