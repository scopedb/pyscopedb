# Usage and contracts

## Scope

The pre-alpha SDK provides synchronous queries, statement submission and observation, cancellation, single-batch table appends, and table statistics through the ScopeDB HTTP API. `query()` buffers the complete result in memory. It does not provide asynchronous clients, background append streams, catalog management, DataFrame conversion, DB-API cursors, SQLAlchemy integration, or query parameter binding yet. ScopeQL statements are passed directly to the server; never interpolate untrusted input into a statement.

## Client configuration

`Client(endpoint, *, api_key=None, timeout=30.0, http_client=None)` accepts an HTTP(S) base URL, including a deployment prefix. For example, `https://example.com/service` sends statements to `https://example.com/service/v1/statements`. Pass the service base URL rather than an API resource URL. Endpoints containing credentials, query strings, or fragments are rejected. API keys are sent as Bearer credentials.

The HTTP timeout is an inactivity timeout for each HTTP operation, as defined by HTTPX. It is not a total query deadline. Redirects are not followed. Reuse a client across calls and close it with a `with` block or `close()`. Closing an SDK client closes only connections it created. For custom TLS, proxies, transport hooks, or pool configuration, pass an `httpx.Client`; the caller remains responsible for closing it. The SDK applies its timeout, authentication when supplied, and protocol headers to each request.

Requests with bodies use gzip compression. The core runtime dependency is HTTPX; no native extension, Pandas, Arrow, or validation framework is required. SDK requests are issued once; a caller-supplied HTTP transport must also avoid retrying mutations without an explicit delivery policy.

## Results

`ResultSet.fields` contains immutable `Field(name, data_type)` metadata, `num_rows` counts buffered rows, and `raw_rows` retains immutable tuples of string-or-null wire cells. `to_values()` returns positional Python values, `to_objects()` returns dictionaries, and `first()` returns one dictionary or `None`. Object conversion rejects duplicate column names instead of discarding a column; use aliases or positional values for such queries.

`int` and `uint` decode to Python integers with signed or unsigned 64-bit validation, `float` to Python floats, `boolean` to booleans, and SQL nulls to `None`. String columns remain strings. Timestamp, interval, binary, array, object, any, and unknown future types retain their wire strings in this version. In particular, timestamps retain nanosecond precision instead of being silently truncated to Python datetime's microseconds. These wire strings are not promised to be JSON-encoded nested values. Applications can use `raw_rows` whenever they need an explicit conversion policy.

## Statement handles

```python
handle = client.submit("SELECT 1 AS ready", max_elapsed_seconds=30)
print(handle.statement_id)
print(handle.snapshot())  # Cached observation; no request.
print(handle.refresh())  # One HTTP request while active.
result = handle.wait(timeout=60)

# Resume after retaining the opaque server-assigned ID.
handle = client.statement_handle(handle.statement_id)
result = handle.wait()
```

`submit()` accepts an optional finite positive `max_elapsed_seconds`, sent as the server's `timeout_seconds` deadline covering queueing, preparation, and execution. The handle uses the opaque ID assigned by the server, so store it as a string and pass it back unchanged. `query()` is a convenience for submission followed by waiting and accepts the same execution limit, with `wait_timeout` for local waiting. Local waiting starts after submission. Failed HTTP observations preserve the handle and its cached state, so callers can observe the same execution again instead of submitting a second statement.

`wait(timeout=None, poll_interval=0.1)` polls until completion. A finite timeout caps sleeps and each HTTP inactivity timeout by the remaining budget. A continuously streaming response can exceed this budget, so it is not a hard wall-clock deadline. `WaitTimeoutError.statement_id` identifies the execution that may still be running. A local timeout or interruption does not cancel the server statement; call `handle.cancel()` explicitly when cancellation is desired. Cancellation returns `{"statement_id": ..., "status": ...}`, where `status` is `"cancelled"`, `"finished"`, or `"failed"`, without fetching full results; call `wait()` or `refresh()` to observe full terminal results or error details when needed. When a finished statement uses chunked result delivery, `submit()` stores the validated chunk manifest without downloading chunks (`snapshot()` stays `None` until hydrated, and `cancel()` returns `finished` without an HTTP request), while `refresh()` and `wait()` fetch chunks sequentially under the remaining wait timeout and preserve the manifest on failure so retrying does not re-poll the statement. Terminal observations are cached, including complete results. Handles are intended for sequential use.

## Appends

`client.table(name, database="scopedb", schema="public").append(rows)` accepts an iterable of JSON-compatible mappings with string keys and sends one NDJSON batch. The destination table must already exist. Resource names are encoded as URL segments. JSON serialization uses the standard library; encode datetime, bytes, Decimal, and other non-JSON types explicitly before appending. NaN and infinity are rejected during JSON encoding. The server validates column names and values against the destination schema.

The complete batch is encoded before sending and is bounded to 8 MiB of uncompressed NDJSON and 200,000 rows, using conservative limits shared with the existing SDKs. Empty batches and oversized batches fail locally without sending a request. Large inputs must be partitioned by the caller. There is no background queue, automatic splitting, or automatic retry. A successful `AppendResult.num_rows_inserted` confirms that all rows in that request committed. Separate append calls are separate commits.

## Table statistics

```python
stats = client.table("events").stats()
print(stats.num_rows, stats.compressed_bytes, stats.uncompressed_bytes)
```

`stats()` returns a frozen `TableStats` with the row count and the compressed and uncompressed sizes in bytes. Each field is a non-negative integer. A field reported as `null` becomes zero. A missing field or invalid count raises `ProtocolError`.

## Errors and delivery

Catch `ScopeDBError` for SDK failures. `APIError` preserves the server `code`, `details`, `http_status`, `request_id`, `retry_after`, `retryable`, and advisory `transient` classification from ScopeDB's modern `{"error": {...}}` HTTP error envelope. `StatementFailed` preserves structured execution details, the statement ID, and optional typed views (`statement_timeout()` and `diagnostic_annotations()`). `StatementCancelled` reports a cancelled terminal state. `TransportError` reports HTTP transport failures, and `ProtocolError` reports invalid responses. Local input errors use `ValueError` or the standard JSON serializer's `TypeError`.

For mutations, `outcome="unknown"` means the SDK cannot prove rejection or commit. Network failures, timeouts, HTTP `5xx`, legacy unwrapped error payloads, inconsistent status/code pairs, and malformed success responses must not be blindly replayed: a write or mutating ScopeQL statement might already have run. `outcome="rejected"` records a validated modern `4xx` rejection (including `429 too_many_requests`, and origin `408 request_timeout` on `Table.append()`; `408` on `submit()` remains `outcome="unknown"`). `error.retryable` is `True` only when repeating the exact public call is safe and useful (for example, validated `429` before submission or on `Table.append()`, and transient reads/polling/cancel). Because `Table.append()` consumes its input iterable before sending, callers retrying a `429` must pass reproducible rows rather than an exhausted generator. No error implies that replaying an arbitrary ScopeQL statement is safe. Store the statement ID when available and inspect the existing execution before considering resubmission. Unknown error codes are preserved.
