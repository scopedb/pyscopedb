# Usage and contracts

## Scope

The SDK provides synchronous queries, statement submission and observation, cancellation, catalog management, single-batch table appends, and table statistics through the ScopeDB HTTP API. `query()` buffers the complete result in memory. It does not provide asynchronous clients, background append streams, DataFrame conversion, DB-API cursors, SQLAlchemy integration, or query parameter binding yet. ScopeQL statements are passed directly to the server; never interpolate untrusted input into a statement.

## Client configuration

`Client(endpoint, *, api_key=None, timeout=30.0, http_client=None)` accepts an HTTP(S) base URL, including a deployment prefix. For example, `https://example.com/service` sends statements to `https://example.com/service/v1/statements`. Pass the service base URL rather than an API resource URL. Endpoints containing credentials, query strings, or fragments are rejected. API keys are sent as Bearer credentials.

The HTTP timeout is an inactivity timeout for each HTTP operation, as defined by HTTPX. It is not a total query deadline. Redirects are not followed. Reuse a client across calls and close it with a `with` block or `close()`. Closing an SDK client closes only connections it created. For custom TLS, proxies, transport hooks, or pool configuration, pass an `httpx.Client`; the caller remains responsible for closing it. The SDK applies its timeout, authentication when supplied, and protocol headers to each request.

Statement submission and table appends use gzip compression. Catalog requests use plain JSON. The core runtime dependency is HTTPX; no native extension, Pandas, Arrow, or validation framework is required. SDK requests are issued once; a caller-supplied HTTP transport must also avoid retrying mutations without an explicit delivery policy.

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

`wait(timeout=None)` polls until completion. A finite timeout caps sleeps and each HTTP inactivity timeout by the remaining budget. A continuously streaming response can exceed this budget, so it is not a hard wall-clock deadline. `WaitTimeoutError.statement_id` identifies the execution that may still be running. A local timeout or interruption does not cancel the server statement; call `handle.cancel()` explicitly when cancellation is desired. Cancellation returns `{"statement_id": ..., "status": ...}`, where `status` is `"cancelled"`, `"finished"`, or `"failed"`, without fetching full results; call `wait()` or `refresh()` to observe full terminal results or error details when needed. When a finished statement uses chunked result delivery, `submit()` stores the validated chunk manifest without downloading chunks (`snapshot()` stays `None` until hydrated, and `cancel()` returns `finished` without an HTTP request), while `refresh()` and `wait()` fetch chunks sequentially under the remaining wait timeout and preserve the manifest on failure so retrying does not re-poll the statement. Terminal observations are cached, including complete results. Handles are intended for sequential use.

## Catalog

Use `client.catalog()` for the whole catalog or select a database, schema, table, or view with its `database()`, `schema()`, `table()`, or `view()` method. For a table, `client.table("events").catalog()` selects the same resource as `client.catalog().table("scopedb", "public", "events")`.

`apply()` replaces the entire selected definition, including its children. Omitting a collection clears it. Start from the current definition when editing a single field so columns, indexes, and unknown fields survive the change.

```python
table = client.table("events").catalog()
snapshot = table.get()
definition = {**snapshot.definition, "comment": "Application events"}
preview = table.apply(definition, dry_run=True, expected_version=snapshot.version)
if not preview.destructive:
    result = table.apply(definition, expected_version=snapshot.version)
    print(result.version)
```

Pass the quoted `version` from `get()` unchanged as `expected_version`. The server checks it against the current catalog version when applying the change. On `412 precondition_failed`, read the definition again and revise the edit. Omitting `expected_version` skips this check.

A dry run returns `before`, `after`, `destructive`, and the base `version` without committing. Review the preview before authorizing destructive changes with `allow_destructive=True`. Named resources also support `delete()` with the same options.

Reads and previews leave `error.outcome` unset. If a Catalog write times out, including HTTP 408, or returns `outcome="unknown"`, read the current definition before deciding whether to try again. A valid HTTP 429 confirms rejection. Check `error.retryable` and respect `error.retry_after` before retrying.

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

Catch `ScopeDBError` for SDK failures. `APIError` preserves the server error `code`, `details`, `http_status`, `request_id`, and `retry_after`. The SDK computes `retryable` and the advisory `transient` flag. `StatementFailed` preserves structured execution details, the statement ID, and optional typed views (`statement_timeout()` and `diagnostic_annotations()`). `StatementCancelled` reports a cancelled terminal state. `TransportError` reports HTTP transport failures, and `ProtocolError` reports invalid responses. Local input errors use `ValueError` or the standard JSON serializer's `TypeError`.

`outcome="unknown"` means a write or mutating statement might already have run. A network failure, HTTP 5xx, an invalid error response, or a malformed acknowledgment cannot prove rejection. A valid HTTP 4xx generally reports `outcome="rejected"`. HTTP 408 confirms rejection for `Table.append()` but leaves the outcome unknown for `submit()` and Catalog writes.

`error.retryable` indicates whether repeating the same public call is safe and useful. For HTTP failures, the SDK requires a structured error with a code and message. Known codes must match their HTTP status. Unknown codes are preserved. A valid HTTP 429 permits retrying a rejected write. Recreate any consumed row iterator before retrying `Table.append()`. If a query fails after submission, use its statement ID to resume observation instead of submitting the statement again.
