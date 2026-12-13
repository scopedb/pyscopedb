# Changelog

All significant changes to the ScopeDB Python SDK are documented in this file.

## Unreleased

### Breaking changes

- Remove client-supplied `statement_id` and `max_estimated_seconds` parameters from `Client.submit()` and `Client.query()`; send `max_elapsed_seconds` as the server `timeout_seconds` deadline.
- Change `StatementHandle.cancel()` to return the slim `{"statement_id", "status"}` payload without fetching or caching a full snapshot; call `wait()` or `refresh()` to fetch result rows or failure details.
- Require the modern `{"error": {"code", "message", "details?"}}` HTTP error envelope, validate known HTTP error codes (including `401 unauthorized` and `403 forbidden`), validate HTTP `200` (terminal) / `202` (active) status codes on `Client.submit()`, and derive mutation `outcome` from validated HTTP status instead of reading legacy `details.status`.
- Remove the `poll_interval` parameter from `StatementHandle.wait()`; polling now re-polls immediately after server long-polls while enforcing a 100 ms minimum interval on fast responses.

### New features

- Support chunked statement result sets (`delivery: "chunked"`), hydrating chunks sequentially in `refresh()` and `wait()` while keeping `snapshot()` as `None` after an immediate chunked submission until hydrated.
- Add `retry_after`, conservative `retryable`, advisory `transient`, `operation`, and defensively validated optional error views `ScopeDBError.statement_timeout()` (`StatementTimeoutDetails`) and `ScopeDBError.diagnostic_annotations()` (`DiagnosticAnnotation`).

### Improvements

- Accept opaque non-empty server-assigned statement identifiers instead of requiring UUID syntax.
- Accept omitted `status` on HTTP 200 table append responses alongside transitional `"committed"`, and require HTTP 200 on append confirmation.
- Stop sending the ignored `format=json` query parameter on statement endpoints and the legacy `X-ScopeDB-Uncompressed-Content-Length` header.
