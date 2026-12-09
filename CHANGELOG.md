# Changelog

All significant changes to the ScopeDB Python SDK are documented in this file.

## Unreleased

### Breaking changes

- Remove client-supplied `statement_id` and `max_estimated_seconds` parameters from `Client.submit()` and `Client.query()`; send `max_elapsed_seconds` as the server `timeout_seconds` deadline.
- Change `StatementHandle.cancel()` to return the slim `{"statement_id", "status"}` payload from ScopeDB v0.8 without fetching or caching a full snapshot; call `wait()` or `refresh()` to fetch result rows or failure details.
- Require the modern `{"error": {"code", "message", "details?"}}` HTTP error envelope, validate known HTTP error codes (including `401 unauthorized` and `403 forbidden`), and classify validated modern `4xx` mutation errors (including `429 too_many_requests`, excluding `408 request_timeout`) as `outcome="rejected"` instead of reading legacy `details.status`.

### New features

- Support ScopeDB v0.8 chunked statement result sets (`delivery: "chunked"`), hydrating chunks sequentially in `refresh()` and `wait()` while keeping `snapshot()` as `None` after an immediate chunked submission until hydrated.

### Improvements

- Accept opaque non-empty server-assigned statement identifiers instead of requiring UUID syntax.
- Accept omitted `status` on HTTP 200 table append responses alongside transitional `"committed"`, and require HTTP 200 on append confirmation.
- Stop sending the ignored `format=json` query parameter on statement endpoints and the legacy `X-ScopeDB-Uncompressed-Content-Length` header.
