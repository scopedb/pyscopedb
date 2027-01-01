# Changelog

All significant changes to the ScopeDB Python SDK are documented in this file.

## Unreleased

## v0.2.0 (2027-01-02)

### New features

- Add Catalog reads, previews, and conditional changes for the catalog, databases, schemas, tables, and views.

### Bug fixes

- Classify `413 payload_too_large` as a rejected write. Reduce the request size before retrying.
- Mark statement reads and cancellation as non-retryable when the HTTP error response is malformed.

## v0.1.0 (2026-12-16)

### New features

- Add a synchronous `Client` over HTTPX for Python 3.11+ with Bearer API key authentication, gzip request compression, `X-ScopeDB-Client` version identification, caller-owned `httpx.Client` support, and disabled automatic redirects.
- Add `Client.query()`, `Client.submit()`, and `StatementHandle` (`snapshot()`, `refresh()`, `wait()`, `cancel()`, and `Client.statement_handle()`) supporting ScopeDB 0.8 statement submission, server-assigned opaque statement IDs, server long-poll immediate repolling, slim cancellation responses, and transparent sequential hydration for chunked result sets (`delivery: "chunked"`).
- Add lossless `ResultSet` decoding (`fields`, `num_rows`, `raw_rows`, `to_values()`, `to_objects()`, and `first()`) with 64-bit integer validation and preserved wire strings for timestamps and complex types.
- Add `Client.table().append()` for bounded single-batch NDJSON ingestion (up to 8 MiB uncompressed and 200,000 rows) and `Client.table().stats()` returning row counts and compressed and uncompressed byte sizes.
- Add structured error handling (`ScopeDBError`, `APIError`, `StatementFailed`, `StatementCancelled`, `TransportError`, `ProtocolError`, and `WaitTimeoutError`) for ScopeDB's modern `{"error": {"code", "message", "details?"}}` envelope, including mutation `outcome`, `retry_after`, `retryable`, `transient`, `ScopeDBError.statement_timeout()`, and `ScopeDBError.diagnostic_annotations()`.
