"""Table statistics and bounded NDJSON appends."""

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

# Conservative request bounds shared with the existing ScopeDB SDKs.
MAX_APPEND_BYTES = 8 * 1024 * 1024
MAX_APPEND_ROWS = 200_000


@dataclass(frozen=True)
class AppendResult:
    """A confirmed commit for every row in one append request."""

    num_rows_inserted: int


@dataclass(frozen=True)
class TableStats:
    """Row count and storage sizes reported for a table."""

    num_rows: int
    compressed_bytes: int
    uncompressed_bytes: int


def encode_rows(rows: Iterable[Mapping[str, Any]]) -> tuple[bytes, int]:
    body = bytearray()
    count = 0
    for row in rows:
        if count == MAX_APPEND_ROWS:
            raise ValueError(f"append accepts at most {MAX_APPEND_ROWS} rows per request")
        if not isinstance(row, Mapping) or any(not isinstance(key, str) for key in row):
            raise ValueError("each row must be an object with string keys")
        encoded = (
            json.dumps(dict(row), ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n"
        ).encode("utf-8")
        if len(body) + len(encoded) > MAX_APPEND_BYTES:
            raise ValueError(f"append accepts at most {MAX_APPEND_BYTES} uncompressed bytes")
        body.extend(encoded)
        count += 1
    if not count:
        raise ValueError("append requires at least one row")
    return bytes(body), count
