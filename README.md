# ScopeDB SDK for Python

Query [ScopeDB](https://www.scopedb.io) and append rows from Python 3.11+ applications. This is a pre-alpha SDK; its public API may change before the first stable release.

## Install

The package has not been published to PyPI. Install from a checkout with repository access:

```sh
python -m pip install .
```

## Query

Set `SCOPEDB_ENDPOINT` and `SCOPEDB_API_KEY` using the [connection guide](https://www.scopedb.io/docs/guides/connect-to-scopedb), then run:

```python
import os

from pyscopedb import Client

with Client(
    os.environ["SCOPEDB_ENDPOINT"],
    api_key=os.environ["SCOPEDB_API_KEY"],
) as client:
    result = client.query("SELECT 1 AS ready")
    print(result.to_objects())  # [{"ready": 1}]
```

## Append rows

For an existing `events` table with `id int` and `name string` columns:

```python
with Client(endpoint, api_key=api_key) as client:
    result = client.table("events").append(
        [
            {"id": 1, "name": "page_view"},
            {"id": 2, "name": "purchase"},
        ]
    )
    print(result.num_rows_inserted)
```

Each call sends one batch and waits for confirmation. Requests are never retried automatically; an unknown write outcome may have committed. See [usage and contracts](docs/usage.md) for result types, statement handles, configuration, limits, and errors, or run the [query example](examples/query.py).

## Development

```sh
uv sync --locked
uv run pytest
uv run ruff check
uv run ruff format --check
uv run mypy
uv build
```

Tests use an in-process mock HTTP transport and require no credentials. CI runs the tests on Python 3.11–3.14. The SDK uses HTTPX for connection pooling and accepts a caller-owned HTTP client.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
