"""Run with uv run python examples/query.py after setting connection variables."""

import os

from pyscopedb import Client


def main() -> None:
    with Client(
        os.environ["SCOPEDB_ENDPOINT"],
        api_key=os.environ["SCOPEDB_API_KEY"],
    ) as client:
        print(client.query("SELECT 1 AS ready").to_objects())


if __name__ == "__main__":
    main()
