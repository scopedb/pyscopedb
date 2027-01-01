from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ._errors import ProtocolError

if TYPE_CHECKING:
    from ._client import Client


@dataclass(frozen=True)
class CatalogSnapshot:
    definition: dict[str, Any]
    version: str


@dataclass(frozen=True)
class CatalogResult:
    before: dict[str, Any] | None
    after: dict[str, Any] | None
    destructive: bool
    version: str


_ETAG = re.compile(r'"[!#-~]+"')


class _CatalogTarget:
    _path = "catalog"
    _name: str | None = None

    def __init__(self, client: Client) -> None:
        self._client = client

    def _matches(self, definition: Any) -> bool:
        if not isinstance(definition, dict):
            return False
        if self._name is None:
            return isinstance(definition.get("databases", []), list)
        return definition.get("name") == self._name

    def get(self) -> CatalogSnapshot:
        payload, response = self._client._request_with_response(
            "GET", self._path, expected_status=200, operation="catalog.get"
        )
        version = response.headers.get("etag", "")
        if not _ETAG.fullmatch(version) or not self._matches(payload):
            raise ProtocolError(
                "invalid catalog definition or version",
                http_status=response.status_code,
                request_id=response.headers.get("x-request-id"),
                operation="catalog.get",
            )
        return CatalogSnapshot(payload, version)

    def apply(
        self,
        definition: Mapping[str, Any],
        *,
        dry_run: bool = False,
        allow_destructive: bool = False,
        expected_version: str | None = None,
    ) -> CatalogResult:
        if not isinstance(definition, Mapping) or any(not isinstance(k, str) for k in definition):
            raise ValueError("catalog definition must be an object with string keys")
        data = dict(definition)
        if not self._matches(data):
            raise ValueError("catalog definition does not match the selected resource")
        return self._mutate(
            json.dumps(data, allow_nan=False, separators=(",", ":")).encode(),
            dry_run,
            allow_destructive,
            expected_version,
        )

    def _mutate(
        self,
        body: bytes | None,
        dry_run: bool,
        allow_destructive: bool,
        expected_version: str | None,
    ) -> CatalogResult:
        if type(dry_run) is not bool or type(allow_destructive) is not bool:
            raise TypeError("dry_run and allow_destructive must be booleans")
        if expected_version is not None and not _ETAG.fullmatch(expected_version):
            raise ValueError("expected_version must be a single quoted catalog version")
        params = []
        if dry_run:
            params.append("dry_run=true")
        if allow_destructive:
            params.append("allow_destructive=true")
        path = self._path
        if params:
            path += "?" + "&".join(params)
        operation = "catalog.delete" if body is None else "catalog.apply"
        payload, response = self._client._request_with_response(
            "DELETE" if body is None else "PUT",
            path,
            body=body,
            compress=False,
            if_match=expected_version,
            mutation=not dry_run,
            expected_status=200,
            operation=operation,
        )
        version = response.headers.get("etag", "")
        if (
            not _ETAG.fullmatch(version)
            or not isinstance(payload, dict)
            or type(payload.get("destructive")) is not bool
            or "before" not in payload
            or "after" not in payload
            or (payload["before"] is not None and not self._matches(payload["before"]))
            or (body is None and payload["after"] is not None)
            or (body is not None and not self._matches(payload["after"]))
        ):
            raise ProtocolError(
                "invalid catalog change or version",
                http_status=response.status_code,
                request_id=response.headers.get("x-request-id"),
                operation=operation,
                outcome=None if dry_run else "unknown",
            )
        return CatalogResult(payload["before"], payload["after"], payload["destructive"], version)


class CatalogResource(_CatalogTarget):
    def __init__(self, client: Client, *parts: str) -> None:
        super().__init__(client)
        if not parts:
            raise ValueError("expected a named catalog resource")
        self._path = client._resource_path("catalog", *parts)
        self._name = parts[-1]

    def delete(
        self,
        *,
        dry_run: bool = False,
        allow_destructive: bool = False,
        expected_version: str | None = None,
    ) -> CatalogResult:
        return self._mutate(None, dry_run, allow_destructive, expected_version)


class Catalog(_CatalogTarget):
    def database(self, database: str) -> CatalogResource:
        return CatalogResource(self._client, "databases", database)

    def schema(self, database: str, schema: str) -> CatalogResource:
        return CatalogResource(self._client, "databases", database, "schemas", schema)

    def table(self, database: str, schema: str, table: str) -> CatalogResource:
        return CatalogResource(
            self._client, "databases", database, "schemas", schema, "tables", table
        )

    def view(self, database: str, schema: str, view: str) -> CatalogResource:
        return CatalogResource(
            self._client, "databases", database, "schemas", schema, "views", view
        )
