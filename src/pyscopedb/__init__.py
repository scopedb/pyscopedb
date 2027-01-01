"""Query ScopeDB and append rows from Python applications."""

from ._catalog import Catalog, CatalogResource, CatalogResult, CatalogSnapshot
from ._client import Client, StatementHandle, Table
from ._errors import (
    APIError,
    DiagnosticAnnotation,
    ProtocolError,
    ScopeDBError,
    StatementCancelled,
    StatementFailed,
    StatementTimeoutDetails,
    TransportError,
    WaitTimeoutError,
)
from ._result import Field, ResultSet, Value
from ._table import AppendResult, TableStats

__all__ = [
    "APIError",
    "AppendResult",
    "Catalog",
    "CatalogResource",
    "CatalogResult",
    "CatalogSnapshot",
    "Client",
    "DiagnosticAnnotation",
    "Field",
    "ProtocolError",
    "ResultSet",
    "ScopeDBError",
    "StatementCancelled",
    "StatementFailed",
    "StatementHandle",
    "StatementTimeoutDetails",
    "Table",
    "TableStats",
    "TransportError",
    "Value",
    "WaitTimeoutError",
]
