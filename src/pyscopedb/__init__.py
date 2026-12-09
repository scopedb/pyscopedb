"""Query ScopeDB and append rows from Python applications."""

from ._client import Client, StatementHandle, Table
from ._errors import (
    APIError,
    DiagnosticAnnotation,
    ProtocolError,
    ScopeDBError,
    StatementCancelled,
    StatementFailed,
    StatementTimeoutCause,
    StatementTimeoutDetails,
    TransportError,
    WaitTimeoutError,
)
from ._result import Field, ResultSet, Value
from ._table import AppendResult, TableStats

__all__ = [
    "APIError",
    "AppendResult",
    "Client",
    "DiagnosticAnnotation",
    "Field",
    "ProtocolError",
    "ResultSet",
    "ScopeDBError",
    "StatementCancelled",
    "StatementFailed",
    "StatementHandle",
    "StatementTimeoutCause",
    "StatementTimeoutDetails",
    "Table",
    "TableStats",
    "TransportError",
    "Value",
    "WaitTimeoutError",
]
