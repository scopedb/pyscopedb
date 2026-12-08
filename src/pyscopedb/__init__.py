"""Query ScopeDB and append rows from Python applications."""

from ._client import Client, StatementHandle, Table
from ._errors import (
    APIError,
    ProtocolError,
    ScopeDBError,
    StatementCancelled,
    StatementFailed,
    TransportError,
    WaitTimeoutError,
)
from ._result import Field, ResultSet, Value
from ._table import AppendResult, TableStats

__all__ = [
    "APIError",
    "AppendResult",
    "Client",
    "Field",
    "ProtocolError",
    "ResultSet",
    "ScopeDBError",
    "StatementCancelled",
    "StatementFailed",
    "StatementHandle",
    "Table",
    "TableStats",
    "TransportError",
    "Value",
    "WaitTimeoutError",
]
