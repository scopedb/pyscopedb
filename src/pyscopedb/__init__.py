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
from ._literal import string_literal
from ._result import Field, ResultSet, Value
from ._table import AppendResult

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
    "TransportError",
    "Value",
    "WaitTimeoutError",
    "string_literal",
]
