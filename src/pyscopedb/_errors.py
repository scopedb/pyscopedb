"""Exceptions with server diagnostics and mutation outcome information."""

from typing import Any, Literal

Outcome = Literal["rejected", "unknown"]


class ScopeDBError(Exception):
    """Base SDK error; an unknown outcome must not be blindly replayed."""

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        http_status: int | None = None,
        request_id: str | None = None,
        details: Any = None,
        outcome: Outcome | None = None,
        statement_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.http_status = http_status
        self.request_id = request_id
        self.details = details
        self.outcome = outcome
        self.statement_id = statement_id


class APIError(ScopeDBError):
    """The HTTP endpoint rejected a request or could not confirm its outcome."""


class TransportError(ScopeDBError):
    """A request failed at the HTTP transport boundary."""


class ProtocolError(ScopeDBError):
    """A response does not match the supported wire contract."""


class StatementFailed(ScopeDBError):
    """A submitted statement reached the failed state."""


class StatementCancelled(ScopeDBError):
    """A submitted statement reached the cancelled state."""


class WaitTimeoutError(TimeoutError):
    """Local waiting expired; the server statement may still be running."""

    def __init__(self, statement_id: str) -> None:
        super().__init__(f"timed out waiting for statement {statement_id}")
        self.statement_id = statement_id
