"""Exceptions with server diagnostics and mutation outcome information."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Literal

Outcome = Literal["rejected", "unknown"]
StatementTimeoutCause = Literal["queued", "running", "estimated", "unknown"]


@dataclass(frozen=True)
class StatementTimeoutDetails:
    """Parsed timeout diagnostics from a terminal `statement_timeout` failure."""

    timeout_seconds: float
    estimated_seconds: float | None
    cause: StatementTimeoutCause


@dataclass(frozen=True)
class DiagnosticAnnotation:
    """UTF-8 byte span annotation in a submitted ScopeQL statement."""

    start: int
    end: int
    message: str


def _positive_seconds(value: Any) -> float | None:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        return None
    return float(value)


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
        retry_after: float | None = None,
        retryable: bool = False,
        transient: bool = False,
        operation: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.http_status = http_status
        self.request_id = request_id
        self.details = details
        self.outcome = outcome
        self.statement_id = statement_id
        self.retry_after = retry_after
        self.retryable = retryable
        self.transient = transient
        self.operation = operation

    def statement_timeout(self) -> StatementTimeoutDetails | None:
        """Parse structured timeout diagnostics from a terminal `statement_timeout` failure."""
        if not isinstance(self, StatementFailed) or self.code != "statement_timeout":
            return None
        if not isinstance(self.details, dict):
            return None
        timeout_seconds = _positive_seconds(self.details.get("timeout_seconds"))
        if timeout_seconds is None:
            return None
        estimated_seconds: float | None = None
        if "estimated_seconds" in self.details and self.details["estimated_seconds"] is not None:
            estimated_seconds = _positive_seconds(self.details["estimated_seconds"])
            if estimated_seconds is None:
                return None
        raw_cause = self.details.get("cause")
        cause: StatementTimeoutCause = "unknown"
        if raw_cause == "queued":
            cause = "queued"
        elif raw_cause == "running":
            cause = "running"
        elif raw_cause == "estimated":
            cause = "estimated"
        elif raw_cause is None and estimated_seconds is not None:
            cause = "estimated"
        return StatementTimeoutDetails(
            timeout_seconds=timeout_seconds,
            estimated_seconds=estimated_seconds,
            cause=cause,
        )

    def diagnostic_annotations(self) -> list[DiagnosticAnnotation] | None:
        """Parse validated UTF-8 byte-span annotations from structured error details."""
        if not isinstance(self.details, dict):
            return None
        items = self.details.get("annotations")
        if not isinstance(items, list) or not items:
            return None
        annotations: list[DiagnosticAnnotation] = []
        for item in items:
            if not isinstance(item, dict):
                return None
            start = item.get("start")
            end = item.get("end")
            message = item.get("message")
            if (
                type(start) is not int
                or type(end) is not int
                or start < 0
                or start > end
                or not isinstance(message, str)
            ):
                return None
            annotations.append(DiagnosticAnnotation(start=start, end=end, message=message))
        return annotations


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
