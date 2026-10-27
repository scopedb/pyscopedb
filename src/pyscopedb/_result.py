"""Lossless wire rows and explicit conversions to Python values."""

from dataclasses import dataclass
from typing import Any, TypeAlias

from ._errors import ProtocolError

Value: TypeAlias = int | float | bool | str | None


@dataclass(frozen=True)
class Field:
    """A result column's name and ScopeDB data type."""

    name: str
    data_type: str


@dataclass(frozen=True)
class ResultSet:
    """An in-memory result; raw rows retain every cell exactly as received."""

    fields: tuple[Field, ...]
    raw_rows: tuple[tuple[str | None, ...], ...]

    @property
    def num_rows(self) -> int:
        return len(self.raw_rows)

    def to_values(self) -> list[list[Value]]:
        """Decode primitives; retain timestamp and complex cells as wire strings."""
        return [self._decode_row(row) for row in self.raw_rows]

    def to_objects(self) -> list[dict[str, Value]]:
        """Return rows keyed by unique column names; reject duplicate names."""
        names = self._unique_names()
        return [dict(zip(names, self._decode_row(row), strict=True)) for row in self.raw_rows]

    def first(self) -> dict[str, Value] | None:
        """Return the first named row, or None for an empty result."""
        if not self.raw_rows:
            return None
        return dict(zip(self._unique_names(), self._decode_row(self.raw_rows[0]), strict=True))

    def _unique_names(self) -> list[str]:
        names = [field.name for field in self.fields]
        if len(set(names)) != len(names):
            raise ValueError("duplicate column names; use to_values() or alias the columns")
        return names

    def _decode_row(self, row: tuple[str | None, ...]) -> list[Value]:
        result: list[Value] = []
        for field, cell in zip(self.fields, row, strict=True):
            try:
                result.append(_decode_cell(cell, field.data_type))
            except ValueError as exc:
                raise ProtocolError(
                    f"invalid {field.data_type} cell in column {field.name!r}"
                ) from exc
        return result

    @classmethod
    def _from_wire(cls, payload: Any) -> "ResultSet":
        try:
            if payload["format"] != "json":
                raise ValueError("expected JSON result format")
            fields = tuple(
                Field(field["name"], field["data_type"]) for field in payload["metadata"]["fields"]
            )
            if any(not isinstance(f.name, str) or not isinstance(f.data_type, str) for f in fields):
                raise ValueError("invalid field metadata")
            raw_rows = payload["rows"]
            count = payload["metadata"]["num_rows"]
            if (
                type(count) is not int
                or count < 0
                or not isinstance(raw_rows, list)
                or count != len(raw_rows)
            ):
                raise ValueError("invalid result row count")
            rows = []
            for row in raw_rows:
                if not isinstance(row, list) or len(row) != len(fields):
                    raise ValueError("invalid result row width")
                if any(cell is not None and not isinstance(cell, str) for cell in row):
                    raise ValueError("invalid result cell")
                rows.append(tuple(row))
            return cls(fields, tuple(rows))
        except (KeyError, TypeError, ValueError) as exc:
            raise ProtocolError("invalid statement result set") from exc


def _decode_cell(cell: str | None, data_type: str) -> Value:
    if cell is None:
        return None
    if data_type in {"int", "uint"}:
        digits = cell.removeprefix("-")
        if not digits or not digits.isascii() or not digits.isdecimal():
            raise ValueError("expected a decimal integer")
        value = int(cell)
        low, high = (0, 2**64 - 1) if data_type == "uint" else (-(2**63), 2**63 - 1)
        if not low <= value <= high:
            raise ValueError("integer out of range")
        return value
    if data_type == "float":
        return float(cell)
    if data_type == "boolean":
        if cell not in {"true", "false"}:
            raise ValueError("expected true or false")
        return cell == "true"
    return cell
