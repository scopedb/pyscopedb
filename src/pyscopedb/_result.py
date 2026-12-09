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
        if not isinstance(payload, dict) or payload.get("delivery", "inline") != "inline":
            raise ProtocolError("invalid statement result set")
        fields, count = _validate_metadata(payload)
        rows = cls._validate_chunk_rows(payload, num_fields=len(fields), expected_count=count)
        return cls(fields, tuple(tuple(row) for row in rows))

    @staticmethod
    def _validate_chunked_manifest(payload: Any) -> tuple[int, list[int]]:
        if not isinstance(payload, dict) or payload.get("delivery") != "chunked":
            raise ProtocolError("invalid statement result set")
        fields, count = _validate_metadata(payload)
        chunks = payload.get("chunks")
        if not isinstance(chunks, list):
            raise ProtocolError("invalid statement result set")
        counts = []
        for chunk in chunks:
            if not isinstance(chunk, dict) or any(
                type(chunk.get(key)) is not int or chunk[key] < 0
                for key in ("num_rows", "uncompressed_bytes")
            ):
                raise ProtocolError("invalid statement result set")
            counts.append(chunk["num_rows"])
        if sum(counts) != count:
            raise ProtocolError("invalid statement result set")
        return len(fields), counts

    @staticmethod
    def _validate_chunk_rows(
        payload: Any, *, num_fields: int, expected_count: int
    ) -> list[list[str | None]]:
        if not isinstance(payload, dict):
            raise ProtocolError("invalid statement result set")
        rows = payload.get("rows")
        if not isinstance(rows, list) or len(rows) != expected_count:
            raise ProtocolError("invalid statement result set")
        for row in rows:
            if (
                not isinstance(row, list)
                or len(row) != num_fields
                or any(cell is not None and not isinstance(cell, str) for cell in row)
            ):
                raise ProtocolError("invalid statement result set")
        return rows


def _validate_metadata(payload: dict[str, Any]) -> tuple[tuple[Field, ...], int]:
    metadata = payload.get("metadata")
    if payload.get("format") != "json" or not isinstance(metadata, dict):
        raise ProtocolError("invalid statement result set")
    raw_fields = metadata.get("fields")
    count = metadata.get("num_rows")
    if not isinstance(raw_fields, list) or type(count) is not int or count < 0:
        raise ProtocolError("invalid statement result set")
    fields = []
    for field in raw_fields:
        if (
            not isinstance(field, dict)
            or not isinstance(field.get("name"), str)
            or not isinstance(field.get("data_type"), str)
        ):
            raise ProtocolError("invalid statement result set")
        fields.append(Field(field["name"], field["data_type"]))
    return tuple(fields), count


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
