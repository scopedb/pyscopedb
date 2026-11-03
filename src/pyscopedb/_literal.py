"""Encode data values in ScopeQL queries."""

import json


def string_literal(value: str) -> str:
    """Return one double-quoted ScopeQL string value, suitable for a value expression."""
    if not isinstance(value, str):
        raise TypeError("ScopeQL string literals require str")
    value.encode("utf-8")  # ScopeQL strings contain Unicode scalar values.
    return json.dumps(value, ensure_ascii=False)
