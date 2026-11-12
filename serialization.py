"""Utilities for safe local telemetry serialization."""

from __future__ import annotations

from datetime import datetime
import math
from pathlib import PurePath
from typing import Any


def json_safe(value: Any, seen: frozenset[int] = frozenset()) -> Any:
    """Convert values to JSON-safe data without exposing paths or object reprs."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, (dict, list, tuple, set)):
        marker = id(value)
        if marker in seen:
            return "<circular>"
        nested = seen | {marker}
        if isinstance(value, dict):
            return {str(json_safe(key, nested)): json_safe(item, nested) for key, item in value.items()}
        if isinstance(value, set):
            return sorted((json_safe(item, nested) for item in value), key=repr)
        return [json_safe(item, nested) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, PurePath):
        return f"<path:{value.name}>"
    if isinstance(value, datetime):
        return value.isoformat()
    return "<unserializable>"
