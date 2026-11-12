"""JSON-safe local output never treats missing metrics as zero or exposes objects."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath
from typing import Any

import pytest

from telemetry_exporter.command import _dump
from telemetry_exporter.serialization import json_safe


class PrivateObject:
    """An unsupported object must not get to render its private state."""

    def __str__(self) -> str:
        """Fail if serialization tries to format an unsupported object."""
        raise AssertionError("private __str__ must not be called")

    def __repr__(self) -> str:
        """Fail if set ordering tries to inspect an unsupported object."""
        raise AssertionError("private __repr__ must not be called")


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf")])
def test_nonfinite_values_become_null_not_zero(value: float) -> None:
    """Strict JSON remains valid and unknown measurements remain distinguishable."""
    result = json_safe({"metric": value, "unknown": None, "zero": 0})
    assert result == {"metric": None, "unknown": None, "zero": 0}
    assert json.loads(json.dumps(result, allow_nan=False)) == result
    assert json.loads(_dump({"nested": [value]})) == {"nested": [None]}


def test_primitives_datetime_and_containers_remain_json_safe() -> None:
    """Known local values retain their meaning without modifying their source."""
    stamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    value = {"values": (True, False, 2, 1.5, None, "text"), "time": stamp, "set": {2, 1}}
    expected = {
        "values": [True, False, 2, 1.5, None, "text"],
        "time": stamp.isoformat(), "set": [1, 2],
    }
    assert json_safe(value) == expected
    assert json.loads(_dump(value)) == expected
    assert isinstance(value["values"], tuple)


def test_cycles_are_marked_but_shared_values_are_not_cycles() -> None:
    """Only the active recursion path counts as a cycle."""
    cycle: list[Any] = []
    mapping: dict[str, Any] = {"items": cycle}
    cycle.append(mapping)
    shared = {"value": None}
    result = json_safe({"cycle": cycle, "shared": [shared, shared]})
    assert result == {
        "cycle": [{"items": "<circular>"}],
        "shared": [{"value": None}, {"value": None}],
    }
    assert json.loads(json.dumps(result, allow_nan=False)) == result


@pytest.mark.parametrize("path", [
    Path("private/root/config.toml"),
    PurePosixPath("/private/root/config.toml"),
    PureWindowsPath("C:/private/root/config.toml"),
])
def test_paths_are_redacted_in_values_and_dictionary_keys(path: PurePath) -> None:
    """Local paths expose only a basename, regardless of the host's path flavour."""
    result = json_safe({"path": path, path: "value"})
    assert result == {"path": "<path:config.toml>", "<path:config.toml>": "value"}
    assert "private" not in _dump(result)


@pytest.mark.parametrize("container", ["value", "key", "set"])
def test_unknown_objects_never_render_or_become_zero(container: str) -> None:
    """Unknown keys and set elements are sanitized before stringification or sorting."""
    private = PrivateObject()
    value: Any = private
    expected: Any = "<unserializable>"
    if container == "key":
        value, expected = {private: None}, {"<unserializable>": None}
    elif container == "set":
        value, expected = {private}, ["<unserializable>"]
    assert json_safe(value) == expected
    assert json.loads(_dump(value)) == expected
