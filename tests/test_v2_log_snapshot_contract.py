"""日志分级快照的客户端白名单、未知值与保密边界回归。"""

from __future__ import annotations

import json
from typing import Any

import pytest

from telemetry_exporter.v2_codec import MAX_INTEGER, ProtocolError, _validate_snapshot
from telemetry_exporter.v2_source import safe_snapshot

LEVELS = ("TRACE", "DEBUG", "INFO", "SUCCESS", "WARNING", "ERROR", "CRITICAL")


def test_standard_log_levels_survive_sanitizer_without_mutating_source() -> None:
    """协议七级计数保留，空值不补零，输入不被改写。"""
    counts = {level: index for index, level in enumerate(LEVELS)}
    counts["TRACE"] = None
    source = {"logs": {"available": True, "data": {"total": 21, "by_level": counts}}}
    original = json.dumps(source, sort_keys=True)
    result = safe_snapshot(source)
    assert result["logs"]["data"]["by_level"] == counts
    assert result["logs"]["data"]["total"] == 21
    assert json.dumps(source, sort_keys=True) == original
    _validate_snapshot(result)


def test_nonstandard_level_names_are_counted_without_exporting_labels() -> None:
    """固定协议外的级别只归并数量，不扩大可外传标签集合。"""
    counts = {"INFO": 0, "ERROR": 1, "private-label": 3, "<secret>": 4}
    result = safe_snapshot({"logs": {"available": True, "data": {
        "by_level": counts, "other_levels": 2, "total": 10,
    }}})
    data = result["logs"]["data"]
    assert data["by_level"] == {"INFO": 0, "ERROR": 1}
    assert data["other_levels"] == 9
    assert "private-label" not in json.dumps(result)
    assert "secret" not in json.dumps(result)
    _validate_snapshot(result)


@pytest.mark.parametrize("value", [True, False, -1, 1.25, MAX_INTEGER + 1, "private", {}])
def test_invalid_level_count_stays_unknown(value: Any) -> None:
    """不合法计数只保留未知，不能变成零或正文。"""
    result = safe_snapshot({"logs": {"available": True, "data": {"by_level": {"INFO": value}}}})
    assert result["logs"]["data"]["by_level"] == {"INFO": None}
    _validate_snapshot(result)


@pytest.mark.parametrize("value", [True, -1, "private", {}, MAX_INTEGER])
def test_nonstandard_level_aggregation_cannot_invent_or_overflow_counts(value: Any) -> None:
    """未知输入或归并溢出要显式未知，不截成安全范围内的假计数。"""
    result = safe_snapshot({"logs": {"available": True, "data": {
        "by_level": {"private-level": value}, "other_levels": 1,
    }}})
    assert result["logs"]["data"]["by_level"] == {}
    assert result["logs"]["data"]["other_levels"] is None
    _validate_snapshot(result)


def test_absent_empty_and_zero_breakdown_remain_distinct() -> None:
    """没有分级、空分级和已观测零计数不能互相填补。"""
    absent = safe_snapshot({"logs": {"available": True, "data": {"total": 0}}})
    empty = safe_snapshot({"logs": {"available": True, "data": {"by_level": {}}}})
    zero = safe_snapshot({"logs": {"available": True, "data": {"by_level": {"INFO": 0}}}})
    assert "by_level" not in absent["logs"]["data"]
    assert empty["logs"]["data"]["by_level"] == {}
    assert zero["logs"]["data"]["by_level"] == {"INFO": 0}


@pytest.mark.parametrize("value", [True, -1, 1.25, MAX_INTEGER + 1, "private", {}])
def test_codec_rejects_invalid_log_count_even_without_sanitizer(value: Any) -> None:
    """直接wire构造也必须受整数上限约束，不能绕过安全转换。"""
    with pytest.raises(ProtocolError):
        _validate_snapshot({"logs": {"data": {"by_level": {"INFO": value}}}})


def test_high_cardinality_level_labels_do_not_expand_wire_shape() -> None:
    """即使源级别数量很高，wire字典仍只有固定键且数量不丢。"""
    levels = {f"private-{index}": 1 for index in range(5000)}
    levels["ERROR"] = 3
    result = safe_snapshot({"logs": {"available": True, "data": {
        "by_level": levels, "other_levels": 2, "total": 5005,
    }}})
    assert result["logs"]["data"]["by_level"] == {"ERROR": 3}
    assert result["logs"]["data"]["other_levels"] == 5002
    assert "private-" not in json.dumps(result)
    _validate_snapshot(result)


def test_codec_rejects_arbitrary_log_labels() -> None:
    """新增by_level不能把任意动态字典变成合法载荷。"""
    with pytest.raises(ProtocolError):
        _validate_snapshot({"logs": {"data": {"by_level": {"private": 1}}}})
