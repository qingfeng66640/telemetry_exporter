"""``llm_delta`` 区间增量段的单元测试。

用假的 collector 替身，验证：
- 区间是 (上次采集时刻, 本次采集时刻)，不重叠
- 首次采集标记 ``partial=True``
- 失败不推进状态（避免丢区间）
- 脱敏后的字段名
"""

from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from plugins.telemetry_exporter.delta_collector import DeltaCollector  # noqa: E402
from plugins.telemetry_exporter.masker import IdentifierMasker  # noqa: E402


class FakeCollector:
    """``src.kernel.llm.stats.collector`` 的最小替身。

    ``enabled`` 在框架里是 @property，这里也用 property，
    免得子类覆写时报 "has no setter"。
    """

    def __init__(self, window_hours: float = 5.0, enabled: bool = True) -> None:
        self.window_hours = window_hours
        self._enabled = enabled
        self.calls: list[tuple[float, float]] = []
        self.by_time_range: dict[str, Any] = {}
        self.by_request_name: list[dict[str, Any]] = []
        self.fail_summary = False

    @property
    def enabled(self) -> bool:
        return self._enabled

    async def get_by_time_range(self, start_ts: float, end_ts: float) -> dict[str, Any]:
        self.calls.append((start_ts, end_ts))
        if self.fail_summary:
            raise RuntimeError("boom")
        return dict(self.by_time_range)

    async def get_request_name_window_summary(
        self, start_ts: float, end_ts: float, limit: int = 10
    ) -> list[dict[str, Any]]:
        self.calls.append((start_ts, end_ts))
        return list(self.by_request_name)


@pytest.fixture()
def fake(monkeypatch) -> FakeCollector:
    collector = FakeCollector()
    import plugins.telemetry_exporter.delta_collector as module

    monkeypatch.setattr(module, "_get_collector", lambda: collector)
    return collector


def test_first_collect_is_partial(fake: FakeCollector) -> None:
    delta = DeltaCollector(masker=None)
    result = asyncio.run(delta.collect())

    assert result["available"] is True
    data = result["data"]
    assert data["partial"] is True, "首次采集的窗口不完整"
    # 区间应约等于一个窗口长度
    span = data["window_end"] - data["window_start"]
    assert 4.5 * 3600 < span < 5.5 * 3600, f"区间长度异常：{span}"


def test_second_collect_window_is_short_and_not_partial(fake: FakeCollector) -> None:
    delta = DeltaCollector(masker=None)
    asyncio.run(delta.collect())
    time.sleep(0.05)
    result = asyncio.run(delta.collect())

    data = result["data"]
    assert data["partial"] is False
    # 第二次的区间应当很短（两次采集之间）
    span = data["window_end"] - data["window_start"]
    assert span < 60, f"第二次区间应是两次采集之间，实际 {span}"


def test_windows_do_not_overlap(fake: FakeCollector) -> None:
    """核心保证：相邻两个增量窗口不重叠。"""
    delta = DeltaCollector(masker=None)
    first = asyncio.run(delta.collect())["data"]
    time.sleep(0.05)
    second = asyncio.run(delta.collect())["data"]

    # 第二个窗口的起点 == 第一个窗口的终点
    assert second["window_start"] == pytest.approx(first["window_end"])


def test_summary_normalized(fake: FakeCollector) -> None:
    fake.by_time_range = {
        "window_hours": 5.0,
        "total_requests": 12,
        "success_count": 11,
        "error_count": 1,
        "success_rate": 0.9167,
        "total_prompt_tokens": 1200,
        "total_completion_tokens": 3400,
        "total_tokens": 4600,
        "total_cache_hit_tokens": 800,
        "total_cache_miss_tokens": 100,
        "cache_hit_rate": 0.888,
        "total_cost": 0.0123,
        "avg_latency": 1.24,
    }
    delta = DeltaCollector(masker=None)
    data = asyncio.run(delta.collect())["data"]
    summary = data["summary"]
    assert summary["total_requests"] == 12
    assert summary["total_tokens"] == 4600
    assert summary["success_rate"] == pytest.approx(0.9167)
    assert summary["total_cost"] == pytest.approx(0.0123)
    # 不应带出窗口字段（增量段不需要 window_hours）
    assert "window_hours" not in summary


def test_summary_fills_missing_fields(fake: FakeCollector) -> None:
    """框架只返回部分字段时，缺失的要补 0 而不是 KeyError。"""
    fake.by_time_range = {"total_requests": 3}
    delta = DeltaCollector(masker=None)
    data = asyncio.run(delta.collect())["data"]
    summary = data["summary"]
    assert summary["total_requests"] == 3
    assert summary["total_tokens"] == 0
    assert summary["success_rate"] == 0.0


def test_failure_does_not_advance_state(fake: FakeCollector) -> None:
    """采集失败时不能推进 last_collected_at，否则那段区间会被永久跳过。"""
    delta = DeltaCollector(masker=None)
    fake.fail_summary = True
    result = asyncio.run(delta.collect())
    assert result["available"] is False
    assert delta.last_collected_at is None

    # 恢复后应从当前重新开始
    fake.fail_summary = False
    ok = asyncio.run(delta.collect())
    assert ok["available"] is True


def test_disabled_collector_is_unavailable(monkeypatch) -> None:
    import plugins.telemetry_exporter.delta_collector as module

    monkeypatch.setattr(
        module, "_get_collector", lambda: FakeCollector(enabled=False)
    )
    result = asyncio.run(DeltaCollector(masker=None).collect())
    assert result["available"] is False
    assert "disabled" in result["reason"]


def test_model_rows_are_masked(fake: FakeCollector) -> None:
    """模型标识必须脱敏成 *_hash。"""
    masker = IdentifierMasker(hash_enabled=True, salt="salt", expose_model=False)
    fake.by_time_range = {"total_requests": 1}
    delta = DeltaCollector(masker=masker)

    # 注入一个假的按模型查询结果
    async def fake_query(collector, start, end):
        return [
            {
                "model_name": "gpt-secret",
                "model_identifier": "gpt-secret-2024",
                "api_provider": "http://10.0.0.1:8000/v1",
                "total_requests": 5,
                "success_count": 5,
                "error_count": 0,
                "total_tokens": 100,
                "total_cost": 0.01,
                "avg_latency": 1.0,
            }
        ]

    delta._query_by_model = staticmethod(fake_query)  # type: ignore[method-assign]
    data = asyncio.run(delta.collect())["data"]

    assert data["by_model"], "应当有按模型数据"
    row = data["by_model"][0]
    assert "model_name" not in row, f"明文模型名不应出现：{row}"
    assert "model_name_hash" in row
    assert row["model_name_hash"].startswith("h_")


def test_request_name_rows_have_no_sets(fake: FakeCollector) -> None:
    """request_name 聚合行含集合字段，必须转成可 JSON 序列化的列表。"""
    fake.by_request_name = [
        {
            "request_name": "chat",
            "request_count": 4,
            "model_identifiers": {"a", "b"},
            "model_names": {"x"},
            "base_urls": {"http://h"},
        }
    ]
    delta = DeltaCollector(masker=None)
    data = asyncio.run(delta.collect())["data"]

    row = data["by_request_name"][0]
    assert isinstance(row["model_identifiers"], list)
    import json

    json.dumps(data)  # 不抛异常即为可序列化


def test_reset_clears_state(fake: FakeCollector) -> None:
    delta = DeltaCollector(masker=None)
    asyncio.run(delta.collect())
    assert delta.last_collected_at is not None
    delta.reset()
    assert delta.last_collected_at is None
