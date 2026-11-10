"""待发增量合并、容量上界、消费时机及不重放契约。"""

from __future__ import annotations

import asyncio
from copy import deepcopy
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from telemetry_exporter import exporter as exporter_module
from telemetry_exporter.config import TelemetryExporterConfig
from telemetry_exporter.delta_buffer import MAX_IDENTITY_VALUES, PendingDelta
from telemetry_exporter.delta_collector import MAX_MODEL_ROWS, MAX_REQUEST_NAME_ROWS
from telemetry_exporter.exporter import TelemetryExporter


def segment(
    start: float, end: float, count: int = 1, *, partial: bool = False,
    model: str = "m", name: str = "chat", latency: float = 2.0,
) -> dict[str, Any]:
    """构造包含所有可加量、均值及归因集合的区间信封。"""
    summary = {
        "total_requests": count, "success_count": count, "error_count": 0,
        "total_prompt_tokens": count * 60, "total_completion_tokens": count * 40,
        "total_tokens": count * 100, "total_cache_hit_tokens": count * 20,
        "total_cache_miss_tokens": count * 80, "total_cost": count * 0.01,
        "avg_latency": latency, "success_rate": 1.0, "cache_hit_rate": 0.2,
    }
    by_name = {key: value for key, value in summary.items() if key not in (
        "total_requests", "avg_latency",
    )}
    by_name.update({
        "request_name": name, "request_count": count, "average_latency": latency,
        "average_prompt_tokens_per_request": 60.0,
        "average_completion_tokens_per_request": 40.0,
        "average_tokens_per_request": 100.0,
        "average_request_interval_seconds": (end - start) / (count - 1) if count > 1 else 0,
        "first_request_at": start, "last_request_at": end,
        "model_identifier": model, "model_identifiers": [model],
        "model_names": [model], "base_urls": ["https://provider.example/v1"],
    })
    return {"available": True, "data": {
        "window_start": start, "window_end": end, "partial": partial,
        "summary": summary,
        "by_model": [{
            **summary, "model_name": model, "model_identifier": model,
            "api_provider": "https://provider.example/v1",
        }],
        "by_request_name": [by_name],
    }}


def test_weighted_merge_and_snapshot_immutability() -> None:
    """比率不是相加，延迟按请求数加权，间隔按全区间首尾重算。"""
    pending = PendingDelta()
    first = segment(0, 1, count=1, partial=True, latency=2)
    second = segment(1, 5, count=3, latency=6)
    for row in (second["data"]["summary"], *second["data"]["by_model"],
                *second["data"]["by_request_name"]):
        row["success_count"] = 1
        row["error_count"] = 2
        row["total_cache_hit_tokens"] = 0
        row["total_cache_miss_tokens"] = 300
    original = deepcopy(first)
    pending.add(first)
    pending.add(second)
    result = pending.peek()["data"]
    assert first == original
    assert result["partial"] is True
    assert (result["window_start"], result["window_end"]) == (0, 5)
    for row in (result["summary"], *result["by_model"], *result["by_request_name"]):
        assert row["total_tokens"] == 400
        assert row["total_cost"] == pytest.approx(0.04)
        assert row["success_rate"] == 0.5
        assert row["cache_hit_rate"] == 0.05
        assert row.get("avg_latency", row.get("average_latency")) == 5
    name = result["by_request_name"][0]
    assert name["average_request_interval_seconds"] == pytest.approx(5 / 3)
    assert name["average_tokens_per_request"] == 100
    result["summary"]["total_tokens"] = -1
    assert pending.peek()["data"]["summary"]["total_tokens"] == 400


def test_request_name_merges_model_identities() -> None:
    """同一功能跨模型时保留集合，但不伪装成单一模型。"""
    pending = PendingDelta()
    pending.add(segment(0, 1, model="a"))
    pending.add(segment(1, 2, model="b"))
    row = pending.peek()["data"]["by_request_name"][0]
    assert row["model_identifier"] == ""
    assert row["model_identifiers"] == ["a", "b"]
    assert len(pending.peek()["data"]["by_model"]) == 2


@pytest.mark.parametrize("dimension,limit", [
    ("by_model", MAX_MODEL_ROWS), ("by_request_name", MAX_REQUEST_NAME_ROWS),
])
def test_pending_cardinality_is_bounded(dimension: str, limit: int) -> None:
    """等待再久也不形成快照队列；超上限省略该归因维度，总量仍精确。"""
    pending = PendingDelta()
    for index in range(limit + 100):
        pending.add(segment(index, index + 1, model=f"m{index}", name=f"n{index}"))
    data = pending.peek()["data"]
    assert data["summary"]["total_tokens"] == (limit + 100) * 100
    assert data[dimension] == []
    assert data[f"{dimension}_truncated"] is True
    assert data["partial"] is False  # 归因截断不让精确 summary 失效。


def test_identity_sets_are_bounded() -> None:
    """单个 request_name 的模型集合也不能无界增长。"""
    pending = PendingDelta()
    for index in range(MAX_IDENTITY_VALUES + 1):
        pending.add(segment(index, index + 1, model=f"m{index}"))
    data = pending.peek()["data"]
    assert data["by_request_name"] == []
    assert data["by_request_name_truncated"] is True
    assert data["summary"]["total_requests"] == MAX_IDENTITY_VALUES + 1


def test_source_truncation_does_not_become_complete_on_merge() -> None:
    """源端 Top-N 不完整时必须显式保留此事实，不输出伪精确的合并排行。"""
    pending = PendingDelta()
    incoming = segment(0, 1)
    incoming["data"]["by_model_truncated"] = True
    pending.add(incoming)
    pending.add(segment(1, 2))
    assert pending.peek()["data"]["by_model_truncated"] is True
    assert pending.peek()["data"]["by_model"] == []


def test_duplicate_and_consumed_segments_are_not_replayed() -> None:
    """同一个 snapshot 再次传入 send 不得重复累计或在消费后复活。"""
    pending = PendingDelta()
    incoming = segment(0, 1)
    pending.add(incoming)
    pending.add(incoming)
    assert pending.peek()["data"]["summary"]["total_requests"] == 1
    pending.consume()
    pending.add(incoming)
    assert pending.peek()["available"] is False
    pending.add(segment(1, 2))
    assert pending.peek()["data"]["summary"]["total_requests"] == 1


@pytest.mark.parametrize("partial,start", [(True, 1), (False, 2), (False, 0.5)])
def test_partial_and_discontinuous_segments_are_not_exact(partial: bool, start: float) -> None:
    """启动 partial、缺口及重叠不能静默变成精确净消耗。"""
    pending = PendingDelta()
    pending.add(segment(0, 1))
    pending.add(segment(start, 3, partial=partial))
    assert pending.peek()["data"]["partial"] is True


@pytest.fixture()
def transport(monkeypatch: pytest.MonkeyPatch) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """使用 httpx 真实 JSON 编码，HTTP 边界仅替换 transport。"""
    bodies: list[dict[str, Any]] = []
    state: dict[str, Any] = {"status": 200, "block": None}
    original = httpx.AsyncClient

    async def handle(request: httpx.Request) -> httpx.Response:
        """在实际 HTTP 尝试开始后记录报文、注入失败或取消。"""
        import json

        bodies.append(json.loads(request.content))
        if state["block"] is not None:
            await state["block"].wait()
        return httpx.Response(state["status"])

    monkeypatch.setattr(exporter_module.httpx, "AsyncClient", lambda **kwargs: original(
        transport=httpx.MockTransport(handle), **kwargs,
    ))
    return bodies, state


def make_exporter() -> tuple[TelemetryExporter, TelemetryExporterConfig]:
    """使用默认 300s 外发间隔，保留动态配置对象。"""
    config = TelemetryExporterConfig()
    config.exporter.enabled = True
    config.exporter.endpoint = "https://receiver.invalid/ingest"
    return TelemetryExporter(config.exporter), config


async def test_default_cadence_retains_all_five_segments(
    transport: tuple[list[dict[str, Any]], dict[str, Any]], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """默认 60s 采集/300s 外发，不能只发送第五个采集段。"""
    bodies, _ = transport
    exporter, _ = make_exporter()
    clock = SimpleNamespace(now=1000.0)
    monkeypatch.setattr(exporter_module, "time", SimpleNamespace(time=lambda: clock.now))
    assert await exporter.send({"collected_at": 0, "llm_delta": segment(0, 1, partial=True)})
    for index in range(1, 6):
        clock.now = 1000 + 60 * index
        sent = await exporter.send({"collected_at": index, "llm_delta": segment(index, index + 1)})
        assert sent is (index == 5)
    assert len(bodies) == 2
    data = bodies[1]["payload"]["llm_delta"]["data"]
    assert data["summary"]["total_tokens"] == 500
    assert data["by_model"][0]["total_tokens"] == 500
    assert data["by_request_name"][0]["total_tokens"] == 500
    assert data["partial"] is False
    assert data["window_start"] == 1
    assert data["window_end"] == 6


async def test_failure_pause_reset_does_not_replay_attempted_delta(
    transport: tuple[list[dict[str, Any]], dict[str, Any]],
) -> None:
    """404 立即熔断后人工恢复，只发送未尝试的新段，失败旧段绝不回填。"""
    bodies, state = transport
    exporter, config = make_exporter()
    config.exporter.interval_seconds = 0
    config.exporter.max_consecutive_failures = 1
    state["status"] = 404
    assert await exporter.send({"llm_delta": segment(0, 1)}) is False
    assert exporter.paused
    assert await exporter.send({"llm_delta": segment(1, 2)}) is False
    assert len(bodies) == 1
    exporter.reset()
    state["status"] = 200
    assert await exporter.send({"llm_delta": segment(2, 3)}) is True
    data = bodies[-1]["payload"]["llm_delta"]["data"]
    assert data["summary"]["total_tokens"] == 200
    assert data["window_start"] == 1
    assert data["partial"] is False


async def test_unavailable_latest_delta_still_flushes_pending(
    transport: tuple[list[dict[str, Any]], dict[str, Any]],
) -> None:
    """下一轮单源超时不能导致此前成功采集的待发增量消失。"""
    bodies, _ = transport
    exporter, config = make_exporter()
    exporter._next_allowed_at = float("inf")
    assert not await exporter.send({"llm_delta": segment(0, 1)})
    exporter.reset()
    config.exporter.interval_seconds = 0
    assert await exporter.send({"llm_delta": {"available": False, "reason": "timeout"}})
    assert bodies[-1]["payload"]["llm_delta"]["data"]["summary"]["total_tokens"] == 100


async def test_payload_construction_failure_retains_pending(
    transport: tuple[list[dict[str, Any]], dict[str, Any]], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """尚未 post 的本地构造失败不会消费增量。"""
    bodies, _ = transport
    exporter, config = make_exporter()
    config.exporter.interval_seconds = 0
    build = exporter._build_payload

    def fail(snapshot: dict[str, Any]) -> dict[str, Any]:
        """模拟序列化前失败。"""
        raise ValueError("payload failed")

    monkeypatch.setattr(exporter, "_build_payload", fail)
    assert not await exporter.send({"llm_delta": segment(0, 1)})
    assert not bodies
    monkeypatch.setattr(exporter, "_build_payload", build)
    exporter.reset()
    assert await exporter.send({"llm_delta": segment(1, 2)})
    assert bodies[-1]["payload"]["llm_delta"]["data"]["summary"]["total_tokens"] == 200


async def test_post_cancellation_consumes_only_attempted_data(
    transport: tuple[list[dict[str, Any]], dict[str, Any]],
) -> None:
    """post 已开始后被取消也不能重放；在途跳过的新段则必须保留。"""
    bodies, state = transport
    exporter, config = make_exporter()
    config.exporter.interval_seconds = 0
    state["block"] = asyncio.Event()
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(exporter.send({"llm_delta": segment(0, 1)}), timeout=0.02)
    assert len(bodies) == 1
    assert exporter.status()["inflight"] == 0
    exporter._inflight = 1
    assert not await exporter.send({"llm_delta": segment(1, 2)})
    exporter._inflight = 0
    state["block"] = None
    assert await exporter.send({"llm_delta": segment(2, 3)})
    assert bodies[-1]["payload"]["llm_delta"]["data"]["summary"]["total_tokens"] == 200


async def test_old_snapshot_cannot_consume_new_pending(
    transport: tuple[list[dict[str, Any]], dict[str, Any]],
) -> None:
    """旧A重复调用不能把新B增量塞进A的已使用去重键。"""
    bodies, _ = transport
    exporter, config = make_exporter()
    first = {"collected_at": 1, "llm_delta": segment(0, 1)}
    second = {"collected_at": 2, "llm_delta": segment(1, 2)}
    assert await exporter.send(first)
    assert not await exporter.send(second)
    exporter.reset()
    assert not await exporter.send(first)
    assert exporter._pending_delta.peek()["data"]["summary"]["total_tokens"] == 100
    config.exporter.interval_seconds = 0
    assert await exporter.send(second)
    assert [body["dedup_key"] for body in bodies] == [f"{exporter.instance_id}:1", f"{exporter.instance_id}:2"]
    assert bodies[-1]["payload"]["llm_delta"]["data"]["window_end"] == 2


async def test_same_snapshot_timestamp_keeps_new_delta_until_new_identity(
    transport: tuple[list[dict[str, Any]], dict[str, Any]],
) -> None:
    """采集时间四舍五入相同也不能以同一key发送不同增量。"""
    bodies, _ = transport
    exporter, config = make_exporter()
    config.exporter.interval_seconds = 0
    assert await exporter.send({"collected_at": 1, "llm_delta": segment(0, 1)})
    assert not await exporter.send({"collected_at": 1, "llm_delta": segment(1, 2)})
    assert await exporter.send({"collected_at": 2, "llm_delta": segment(2, 3)})
    assert len(bodies) == 2
    assert bodies[-1]["payload"]["llm_delta"]["data"]["summary"]["total_tokens"] == 200


def test_observation_semantic_survives_merge_and_mixed_is_partial() -> None:
    """不能在待发合并时丢掉新观测口径声明或让混合口径假装精确。"""
    pending = PendingDelta()
    first = segment(0, 1)
    second = segment(1, 2)
    for item in (first, second):
        item["data"]["semantic"] = "committed_records_since_observation"
        pending.add(item)
    assert pending.peek()["data"]["semantic"] == "committed_records_since_observation"
    assert not pending.peek()["data"]["partial"]
    pending.add(segment(2, 3))
    assert pending.peek()["data"]["semantic"] == "mixed"
    assert pending.peek()["data"]["partial"]
