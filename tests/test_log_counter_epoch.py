"""日志计数周期与双端 v2 安全快照合同回归。"""
from __future__ import annotations

import asyncio
import importlib.util
import os
from copy import deepcopy
from pathlib import Path
from types import ModuleType
from typing import Any
from uuid import UUID

import pytest

from telemetry_exporter import log_counter
from telemetry_exporter.log_counter import LogLevelCounter
from telemetry_exporter.v2_codec import ProtocolError, make_content, validate_content
from telemetry_exporter.v2_source import safe_snapshot


@pytest.fixture
def receiver_codec() -> ModuleType:
    """仅装载可选的接收端纯 codec，不连接数据库或外部服务。"""
    root = os.environ.get("TELEMETRY_RECEIVER_ROOT")
    if not root:
        pytest.skip("TELEMETRY_RECEIVER_ROOT is not configured")
    spec = importlib.util.spec_from_file_location(
        "receiver_counter_epoch_codec", Path(root) / "server/app/core/batch_v2.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def content_with_counter() -> dict:
    """创建带独立日志周期的合法批次。"""
    counter = LogLevelCounter()
    counter.record("ERROR")
    snapshot = safe_snapshot({"logs": {"available": True, "data": counter.snapshot()}})
    return make_content(
        "11111111-1111-4111-8111-111111111111",
        "22222222-2222-4222-8222-222222222222",
        0, 1800000000, [], {"status": "complete", "reasons": []}, snapshot,
    )


def test_counter_epoch_is_stable_until_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    """同周期稳定；重置即使新累计反超旧值也可被显式识别。"""
    monkeypatch.setattr(log_counter.time, "time", lambda: 1800000000.25)
    counter = LogLevelCounter()
    for _ in range(100):
        counter.record("ERROR")
    before = counter.snapshot()
    assert str(UUID(before["counter_epoch"])) == before["counter_epoch"]
    assert counter.snapshot()["counter_epoch"] == before["counter_epoch"]
    monkeypatch.setattr(log_counter.time, "time", lambda: 1800000300.5)
    counter.reset()
    for _ in range(120):
        counter.record("ERROR")
    after = counter.snapshot()
    assert before["error"] == 100 and after["error"] == 120
    assert after["counter_epoch"] != before["counter_epoch"]
    assert after["counter_started_at"] == 1800000300.5
    assert LogLevelCounter().snapshot()["counter_epoch"] != after["counter_epoch"]


def test_counter_snapshot_cross_validates(receiver_codec: ModuleType) -> None:
    """安全过滤必须保留周期，且双方无需改变投递流或 LLM source epoch。"""
    content = content_with_counter()
    data = content["payload"]["snapshot_metrics"]["logs"]["data"]
    assert "counter_epoch" in data and isinstance(data["counter_started_at"], str)
    assert data["by_level"] == {"CRITICAL": 0, "ERROR": 1, "WARNING": 0}
    validate_content(content)
    assert receiver_codec.validate_content(content) is content
    legacy = deepcopy(content)
    legacy_data = legacy["payload"]["snapshot_metrics"]["logs"]["data"]
    legacy_data.pop("counter_epoch")
    legacy_data.pop("counter_started_at")
    validate_content(legacy)
    receiver_codec.validate_content(legacy)


@pytest.mark.parametrize("by_level", [
    {}, {"INFO": 0}, {"TRACE": None},
    {level: index for index, level in enumerate(("TRACE", "DEBUG", "INFO", "SUCCESS", "WARNING", "ERROR", "CRITICAL"))},
])
def test_fixed_log_breakdown_cross_validates(receiver_codec: ModuleType, by_level: dict) -> None:
    """七个固定级别及缺键、零和未知在双方codec保持一致。"""
    content = content_with_counter()
    content["payload"]["snapshot_metrics"]["logs"]["data"]["by_level"] = by_level
    validate_content(content)
    assert receiver_codec.validate_content(content) is content


@pytest.mark.parametrize("shape", ["absent", "empty", "fixed"])
@pytest.mark.parametrize("value", [False, True, -1, "private", {}, 1.25])
def test_invalid_other_levels_cross_validates_as_unknown(
    receiver_codec: ModuleType, shape: str, value: object,
) -> None:
    """无自定义级别也必须清洗other_levels；直接非法wire双方均拒绝。"""
    data = {"other_levels": value}
    if shape != "absent":
        data["by_level"] = {} if shape == "empty" else {"INFO": 0}
    snapshot = {"logs": {"available": True, "data": data}}
    content = content_with_counter()
    content["payload"]["snapshot_metrics"] = safe_snapshot(snapshot)
    assert content["payload"]["snapshot_metrics"]["logs"]["data"]["other_levels"] is None
    validate_content(content)
    receiver_codec.validate_content(content)
    content["payload"]["snapshot_metrics"] = snapshot
    with pytest.raises(ProtocolError):
        validate_content(content)
    with pytest.raises(receiver_codec.ProtocolError):
        receiver_codec.validate_content(content)


@pytest.mark.parametrize(
    ("field", "bad"),
    [("counter_epoch", "not-a-uuid"), ("counter_epoch", None),
     ("counter_started_at", "-1"), ("counter_started_at", "1.00"),
     ("counter_started_at", 10), ("counter_started_at", None)],
)
def test_counter_identity_rejected_by_both_codecs(
    receiver_codec: ModuleType, field: str, bad: object,
) -> None:
    """周期和起点不能成为任意文本或不规范值的隐藏通道。"""
    content = content_with_counter()
    content["payload"]["snapshot_metrics"]["logs"]["data"][field] = bad
    with pytest.raises(ProtocolError):
        validate_content(content)
    with pytest.raises(receiver_codec.ProtocolError):
        receiver_codec.validate_content(content)


@pytest.mark.parametrize("missing", ["counter_epoch", "counter_started_at"])
def test_counter_identity_requires_pair(receiver_codec: ModuleType, missing: str) -> None:
    """允许旧快照不含周期，但不得接收半个周期身份。"""
    content = content_with_counter()
    content["payload"]["snapshot_metrics"]["logs"]["data"].pop(missing)
    with pytest.raises(ProtocolError):
        validate_content(content)
    with pytest.raises(receiver_codec.ProtocolError):
        receiver_codec.validate_content(content)


class ClosingEvents:
    """只在测试内保存回调，在退订过程中送入一条已到达的尾部日志。"""

    def __init__(self) -> None:
        """不接触或 monkeypatch 运行中的核心总线。"""
        self.callback = None
        self.unregister_entered = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()
        self.fail_unregister = False
        self.registered = False

    async def create_temporary_handler(self, names: list[str], callback: Any, priority: int = 0) -> str:
        """记录独立回调，模拟公开事件 API。"""
        self.callback = callback
        self.registered = True
        return "isolated-log-counter"

    async def unregister_temporary_handler(self, identity: str) -> bool:
        """在真正退订前送入尾部，允许测试控制延迟或失败。"""
        self.unregister_entered.set()
        await self.release.wait()
        assert self.callback is not None
        await self.callback("log_output", {"level": "WARNING"})
        if self.fail_unregister:
            raise RuntimeError("private URL key exception content")
        self.registered = False
        return True


@pytest.mark.parametrize("reset", [True, False])
async def test_stop_returns_final_snapshot_after_unsubscribe_before_reset(reset: bool, tmp_path: Path) -> None:
    """默认保留旧清零语义；返回值含已收到的退订尾部且可独立持久化。"""
    from telemetry_exporter.observation_codec import make_observation
    from telemetry_exporter.observation_store import ObservationStore

    api = ClosingEvents()
    subscriber = log_counter.LogCounterSubscriber(event_api=api)
    assert await subscriber.start()
    subscriber.counter.record("ERROR")
    epoch = subscriber.snapshot()["counter_epoch"]
    final = await subscriber.stop(reset=reset)
    assert final["counter_epoch"] == epoch
    assert final["error"] == 1 and final["warning"] == 1 and final["total"] == 2
    current = subscriber.snapshot()
    assert current["total"] == (0 if reset else 2)
    assert (current["counter_epoch"] != epoch) is reset
    store = ObservationStore(tmp_path / "logs.sqlite3", 4 * 1024**2)
    try:
        assert store.admit(make_observation("log_counts", final, 0))["durable"]
    finally:
        store.close()
    assert api.callback is not None
    await api.callback("log_output", {"level": "ERROR"})
    assert subscriber.snapshot() == current
    assert subscriber.last_stop_snapshot() == final


@pytest.mark.parametrize("reset", [True, False])
async def test_failed_unsubscribe_keeps_retryable_handle_and_final_snapshot(reset: bool) -> None:
    """退订错误必须上抛安全码并保留周期；旧回调禁用，重试成功才清空。"""
    api = ClosingEvents()
    api.fail_unregister = True
    subscriber = log_counter.LogCounterSubscriber(event_api=api)
    assert await subscriber.start()
    subscriber.counter.record("ERROR")
    epoch = subscriber.snapshot()["counter_epoch"]
    identity = subscriber._temporary_id
    try:
        with pytest.raises(log_counter.LogCounterStopError, match="^log_unsubscribe_failed$"):
            await subscriber.stop(reset=reset)
        final = subscriber.last_stop_snapshot()
        assert final is not None and final["counter_epoch"] == epoch
        assert final["error"] == 1 and final["warning"] == 1
        assert subscriber._temporary_id == identity and not subscriber.started
        assert api.registered and subscriber.snapshot() == final
        assert api.callback is not None
        await api.callback("log_output", {"level": "ERROR"})
        assert subscriber.snapshot() == final
        with pytest.raises(log_counter.LogCounterStopError, match="^log_unsubscribe_failed$"):
            await subscriber.stop(reset=reset)
        assert subscriber.last_stop_snapshot() == final
        assert subscriber.snapshot() == final and subscriber._temporary_id == identity
    finally:
        api.fail_unregister = False
        completed = await subscriber.stop()
    assert completed == final
    assert subscriber._temporary_id is None and not api.registered
    assert subscriber.snapshot()["total"] == 0
    assert subscriber.snapshot()["counter_epoch"] != epoch


async def test_stop_cancellation_drains_unsubscribe_and_retains_final_snapshot() -> None:
    """重复取消不提前 reset；协调器仍可获取已经冻结的最终样本。"""
    from src.kernel.concurrency import get_task_manager

    api = ClosingEvents()
    api.release.clear()
    subscriber = log_counter.LogCounterSubscriber(event_api=api)
    assert await subscriber.start()
    subscriber.counter.record("ERROR")
    stopping = get_task_manager().create_task(subscriber.stop(), name="log_stop_test", daemon=True).task
    await api.unregister_entered.wait()
    stopping.cancel()
    await asyncio.sleep(0)
    stopping.cancel()
    assert subscriber.snapshot()["error"] == 1
    api.release.set()
    with pytest.raises(asyncio.CancelledError):
        await stopping
    final = subscriber.last_stop_snapshot()
    assert final is not None and final["error"] == 1 and final["warning"] == 1
    assert subscriber.snapshot()["total"] == 0


async def test_hub_stop_propagates_failed_log_unsubscribe(tmp_path: Path) -> None:
    """独立验收反例：Hub 不得在日志 handler 仍登记时假报 stop 成功。"""
    from unittest.mock import AsyncMock

    from telemetry_exporter.config import TelemetryExporterConfig
    from telemetry_exporter.hub import TelemetryHub

    api = ClosingEvents()
    api.fail_unregister = True
    subscriber = log_counter.LogCounterSubscriber(event_api=api)
    assert await subscriber.start()
    subscriber.counter.record("ERROR", at=1)
    config = TelemetryExporterConfig()
    config.collector.collect_log_counts = False
    config.collector.interval_seconds = 0
    config.observations.store_path = str(tmp_path / "disabled.sqlite3")
    hub = TelemetryHub(config)
    hub._log_subscriber, hub._scheduler = subscriber, AsyncMock()
    try:
        with pytest.raises(log_counter.LogCounterStopError, match="^log_unsubscribe_failed$"):
            await hub.stop()
        assert api.registered and subscriber._temporary_id is not None
        final = subscriber.last_stop_snapshot()
        assert final is not None and final["error"] == 1
        assert hub._log_tail_pending == final
    finally:
        api.fail_unregister = False
        await hub.stop()
    assert not api.registered and subscriber._temporary_id is None
