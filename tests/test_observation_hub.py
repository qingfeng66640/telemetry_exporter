"""独立观测在Hub的启用门禁、路径隔离及可重入尾部交接。"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from src.app.plugin_system.api import event_api
from src.core.components.types import EventType
from telemetry_exporter import hub as hub_module
from telemetry_exporter.config import TelemetryExporterConfig
from telemetry_exporter.hub import TelemetryHub
from telemetry_exporter.observation_paths import validate_observation_path


def local_settings(tmp_path: Path) -> TelemetryExporterConfig:
    """配置全部仅指向本用例目录，不开启远端。"""
    settings = TelemetryExporterConfig()
    settings.collector.interval_seconds = 0
    settings.collector.collect_log_counts = False
    settings.delivery.spool_path = str(tmp_path / "facts.sqlite3")
    settings.observations.store_path = str(tmp_path / "observations.sqlite3")
    return settings


@pytest.mark.parametrize("suffix", ["", "-wal", "-shm", ".lock"])
def test_paths_reject_fact_source_and_sidecar_aliases(tmp_path: Path, suffix: str) -> None:
    """不打开SQLite之前拒绝所有受保护文件名。"""
    facts, source = tmp_path / "facts.sqlite3", tmp_path / "source.sqlite3"
    for forbidden in (facts, source):
        with pytest.raises(ValueError, match="observation_path_conflict"):
            validate_observation_path(str(forbidden) + suffix, spool_path=facts, source_path=source)


def test_paths_reject_hardlinks_without_modifying_original(tmp_path: Path) -> None:
    """路径字符串不同也不能允许观测写入同一物理文件。"""
    source, alias = tmp_path / "source.sqlite3", tmp_path / "alias.sqlite3"
    source.write_bytes(b"not-an-observation-store")
    os.link(source, alias)
    with pytest.raises(ValueError, match="observation_path_conflict"):
        validate_observation_path(alias, spool_path=tmp_path / "facts.sqlite3", source_path=source)
    assert source.read_bytes() == b"not-an-observation-store"


async def test_observations_disabled_do_not_open_a_database(tmp_path: Path) -> None:
    """新持久留存默认不启用，不能因升级自动产生副作用。"""
    settings = local_settings(tmp_path)
    hub = TelemetryHub(settings)
    try:
        await hub.start()
        assert hub.observation_status()["state"] == "not_configured"
        assert not Path(settings.observations.store_path).exists()
        page = await hub.read_observations()
        assert page["data"] == [] and page["meta"]["billing"] is False
    finally:
        await hub.stop()


async def test_hub_persists_event_without_delivery_and_reopens_outbox(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """本地留存与远端开关独立，关闭后原UUID和内容仍可查。"""
    monkeypatch.chdir(tmp_path)
    settings = local_settings(tmp_path)
    settings.observations.enabled = True
    hub = TelemetryHub(settings)
    try:
        await hub.start()
        runtime = hub._observation_runtime
        assert runtime is not None
        assert runtime.status()["subscription_healthy"] is True
        params = {"request_name": "test", "model_identifier": "m", "stream": False,
                  "usage": {"reasoning_tokens": 17}, "message": "DO_NOT_CAPTURE_RESPONSE"}
        keys = set(params)
        await event_api.publish_event(EventType.AFTER_LLM_REQUEST, params)
        assert set(params) == keys and params["message"] == "DO_NOT_CAPTURE_RESPONSE"
        page = await hub.read_observations()
        assert len(page["data"]) == 1 and page["meta"]["billing"] is False
        record = page["data"][0]["observation"]
        assert record["data"]["usage"]["reasoning_tokens"] == 17
        assert record["data"]["usage"]["prompt_tokens"] is None
        assert "DO_NOT_CAPTURE_RESPONSE" not in str(record)
        await hub.stop()
        await hub.stop()
        hub = TelemetryHub(settings)
        await hub.start()
        reopened = await hub.read_observations()
        assert reopened["data"][0]["observation"] == record
    finally:
        await hub.stop()


async def test_failed_tail_admission_keeps_exact_sample_for_stop_reentry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """日志已知尾部不能在写失败时丢失，也不能二次停止制造另一快照。"""
    hub = TelemetryHub(local_settings(tmp_path))
    final = {"counter_epoch": "tail"}
    subscriber = AsyncMock()
    subscriber.stop.return_value = final
    observation = AsyncMock()
    observation.capture_log_snapshot.side_effect = [
        {"durable": False, "reason": "local_store_error"}, {"durable": True},
    ]
    hub._log_subscriber = subscriber
    hub._observation_runtime = observation
    with pytest.raises(RuntimeError, match="log_tail_not_admitted"):
        await hub.stop()
    assert hub._log_tail_pending is final
    observation.stop.assert_not_called()
    await hub.stop()
    assert hub._log_tail_pending is None
    assert observation.capture_log_snapshot.await_args_list[0].args[0] is final
    assert observation.capture_log_snapshot.await_args_list[1].args[0] is final
    await hub.stop()
    assert observation.capture_log_snapshot.await_count == 2


async def test_hub_response_envelope_obeys_four_mib_budget(tmp_path: Path) -> None:
    """内部items信封恰好未超限时，外层data/meta也必须按字节裁页。"""
    hub = TelemetryHub(local_settings(tmp_path))
    budget = 4 * 1024 * 1024
    items = [{"cursor": f"token-{index}", "value": "x" * 65000} for index in range(64)]
    page = {"items": items, "next_cursor": None, "billing": False}
    raw_size = len(json.dumps(page, separators=(",", ":")).encode())
    items[-1]["value"] += "x" * (budget - raw_size)
    assert len(json.dumps(page, separators=(",", ":")).encode()) == budget
    observation = AsyncMock()
    observation.list_observations.return_value = page
    hub._observation_runtime = observation
    result = await hub.read_observations(limit=100)
    assert len(json.dumps(result, ensure_ascii=False, separators=(",", ":")).encode()) <= budget
    assert len(result["data"]) == 63
    assert result["meta"]["next_cursor"] == "token-62"


async def test_restart_release_closes_resources_even_when_tail_not_admitted(tmp_path: Path) -> None:
    """未接管的内存尾部明确报告缺口，但不阻止宿主取消收敛。"""
    hub = TelemetryHub(local_settings(tmp_path))
    final = {"counter_epoch": "tail"}
    subscriber = AsyncMock()
    subscriber.stop.return_value = final
    observation = AsyncMock()
    observation.status = Mock(return_value={"running": False, "billing": False})
    observation.capture_log_snapshot.return_value = {"durable": False}
    runtime = AsyncMock()
    hub._log_subscriber = subscriber
    hub._observation_runtime = observation
    hub._v2_runtime = runtime
    await hub.release_for_restart()
    observation.stop.assert_awaited_once()
    runtime.release_for_restart.assert_awaited_once()
    assert hub._log_tail_pending is final
    assert hub.observation_status()["log_tail_not_admitted"] is True
    assert hub._log_tail_saved is False
    observation.capture_log_snapshot.assert_not_awaited()
    await hub.release_for_restart()
    assert hub._log_tail_pending is final
    assert hub.observation_status()["log_tail_not_admitted"] is True


async def test_restart_release_attempts_all_resources_and_keeps_close_failure(tmp_path: Path) -> None:
    """关闭失败不能阻止另一通道释放，也不能被标为已退休。"""
    hub = TelemetryHub(local_settings(tmp_path))
    observation = AsyncMock()
    observation.stop.side_effect = RuntimeError("close_failed")
    runtime = AsyncMock()
    hub._observation_runtime = observation
    hub._v2_runtime = runtime
    with pytest.raises(RuntimeError, match="close_failed"):
        await hub.release_for_restart()
    runtime.release_for_restart.assert_awaited_once()
    assert hub._observation_runtime is observation
    observation.stop.side_effect = None
    await hub.release_for_restart()
    assert observation.stop.await_count == 2


async def test_path_conflict_fails_before_observation_runtime_construction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """拒绝冲突路径时不能先执行SQLite PRAGMA或迁移。"""
    settings = local_settings(tmp_path)
    settings.observations.enabled = True
    settings.observations.store_path = settings.delivery.spool_path
    constructed: list[Any] = []
    monkeypatch.setattr(hub_module, "ObservationRuntime", lambda *a, **kw: constructed.append(a))
    hub = TelemetryHub(settings)
    with pytest.raises(ValueError, match="observation_path_conflict"):
        await hub.start()
    assert constructed == [] and not Path(settings.delivery.spool_path).exists()
    await hub.stop()
