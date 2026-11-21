"""Single-protocol config, local-only components and Hub lifecycle contracts."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import httpx
from pydantic import ValidationError
import pytest
import tomllib

from src.app.plugin_system.base import BaseConfig
from telemetry_exporter import command as command_module
from telemetry_exporter import router as router_module
from telemetry_exporter import service as service_module
from telemetry_exporter import v2_runtime as runtime_module
from telemetry_exporter.config import TelemetryExporterConfig
from telemetry_exporter.hub import TelemetryHub


def local_config(tmp_path: Path) -> TelemetryExporterConfig:
    """Keep all runtime state inside the test directory and disable automatic reads."""
    config = TelemetryExporterConfig()
    config.collector.interval_seconds = 0
    config.collector.collect_log_counts = False
    config.delivery.spool_path = str(tmp_path / "not-opened.sqlite3")
    return config


def test_config_has_only_one_opt_in_delivery_section() -> None:
    """No legacy mode, exporter credentials or endpoint can appear in the schema."""
    config = TelemetryExporterConfig()
    assert set(type(config).model_fields) - set(BaseConfig.model_fields) == {
        "collector", "http_server", "delivery", "observations",
    }
    assert not hasattr(config, "exporter")
    assert not hasattr(config.delivery, "mode")
    assert not hasattr(config.delivery, "endpoint")
    assert config.delivery.enabled is False
    assert config.delivery.server_url == ""
    assert config.delivery.auth_token == ""
    assert config.delivery.auth_header_name == "X-Api-Key"
    assert config.collector.collect_llm_delta is True
    assert config.http_server.enabled is True
    assert config.observations.enabled is False
    assert config.observations.max_bytes == 64 * 1024 * 1024
    assert "server_url" not in type(config.observations).model_fields


@pytest.mark.parametrize("obsolete", [
    {"exporter": {"enabled": True, "auth_token": "obsolete-secret"}},
    {"delivery": {"mode": "legacy"}},
    {"delivery": {"mode": "reliable_v2"}},
    {"delivery": {"endpoint": "https://old.invalid/ingest"}},
])
def test_direct_config_validation_rejects_removed_fields(obsolete: dict[str, Any]) -> None:
    """Strict model construction cannot restore the removed send path."""
    with pytest.raises(ValidationError):
        TelemetryExporterConfig.from_dict(obsolete)


@pytest.mark.parametrize("old_mode", ["legacy", "reliable_v2"])
async def test_framework_config_update_does_not_reuse_legacy_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, old_mode: str,
) -> None:
    """Framework auto-update drops obsolete fields but never opts in or copies secrets."""
    path = tmp_path / "config.toml"
    path.write_text(
        '[collector]\ninterval_seconds = 0\ncollect_log_counts = false\n'
        '[http_server]\nprefix = "/local-custom"\n'
        '[exporter]\nenabled = true\nendpoint = "https://old.invalid/ingest"\n'
        'auth_header_name = "Authorization"\nauth_token = "obsolete-secret"\n'
        f'[delivery]\nmode = "{old_mode}"\nserver_url = "https://receiver.invalid"\n',
        encoding="utf-8",
    )
    config = TelemetryExporterConfig.load(path, auto_update=True)
    config.delivery.spool_path = str(tmp_path / "not-opened.sqlite3")
    persisted = tomllib.loads(path.read_text(encoding="utf-8"))
    assert "exporter" not in persisted and "mode" not in persisted["delivery"]
    assert config.delivery.enabled is False
    assert config.delivery.auth_header_name == "X-Api-Key"
    assert config.delivery.auth_token == ""
    assert config.delivery.server_url == "https://receiver.invalid"
    assert config.http_server.prefix == "/local-custom"
    assert "obsolete-secret" not in path.read_text(encoding="utf-8")
    runtime = Mock(side_effect=AssertionError("disabled delivery must not construct a runtime"))
    monkeypatch.setattr(runtime_module, "V2Runtime", runtime)
    hub = TelemetryHub(config)
    monkeypatch.setattr(hub.collector, "collect", AsyncMock(return_value={"runtime": {}}))
    try:
        await hub.start()
        assert await hub.collect_once() == {"runtime": {}}
        runtime.assert_not_called()
        assert not Path(config.delivery.spool_path).exists()
    finally:
        await hub.stop()


@pytest.mark.parametrize(("enabled", "server_url"), [
    (False, "https://receiver.invalid"), (False, ""), (True, "   "),
])
async def test_local_only_does_not_construct_runtime_or_open_spool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, enabled: bool, server_url: str,
) -> None:
    """Remote configuration alone is not consent, and no remote still allows local data."""
    config = local_config(tmp_path)
    config.delivery.enabled = enabled
    config.delivery.server_url = server_url
    config.delivery.auth_token = "synthetic-local-only"
    runtime = Mock(side_effect=AssertionError("local collection must not start delivery"))
    monkeypatch.setattr(runtime_module, "V2Runtime", runtime)
    hub = TelemetryHub(config)
    snapshot = {"llm_delta": {"available": False}, "runtime": {}}
    collect = AsyncMock(return_value=snapshot)
    monkeypatch.setattr(hub.collector, "collect", collect)
    try:
        await hub.start()
        assert await hub.collect_once() == snapshot
        assert hub.registry.latest() == snapshot
        assert hub.registry.history() == [snapshot]
        assert hub.registry.collect_count == 1
        assert hub._delta_collector is not None
        assert hub._v2_runtime is None
        assert not hasattr(hub, "exporter")
        assert hub.delivery_status()["running"] is False
        assert hub.delivery_status()["attribution_status"] == "unknown"
        assert hub.resume_v2_credentials() is False
        runtime.assert_not_called()
        collect.assert_awaited_once()
        assert not Path(config.delivery.spool_path).exists()
    finally:
        await hub.stop()
    with pytest.raises(RuntimeError, match="正在卸载"):
        await hub.collect_once()


async def test_local_scheduler_start_is_idempotent_and_stop_cancels_owned_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Local collection remains automatic without delivery and unload rejects new work."""
    config = local_config(tmp_path)
    config.collector.interval_seconds = .01
    hub = TelemetryHub(config)
    observed = asyncio.Event()

    async def collect() -> dict[str, Any]:
        """Publish a deterministic snapshot without querying global framework state."""
        observed.set()
        return {"runtime": {}}

    monkeypatch.setattr(hub.collector, "collect", collect)
    try:
        await hub.start()
        task = hub.scheduler._task
        await hub.start()
        assert hub.scheduler._task is task and task is not None
        await asyncio.wait_for(observed.wait(), 1)
        assert hub.registry.collect_count >= 1
        assert hub.scheduler.last_tick_at is not None
    finally:
        await hub.stop()
    await hub.stop()
    assert task.done()
    assert not hub.scheduler.running and not hub._inflight_tasks
    with pytest.raises(RuntimeError, match="正在卸载"):
        await hub.collect_once()


async def test_delivery_start_failure_unsubscribes_logs_and_rejects_collection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Failure while constructing a delivery runtime must not leave a live log subscriber."""
    config = local_config(tmp_path)
    config.delivery.enabled = True
    config.delivery.server_url = "https://receiver.invalid"
    hub = TelemetryHub(config)
    subscriber = SimpleNamespace(start=AsyncMock(), stop=AsyncMock())
    monkeypatch.setattr(hub, "_log_subscriber", subscriber)
    monkeypatch.setattr(runtime_module, "V2Runtime", Mock(side_effect=ValueError("invalid delivery")))
    with pytest.raises(ValueError, match="invalid delivery"):
        await hub.start()
    subscriber.start.assert_awaited_once()
    subscriber.stop.assert_awaited_once()
    assert not hub.scheduler.running
    assert not Path(config.delivery.spool_path).exists()
    with pytest.raises(RuntimeError, match="正在卸载"):
        await hub.collect_once()
    await hub.stop()


async def test_local_router_service_and_command_keep_snapshot_and_status_contracts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """All six local API endpoints and component entrypoints survive v1 removal."""
    sender = AsyncMock(return_value=True)
    monkeypatch.setattr(command_module.send_api, "send_text", sender)
    config = local_config(tmp_path)
    config.http_server.prefix = "/local-custom"
    hub = TelemetryHub(config)
    for module in (command_module, router_module, service_module):
        monkeypatch.setattr(module, "get_hub", lambda: hub)
        monkeypatch.setattr(module, "is_configured", lambda: True)
    monkeypatch.setattr(router_module, "_auth_dependencies", lambda: [])
    snapshot = {"runtime": {}, "llm": {"summary": {"available": False, "reason": "disabled"}}}
    monkeypatch.setattr(hub.collector, "collect", AsyncMock(return_value=snapshot))
    plugin = SimpleNamespace(config=config)
    router = router_module.TelemetryRouter(plugin)
    service = service_module.TelemetryService(plugin=plugin)
    command = command_module.TelemetryCommand(plugin=plugin, stream_id="local-chat-stream")
    assert router.get_route_path() == "/local-custom"
    assert set(command._root.children) == {"collect", "compliance", "retry-delivery", "recover-held"}
    try:
        await hub.start()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=router.app), base_url="http://test") as client:
            assert (await client.get("/snapshot")).json()["snapshot"] is None
            assert (await client.get("/collect")).json() == {"collected": True, "snapshot": snapshot}
            assert (await client.get("/snapshot")).json()["snapshot"] == snapshot
            assert (await client.get("/history")).json()["history"] == [snapshot]
            assert (await client.get("/compliance")).status_code == 200
            status = (await client.get("/status")).json()
            assert "delivery" in status and "exporter" not in status
            assert status["delivery"]["mode"] == "reliable_v2"
            health = (await client.get("/health")).json()
            assert health["ok"] and health["snapshot_available"]
            assert health["delivery_mode"] == "reliable_v2"
            assert not health["runtime_running"]
        assert await service.get_snapshot() == snapshot
        assert (await service.get_status())["delivery"] == status["delivery"]
        assert await service.collect() == snapshot
        success, text = await command.execute("")
        assert success and json.loads(text.split("\n", 1)[1])["delivery"] == status["delivery"]
        assert (await command.execute("collect"))[0]
        assert (await command.execute("compliance"))[0]
        assert (await command.execute("retry-delivery"))[0] is False
        assert sender.await_count == 4
        assert all(call.kwargs == {"stream_id": "local-chat-stream", "reply_to": None}
                   for call in sender.await_args_list)
    finally:
        await hub.stop()


@pytest.mark.parametrize("resumed", [False, True])
async def test_retry_delivery_command_only_delegates_current_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resumed: bool,
) -> None:
    """The renamed command never resets history or constructs a replacement writer."""
    sender = AsyncMock(return_value=True)
    monkeypatch.setattr(command_module.send_api, "send_text", sender)
    hub = TelemetryHub(local_config(tmp_path))
    hub.registry.store({"marker": "retained"})
    resume = Mock(return_value=resumed)
    runtime = SimpleNamespace(
        resume_credentials=resume,
        status=lambda: {"mode": "reliable_v2", "running": True},
    )
    monkeypatch.setattr(hub, "_v2_runtime", runtime)
    monkeypatch.setattr(command_module, "get_hub", lambda: hub)
    monkeypatch.setattr(command_module, "is_configured", lambda: True)
    command = command_module.TelemetryCommand(plugin=SimpleNamespace(), stream_id="chat-stream")
    result, text = await command.execute("retry-delivery")
    assert result is resumed
    resume.assert_called_once_with()
    assert hub._v2_runtime is runtime
    assert hub.registry.latest() == {"marker": "retained"}
    assert json.loads(text.split("\n", 1)[1])["mode"] == "reliable_v2"
    sender.assert_awaited_once_with(text, stream_id="chat-stream", reply_to=None)
