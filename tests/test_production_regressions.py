"""生产回归：真实 SQLite 边界、缓存字段、慢源超时与取消水位。"""
from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from src.app.plugin_system.api import event_api
from src.kernel.llm.stats.collector import LLMRequestRecord, LLMStatsCollector
from src.kernel.llm.stats.config import LLMStatsConfig
from src.kernel.llm.stats.database import LLMStatsDatabase
from telemetry_exporter import delta_collector as delta_module
from telemetry_exporter.collector import TelemetryCollector
from telemetry_exporter.config import TelemetryExporterConfig
from telemetry_exporter.delta_collector import DeltaCollector
from telemetry_exporter.hub import TelemetryHub
from telemetry_exporter.log_counter import LogCounterSubscriber
from telemetry_exporter.masker import IdentifierMasker


def make_collector(**kwargs: Any) -> TelemetryCollector:
    """共享生产默认脱敏设置，避免为测超时绕开真实采集器。"""
    return TelemetryCollector(
        masker=IdentifierMasker(hash_enabled=True, salt='regression', expose_model=False),
        source_timeout=.1, **kwargs,
    )


async def test_real_sqlite_adjacent_boundaries_and_model_cache_miss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """精确落在前段end的请求只能计一次，三个查询维度必须一致。"""
    database = LLMStatsDatabase(LLMStatsConfig(db_path=str(tmp_path / 'stats.db')))
    await database.initialize()
    stats = LLMStatsCollector(database)
    monkeypatch.setattr(delta_module, '_get_collector', lambda: stats)
    clock = SimpleNamespace(now=1000.0)
    monkeypatch.setattr(delta_module, 'time', SimpleNamespace(time=lambda: clock.now))
    delta = DeltaCollector()
    try:
        assert (await delta.collect())['data']['partial']
        await stats.record(LLMRequestRecord(
            timestamp=1001.0, request_name='chat', model_name='synthetic',
            model_identifier='synthetic', api_provider='synthetic', total_tokens=100,
            prompt_tokens=100, cache_hit_tokens=20, cache_miss_tokens=80,
        ))
        clock.now = 1001.0
        first = (await delta.collect())['data']
        clock.now = 1002.0
        second = (await delta.collect())['data']
        assert first['partial'] is False and second['partial'] is False
        assert first['summary']['total_requests'] == 1
        assert first['by_model'][0]['total_requests'] == 1
        assert first['by_request_name'][0]['request_count'] == 1
        assert first['by_model'][0]['total_cache_hit_tokens'] == 20
        assert first['by_model'][0]['total_cache_miss_tokens'] == 80
        assert second['summary']['total_requests'] == 0
        assert second['by_model'] == [] and second['by_request_name'] == []
        assert second['window_start'] == first['window_end']
        clock.now = 999.0
        unavailable = await delta.collect()
        assert unavailable['available'] is False
        assert delta.last_collected_at == 1002.0
    finally:
        await database.close()


@pytest.mark.parametrize('stage', ['upper', 'page'])
async def test_delta_timeout_does_not_advance_cursor(
    stage: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """取消发生在上界查询或数据页时，都不得提交时间和ID水位。"""
    blocker = asyncio.Event()

    async def read(sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        """在指定查询阶段保持等待，要求源超时取消它。"""
        if stage == 'upper' or sql.startswith('SELECT id,'):
            await blocker.wait()
        return [{'record_id': 1}]

    stats = SimpleNamespace(enabled=True, window_hours=5, _db=SimpleNamespace(execute_read=read))
    monkeypatch.setattr(delta_module, '_get_collector', lambda: stats)
    delta = DeltaCollector()
    collector = make_collector(delta_collector=delta)
    result = await asyncio.wait_for(collector.collect_llm_delta(), timeout=.5)
    assert result['available'] is False
    assert 'timeout' in result['reason']
    assert delta.last_collected_at is None and delta.last_record_id is None


async def test_slow_real_log_handler_respects_source_timeout() -> None:
    """真实事件总线中其他慢处理器不能令日志源等待超过配置上限。"""
    subscriber = LogCounterSubscriber()
    assert await subscriber.start()
    blocker = asyncio.Event()

    async def slow(event: str, params: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        """延迟自检事件，保留参数键集合。"""
        await blocker.wait()
        return 'PASS', params

    token = await event_api.create_temporary_handler(['log_output'], slow, priority=10000)
    try:
        result = await asyncio.wait_for(make_collector(log_subscriber=subscriber).collect_logs(), .5)
        assert result['available'] is False
        assert 'timeout' in result['reason']
    finally:
        await event_api.unregister_temporary_handler(token)
        await subscriber.stop()


async def test_hub_still_stores_and_exports_when_both_new_sources_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """完整 Hub 不被新数据源卡死；其余段与外发路径仍继续执行。"""
    config = TelemetryExporterConfig()
    config.collector.interval_seconds = 0
    config.collector.source_timeout_seconds = .1
    config.exporter.enabled = True
    config.exporter.endpoint = 'https://not-contacted.invalid/ingest'
    hub = TelemetryHub(config)
    blocker = asyncio.Event()

    async def slow() -> dict[str, Any]:
        """故意不完成，由collector的源超时取消。"""
        await blocker.wait()
        return {}

    monkeypatch.setattr(hub._delta_collector, 'collect', slow)
    monkeypatch.setattr(hub._log_subscriber, 'ensure_active', slow)
    for name in ('collect_llm', 'collect_runtime', 'collect_plugins', 'collect_streams',
                 'collect_events', 'collect_llm_recent'):
        monkeypatch.setattr(hub.collector, name, AsyncMock(return_value={}))
    sender = AsyncMock(return_value=True)
    monkeypatch.setattr(hub.exporter, 'send', sender)
    try:
        result = await asyncio.wait_for(hub.collect_once(), timeout=.5)
        assert not result['llm_delta']['available'] and not result['logs']['available']
        assert hub.registry.stats()['collect_count'] == 1
        sender.assert_awaited_once_with(result)
    finally:
        await hub.stop()
