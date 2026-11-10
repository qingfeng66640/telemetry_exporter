"""已提交ID水位的真实SQLite回归，避免时间替身掩盖迟到提交漏计。"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from src.kernel.llm.stats.collector import LLMRequestRecord, LLMStatsCollector
from src.kernel.llm.stats.config import LLMStatsConfig
from src.kernel.llm.stats.database import LLMStatsDatabase
from telemetry_exporter import delta_collector as module
from telemetry_exporter.delta_collector import DeltaCollector, SEMANTIC
from telemetry_exporter.projector import TelemetryProjector


@pytest.fixture()
async def source(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[tuple[Any, ...]]:
    """所有取数经过真实数据库；仅隔离全局入口和观测时钟。"""
    database = LLMStatsDatabase(LLMStatsConfig(db_path=str(tmp_path / 'stats.db')))
    await database.initialize()
    stats = LLMStatsCollector(database)
    clock = SimpleNamespace(now=2000.0)
    monkeypatch.setattr(module, '_get_collector', lambda: stats)
    monkeypatch.setattr(module, 'time', SimpleNamespace(time=lambda: clock.now))
    delta = DeltaCollector(TelemetryProjector())
    try:
        yield database, stats, clock, delta
    finally:
        await database.close()


async def record(stats: LLMStatsCollector, tokens: int = 100, timestamp: float = 2001, name: str = 'chat', model: str = 'secret-model') -> int:
    """写入最小真实统计记录，不发外部LLM请求。"""
    return await stats.record(LLMRequestRecord(
        timestamp=timestamp, request_name=name, model_name=model,
        model_identifier=model, api_provider='secret-provider', total_tokens=tokens,
        prompt_tokens=tokens, cache_hit_tokens=tokens // 5,
        cache_miss_tokens=tokens - tokens // 5, cost=.01, latency=2,
    ))


async def test_initial_partial_then_empty_observation(source: tuple[Any, ...]) -> None:
    """初次回扫仅诊断；无新提交仍是可用的零增量。"""
    _db, stats, clock, delta = source
    await record(stats, timestamp=1999)
    first = (await delta.collect())['data']
    assert first['partial'] is True and first['summary']['total_tokens'] == 100
    assert first['semantic'] == SEMANTIC
    assert first['window_end'] - first['window_start'] == 5 * 3600
    assert delta.last_record_id == 1
    clock.now += 1
    second = (await delta.collect())['data']
    assert not second['partial'] and second['summary']['total_requests'] == 0
    assert second['window_start'] == first['window_end']
    assert 'record_id' not in second and 'window_hours' not in second['summary']


async def test_zero_window_bootstraps_retained_history_then_observes_new_ids(source: tuple[Any, ...]) -> None:
    """核心window_hours=0不限窗口，不能因此永久关闭ID增量。"""
    database, stats, clock, delta = source
    database._config.window_hours = 0
    await record(stats, 42, timestamp=clock.now - 10 * 3600)
    first = (await delta.collect())['data']
    assert first['partial'] and first['window_start'] == 0
    assert first['summary']['total_tokens'] == 42
    assert delta.last_record_id == 1
    await record(stats, 77, timestamp=100)
    clock.now += 1
    second = (await delta.collect())['data']
    assert not second['partial'] and second['summary']['total_tokens'] == 77
    assert second['window_start'] == first['window_end']
    clock.now += 1
    assert (await delta.collect())['data']['summary']['total_tokens'] == 0


async def test_identical_and_old_request_timestamps_are_not_lost(source: tuple[Any, ...]) -> None:
    """相同timestamp的不同ID及迟到timestamp按新提交数计入，不按旧时间过滤。"""
    _db, stats, clock, delta = source
    await delta.collect()
    await record(stats, 100, timestamp=100)
    await record(stats, 200, timestamp=100)
    clock.now += 1
    data = (await delta.collect())['data']
    assert data['summary']['total_tokens'] == 300
    assert data['summary']['total_requests'] == 2
    assert data['partial'] is False
    assert data['by_model'][0]['total_cache_miss_tokens'] == 240
    assert data['by_request_name'][0]['request_count'] == 2
    assert data['by_request_name'][0]['average_latency'] == 2
    assert data['by_request_name'][0]['average_tokens_per_request'] == 150
    by_model = data['by_model'][0]
    assert by_model['model_name'] == 'secret-model'
    assert by_model['model_identifier'] == 'secret-model'
    assert 'model_name_hash' not in by_model and 'model_identifier_hash' not in by_model
    assert by_model['api_provider'] == 'secret-provider'
    assert 'api_provider_hash' not in by_model
    by_name = data['by_request_name'][0]
    assert by_name['request_name'] == 'chat'
    assert by_name['model_identifiers'] == ['secret-model']
    assert by_name['model_names'] == ['secret-model']
    assert by_name['base_urls'] == ['secret-provider']
    assert 'api_provider_hash' not in str(data) and 'base_urls_hash' not in str(data)
    clock.now += 1
    assert (await delta.collect())['data']['summary']['total_tokens'] == 0


async def test_real_delayed_commit_is_observed_exactly_once(source: tuple[Any, ...]) -> None:
    """实际写锁延迟提交到采集之后，下一观测拾取777且之后不重算。"""
    database, stats, clock, delta = source
    await delta.collect()
    pending: asyncio.Future[int] | None = None
    try:
        with database._write_lock:
            pending = asyncio.ensure_future(record(stats, 777, timestamp=2001))
            await asyncio.sleep(.03)
            assert not pending.done()
            clock.now = 2002
            assert (await delta.collect())['data']['summary']['total_tokens'] == 0
        await pending
        clock.now = 2003
        data = (await delta.collect())['data']
        assert data['summary']['total_tokens'] == 777
        assert data['partial'] is False
        assert (data['window_start'], data['window_end']) == (2002, 2003)
        clock.now = 2004
        assert (await delta.collect())['data']['summary']['total_tokens'] == 0
    finally:
        if pending is not None:
            await pending


async def test_paging_uses_fixed_upper_bound(source: tuple[Any, ...], monkeypatch: pytest.MonkeyPatch) -> None:
    """分页中途新提交留给下一观测，且三个维度共享同一集合。"""
    database, stats, clock, delta = source
    await delta.collect()
    for _ in range(3):
        await record(stats, 100)
    read = database.execute_read
    inserted = False
    monkeypatch.setattr(module, 'PAGE_SIZE', 2)

    async def concurrent_read(sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        """第一批行读取后实际追加一条新记录。"""
        nonlocal inserted
        rows = await read(sql, params)
        if sql.startswith('SELECT id,') and not inserted:
            inserted = True
            await record(stats, 99, timestamp=100)
        return rows

    monkeypatch.setattr(database, 'execute_read', concurrent_read)
    clock.now += 1
    data = (await delta.collect())['data']
    assert data['summary']['total_tokens'] == data['by_model'][0]['total_tokens'] == 300
    assert data['by_request_name'][0]['total_tokens'] == 300
    clock.now += 1
    assert (await delta.collect())['data']['summary']['total_tokens'] == 99


@pytest.mark.parametrize('delete_all', [False, True])
async def test_retention_gap_is_partial_not_fake_zero(source: tuple[Any, ...], delete_all: bool) -> None:
    """sqlite_sequence保留已提交高水位，未读记录清理不能被当完整零段。"""
    database, stats, clock, delta = source
    await delta.collect()
    first_id = await record(stats)
    await record(stats)
    await database.execute_write('DELETE FROM llm_requests' if delete_all else 'DELETE FROM llm_requests WHERE id=?', () if delete_all else (first_id,))
    clock.now += 1
    data = (await delta.collect())['data']
    assert data['partial'] is True
    assert data['summary']['total_requests'] == (0 if delete_all else 1)
    assert delta.last_record_id == 2
    clock.now += 1
    assert (await delta.collect())['data']['partial'] is False


async def test_failure_after_a_page_preserves_both_watermarks(source: tuple[Any, ...], monkeypatch: pytest.MonkeyPatch) -> None:
    """读过部分页再失败不能提交半成品水位；恢复后完整读取。"""
    database, stats, clock, delta = source
    await delta.collect()
    for _ in range(3):
        await record(stats)
    read = database.execute_read
    monkeypatch.setattr(module, 'PAGE_SIZE', 2)

    async def failing(sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        """注入第二页失败。"""
        if sql.startswith('SELECT id,') and params[0] == 2:
            raise RuntimeError('synthetic second page failure')
        return await read(sql, params)

    monkeypatch.setattr(database, 'execute_read', failing)
    clock.now += 1
    assert not (await delta.collect())['available']
    assert delta.last_record_id == 0 and delta.last_collected_at == 2000
    monkeypatch.setattr(database, 'execute_read', read)
    assert (await delta.collect())['data']['summary']['total_tokens'] == 300


async def test_high_cardinality_is_bounded(source: tuple[Any, ...]) -> None:
    """超过归因上限只丢归因维度，总量仍完整并明确truncated。"""
    _db, stats, clock, delta = source
    await delta.collect()
    for index in range(21):
        await record(stats, name=f'feature-{index}', model=f'model-{index}')
    clock.now += 1
    data = (await delta.collect())['data']
    assert data['summary']['total_requests'] == 21
    assert data['by_model'] == [] and data['by_request_name'] == []
    assert data['by_model_truncated'] and data['by_request_name_truncated']
    assert not data['partial']


async def test_clock_rollback_and_reset(source: tuple[Any, ...]) -> None:
    """墙钟回拨不消费新ID，显式reset后重新建立partial基线。"""
    _db, stats, clock, delta = source
    await delta.collect()
    await record(stats)
    clock.now = 1999
    assert not (await delta.collect())['available']
    assert delta.last_record_id == 0
    clock.now = 2002
    assert (await delta.collect())['data']['summary']['total_tokens'] == 100
    delta.reset()
    assert delta.last_collected_at is None and delta.last_record_id is None
    assert (await delta.collect())['data']['partial']


async def test_replaced_database_gets_new_partial_baseline(source: tuple[Any, ...], tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """数据库对象更换后不能沿用旧ID，哪怕新库高水位更大。"""
    _db, stats, clock, delta = source
    await record(stats, timestamp=1999)
    await delta.collect()
    replacement = LLMStatsDatabase(LLMStatsConfig(db_path=str(tmp_path / 'replacement.db')))
    await replacement.initialize()
    new_stats = LLMStatsCollector(replacement)
    try:
        await record(new_stats, timestamp=1999)
        await record(new_stats, timestamp=1999)
        monkeypatch.setattr(module, '_get_collector', lambda: new_stats)
        clock.now += 1
        data = (await delta.collect())['data']
        assert data['partial'] and data['summary']['total_requests'] == 2
    finally:
        await replacement.close()


async def test_disabled_and_malformed_source_are_unavailable(source: tuple[Any, ...], monkeypatch: pytest.MonkeyPatch) -> None:
    """禁用及非有限源数据不伪装成有效零值。"""
    database, stats, clock, delta = source
    await delta.collect()
    await record(stats)
    await database.execute_write("UPDATE llm_requests SET latency='Infinity'")
    clock.now += 1
    assert not (await delta.collect())['available']
    assert delta.last_record_id == 0
    monkeypatch.setattr(module, '_get_collector', lambda: SimpleNamespace(enabled=False))
    assert not (await delta.collect())['available']
