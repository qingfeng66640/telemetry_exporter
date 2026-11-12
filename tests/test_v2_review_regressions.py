"""对抗审查回归：结算恢复、源重置跨重启、覆盖信息增长和成本边界。"""
from __future__ import annotations

import asyncio
from copy import deepcopy
import threading
import json
from unittest.mock import AsyncMock
from decimal import Decimal
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from test_v2_runtime import FakeSource, runtime_for, empty_batch, ack, transport_for
from telemetry_exporter.v2_transport import DeliveryError
from test_v2_spool import BASE_MS, Clock, record
from test_v2_codec_source import EPOCH, source_record
from telemetry_exporter import v2_codec as codec
from telemetry_exporter import v2_spool as spool_module
from telemetry_exporter.v2_source import record_from_source
from telemetry_exporter.v2_spool import DurableSpool


async def test_local_retry_settlement_failure_recovers_without_restart(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """本地短暂locked不能留下无人负责的inflight永久挡住上传。"""
    calls = []

    def unavailable(request: httpx.Request) -> httpx.Response:
        """首次服务器临时不可用，不接触网络。"""
        calls.append(bytes(request.content))
        return httpx.Response(503)

    clock = SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, unavailable)
    try:
        clock.now = 1500
        await runtime.seal_once()
        original = runtime._spool.record_attempt
        failures = 1

        def locked_once(*args: Any, **kwargs: Any) -> None:
            """模拟事务边界SQLite一次短暂锁错误，之后正常。"""
            nonlocal failures
            if failures:
                failures -= 1
                raise sqlite3.OperationalError('database is locked')
            original(*args, **kwargs)

        monkeypatch.setattr(runtime._spool, 'record_attempt', locked_once)
        try:
            await runtime.upload_once()
        except sqlite3.OperationalError:
            pass
        clock.now += 120
        await runtime.upload_once()
        clock.now += 120
        await runtime.upload_once()
        assert len(calls) >= 2
        assert runtime.status()['delivery']['inflight_batches'] == 0
        assert len(set(calls)) == 1, '恢复只能重传同一冻结字节'
    finally:
        await runtime.stop()


async def test_detected_source_reset_remains_held_after_restart(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """已检测到的源重建不能因下一boot源ID追平而忘记并继续旧epoch。"""
    clock = SimpleNamespace(now=1200.125)
    source = FakeSource(3)
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    epoch = runtime._identity['source_epoch']
    source.reset = True
    await runtime.collect_once()
    assert runtime.status()['source_state'] == 'reset_required'
    await runtime.stop()
    source = FakeSource(4)
    source.ids = [1, 2, 3, 4]
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    try:
        await runtime.collect_once()
        assert runtime.status()['source_state'] == 'reset_required'
        assert runtime._identity['source_cursor'] == 3
        assert runtime._identity['source_epoch'] == epoch
        assert source.cursors == []
    finally:
        await runtime.stop()


def test_added_coverage_cannot_poison_all_future_sealing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """观测后新增覆盖原因超边界时封存成HELD，不让已提交窗口无处可去。"""
    clock = Clock()
    with DurableSpool(tmp_path / 'outbox.sqlite', now=clock) as spool:
        spool.bootstrap(0, clock.ms)
        spool.observe([record(spool, 1)], 1, observed_at_ms=clock.ms)
        # 取当前已有partial基线完整大小，只缩小同一个边界，不造64MiB日志。
        state = spool.identity()
        window_record = record(spool, 1, observed_at_ms=clock.ms)
        initial = codec.make_content(state['stream_id'], state['source_epoch'], 0, state['anchor'],
            [window_record], {'status': 'partial', 'reasons': ['partial_start']}, {})
        limit = len(codec.canonical_bytes(initial))
        monkeypatch.setattr(codec, 'MAX_BATCH_BYTES', limit)
        monkeypatch.setattr(spool_module, 'MAX_BATCH_BYTES', limit)
        spool.mark_unavailable(clock.ms + 1, 'source_unavailable')
        clock.ms = BASE_MS + 300000
        sealed = spool.seal_due(clock.ms)
        assert len(sealed) == 1 and sealed[0]['status'] == 'held'
        assert sealed[0]['error_code'] == 'batch_too_large'
        assert spool.identity()['source_cursor'] == 1
        assert spool.identity()['next_seq'] == 1
        frozen = spool.get_batch(sealed[0]['batch_id'])
        assert frozen['content_bytes'] and frozen['content_size'] > limit
        clock.ms += 300000
        assert len(spool.seal_due(clock.ms)) == 1


@pytest.mark.parametrize('costs', [[1e-33], [1e32, 1e-32], [0.1, 0.2]])
def test_finite_costs_survive_source_and_precise_aggregate(costs: list[float]) -> None:
    """客户端不能拒绝合同允许的有限成本，也不能在求和中静默舍入。"""
    rows = [record_from_source(source_record(index, cost=value), EPOCH, 1800000000000 + index)
            for index, value in enumerate(costs, 1)]
    expected = sum((Decimal(str(value)) for value in costs), Decimal(0))
    # 此范围最多66位，明确提高预期精度避免测试本身先舍入。
    from decimal import localcontext
    with localcontext() as context:
        context.prec = 100
        expected = sum((Decimal(str(value)) for value in costs), Decimal(0))
    for aggregate in codec.aggregate_records(rows):
        assert Decimal(aggregate['cost']) == expected
        assert 'e' not in aggregate['cost'].lower()


async def test_health_cache_does_not_stay_true_after_source_reset(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """新的heartbeat不能永久携带reset前的旧健康true。"""
    source, clock = FakeSource(), SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    monkeypatch.setattr(runtime, '_monotonic', lambda: clock.now)
    health = {'value': True}

    async def snapshot() -> dict[str, Any]:
        """模拟框架当前健康，source reset不能代替这个观察。"""
        return {'runtime': {
            'watchdog': {'available': True, 'stats': {'thread_alive': health['value']}},
            'stream_loop_manager': {'available': True, 'stats': {'is_running': health['value']}},
        }}

    runtime._snapshot_collector = snapshot
    try:
        source.reset = True
        await runtime.collect_once()
        assert runtime.status()['source_state'] == 'reset_required'
        health['value'] = False
        clock.now += 3600
        await runtime.collect_once()
        current = runtime.heartbeat_cache()['health']
        assert current['watchdog_alive'] is not True
        assert current['loop_running'] is not True
    finally:
        await runtime.stop()


async def test_public_on_demand_collect_captures_v2_records_when_timer_disabled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """interval0仍需保留公开按需采集明细契约，且不得递归或v1双发。"""
    from telemetry_exporter.config import TelemetryExporterConfig
    from telemetry_exporter.hub import TelemetryHub
    from telemetry_exporter import v2_runtime as runtime_module
    from telemetry_exporter.v2_heartbeat import HeartbeatWorker
    source = FakeSource(3)
    config = TelemetryExporterConfig()
    config.collector.interval_seconds = 0
    config.collector.collect_log_counts = False

    config.delivery.server_url = 'http://127.0.0.1'
    config.delivery.spool_path = str(tmp_path / 'manual.sqlite')
    config.delivery.enabled = True
    config.delivery.auth_token = 'synthetic'

    async def idle(*args: Any) -> None:
        """关闭自动网络节拍，只测试真实Hub公开入口。"""
        await asyncio.Event().wait()

    class InjectedSource:
        """Preserve the constructor type when injecting a non-checkpoint fake."""

        def __new__(cls) -> FakeSource:
            """Return the deterministic existing source without changing its protocol."""
            return source

    monkeypatch.setattr(runtime_module, 'V2SourceReader', InjectedSource)
    monkeypatch.setattr(runtime_module.V2Runtime, '_loop', idle)
    monkeypatch.setattr(HeartbeatWorker, '_run', idle)
    hub = TelemetryHub(config)
    monkeypatch.setattr(hub.collector, 'collect', AsyncMock(return_value={'collected_at': 1, 'runtime': {}}))


    try:
        await hub.start()
        source.ids = [4]
        await asyncio.wait_for(hub.collect_once(), 2)
        assert source.cursors == [3]
        assert hub._v2_runtime._identity['source_cursor'] == 4

    finally:
        await hub.stop()


async def test_manager_cancel_of_internal_cleanup_still_shuts_executor(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """直接取消托管cleanup也必须完成executor关闭并让stop可重入。"""
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), SimpleNamespace(now=1200.125))
    serial = runtime._serial
    entered, release = threading.Event(), threading.Event()
    close = runtime._spool.close

    def delayed_close() -> None:
        """实际close在屏障释放后结算。"""
        entered.set()
        if not release.wait(3):
            raise RuntimeError('synthetic close barrier timeout')
        close()

    monkeypatch.setattr(runtime._spool, 'close', delayed_close)
    stop = asyncio.ensure_future(runtime.stop())
    try:
        for _ in range(100):
            if entered.is_set():
                break
            await asyncio.sleep(.01)
        assert entered.is_set()
        runtime._stop_task.cancel()
        release.set()
        await asyncio.gather(stop, return_exceptions=True)
        assert serial._closed is True
        assert runtime._serial is None and runtime._spool is None
        await runtime.stop()
    finally:
        release.set()
        await asyncio.gather(stop, return_exceptions=True)
        # 旧缺陷下仍需测试自己回收executor，避免遗留影响其他测试。
        if not serial._closed:
            await serial.close()


@pytest.mark.parametrize('field,value', [
    ('ordering_state', None), ('ordering_state', 'stored'),
    ('applied_through_seq', True), ('applied_through_seq', 0.0),
    ('missing_expected_seq', False), ('missing_expected_seq', -1),
])
async def test_receipt_ordering_metadata_is_strictly_typed(field: str, value: Any) -> None:
    """回执状态与应用水位不能被bool/float或缺失字段伪造。"""
    batch = empty_batch()
    response = ack(batch)
    if value is None:
        response.pop(field)
    else:
        response[field] = value
    transport = await transport_for(lambda request: httpx.Response(201, json=response))
    try:
        with pytest.raises(DeliveryError):
            await transport.upload(batch)
    finally:
        await transport.close()


async def test_mid_part_failure_reuses_identical_manifest_and_all_parts() -> None:
    """part中段503不能改变manifest，重试包含已确认部分并保持字节一致。"""
    batch = empty_batch()
    seen: list[tuple[str, bytes]] = []
    fail = True

    def handler(request: httpx.Request) -> httpx.Response:
        """在第二片制造一次服务端503，其他操作仅回协议阶段确认。"""
        nonlocal fail
        seen.append((request.url.path, bytes(request.content)))
        if request.url.path.endswith('/parts/1') and fail:
            fail = False
            return httpx.Response(503, json={'protocol': codec.PROTOCOL, 'error': {'code': 'storage_busy', 'message': 'temporary'}})
        if request.url.path.endswith('/commit'):
            return httpx.Response(201, json=ack(batch))
        return httpx.Response(200, json={'protocol': codec.PROTOCOL, 'status': 'incomplete'})

    transport = await transport_for(handler, limits={'single_bytes': 1, 'part_bytes': 128})
    try:
        with pytest.raises(DeliveryError):
            await transport.upload(batch)
        first = list(seen)
        assert not any(path.endswith('/commit') for path, _ in first)
        seen.clear()
        assert (await transport.upload(batch))['status'] == 'stored'
        assert seen[:len(first)] == first
        manifest = json.loads(seen[0][1])
        parts = [body for path, body in seen if '/parts/' in path]
        assert b''.join(parts) == batch['content_bytes']
        assert manifest['part_sha256'] == [codec.sha256_bytes(part) for part in parts]
        assert manifest['payload_sha256'] == batch['payload_sha256']
    finally:
        await transport.close()


def test_client_aggregate_rejects_boolean_counter_disguised_as_one() -> None:
    """JSON bool与int的Python相等性不能绕过聚合校验。"""
    from test_v2_codec_source import batch
    content = deepcopy(batch())
    content['payload']['aggregate_rows'][0]['request_count'] = True
    with pytest.raises(codec.ProtocolError):
        codec.validate_content(content)
