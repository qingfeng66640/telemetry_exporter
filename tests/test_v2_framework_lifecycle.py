"""新进程中的真实PluginManager v2加载、按需采集、重载及资源释放回归。"""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

import pytest


def test_real_plugin_manager_v2_reload_keeps_spool_identity_and_closes_owner(tmp_path: Path) -> None:
    """隔离全局模块注册与工作目录，不用假PluginManager绕过框架注入。"""
    root = next(parent for parent in Path(__file__).resolve().parents if (parent / 'pyproject.toml').is_file())
    script = r'''
import asyncio, importlib, json, os, sys
from pathlib import Path
from unittest.mock import patch
root, work = Path(sys.argv[1]), Path(sys.argv[2])
sys.path[:0] = [str(root), str(root / 'plugins')]
os.chdir(work)
config = work / 'config/plugins/telemetry_exporter/config.toml'
config.parent.mkdir(parents=True)
config.write_text(''' + '"""' + r'''
[collector]
interval_seconds = 0.0
source_timeout_seconds = 1.0
collect_log_counts = false
[http_server]
enabled = false
[delivery]
server_url = "http://127.0.0.1"
spool_path = "data/test-outbox.sqlite3"
upload_timeout_seconds = 0.1
enabled = true
auth_token = "synthetic-only"
''' + '"""' + r''', encoding='utf-8')
import httpx
from src.kernel.llm.stats import init_llm_stats, close_llm_stats_db, LLMRequestRecord
from src.core.managers.plugin_manager import get_plugin_manager
from src.app.plugin_system.api import service_api
original_client = httpx.AsyncClient
requests = []

def respond(request):
    requests.append(request)
    return httpx.Response(503)

def client(**kwargs):
    return original_client(transport=httpx.MockTransport(respond), **kwargs)

async def main():
    stats = await init_llm_stats(db_path=str(work / 'source.sqlite'))
    await stats.record(LLMRequestRecord(model_name='pre-enable-history', total_tokens=99, prompt_tokens=99))
    manager = get_plugin_manager()
    path = str(root / 'plugins/telemetry_exporter')
    try:
        with patch.object(httpx, 'AsyncClient', client):
            assert await manager.load_plugin(path)
            hub_mod = importlib.import_module('telemetry_exporter.hub')
            first = hub_mod.get_hub()
            assert first._v2_runtime is not None
            assert first._v2_runtime.status()['running']
            assert first._v2_runtime._identity['source_cursor'] == 1
            assert not hasattr(first._config, 'exporter')
            assert not hasattr(first._config.delivery, 'mode')
            assert first._config.delivery.auth_token == 'synthetic-only'
            assert first._delta_collector is not None
            await stats.record(LLMRequestRecord(model_name='source-model', total_tokens=7, prompt_tokens=7))
            service = service_api.get_service('telemetry_exporter:service:telemetry')
            await service.collect()
            assert first._v2_runtime._identity['source_cursor'] == 2
            identity = dict(first._v2_runtime._identity)
            old_runtime = first._v2_runtime
            old_serial = old_runtime._serial
            config.write_text(config.read_text(encoding='utf-8').replace('synthetic-only', 'rotated-synthetic'), encoding='utf-8')
            assert await manager.reload_plugin('telemetry_exporter')
            fresh_mod = importlib.import_module('telemetry_exporter.hub')
            second = fresh_mod.get_hub()
            assert second is not first and second._v2_runtime is not old_runtime
            assert old_runtime._spool is None and old_runtime._serial is None and old_serial._closed
            assert second._v2_runtime._identity['stream_id'] == identity['stream_id']
            assert second._v2_runtime._identity['source_epoch'] == identity['source_epoch']
            assert second._v2_runtime._identity['source_cursor'] == 2
            assert second._config.delivery.auth_token == 'rotated-synthetic'
            assert not second.scheduler.running
            assert not first._inflight_tasks and not old_runtime.status()['running']
            new_serial = second._v2_runtime._serial
            assert await manager.unload_plugin('telemetry_exporter')
            assert not fresh_mod.is_configured()
            assert new_serial._closed
            from telemetry_exporter.v2_spool import DurableSpool
            with DurableSpool(work / 'data/test-outbox.sqlite3') as reopened:
                assert reopened.identity()['source_cursor'] == 2
                rows = reopened._db.execute('SELECT source_record_id FROM records ORDER BY source_record_id').fetchall()
                assert [row[0] for row in rows] == [2], 'pre-enable history must not become v2 facts'
            assert requests and all(request.url.path != '/ingest' for request in requests)
            print('V2_FRAMEWORK_LIFECYCLE_PASS')
    finally:
        if manager.get_plugin('telemetry_exporter') is not None:
            await manager.unload_plugin('telemetry_exporter')
        await close_llm_stats_db()

if sys.platform == 'win32':
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
asyncio.run(main())
'''
    environment = {**os.environ, 'PYTHONDONTWRITEBYTECODE': '1', 'PYTHONUTF8': '1'}
    result = subprocess.run([sys.executable, '-X', 'utf8', '-B', '-c', script, str(root), str(tmp_path)],
                            cwd=tmp_path, env=environment, capture_output=True, text=True,
                            encoding='utf-8', timeout=30)
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-5000:]
    assert 'V2_FRAMEWORK_LIFECYCLE_PASS' in result.stdout


@pytest.mark.parametrize("cancel_for_restart", [False, True])
def test_real_purge_retains_failed_ack_and_blocks_replacement_path(
    tmp_path: Path, cancel_for_restart: bool,
) -> None:
    """真实 purge 后只通过宿主可发现 owner 恢复，不保留测试侧 Hub 入口。"""
    root = next(parent for parent in Path(__file__).resolve().parents if (parent / 'pyproject.toml').is_file())
    script = r'''
import asyncio, gc, importlib, os, sqlite3, sys, weakref
from pathlib import Path
from unittest.mock import patch
root, work = Path(sys.argv[1]), Path(sys.argv[2])
cancel_for_restart = sys.argv[3] == 'true'
sys.path[:0] = [str(root), str(root / 'plugins'), str(root / 'plugins/telemetry_exporter/tests')]
os.chdir(work)
config = work / 'config/plugins/telemetry_exporter/config.toml'
config.parent.mkdir(parents=True)
config_text = """[collector]
interval_seconds=0.0
collect_log_counts=false
[http_server]
enabled=false
[delivery]
enabled=true
auth_token="synthetic"
server_url="http://127.0.0.1"
spool_path="data/original.sqlite3"
"""
config.write_text(config_text, encoding='utf-8')
import httpx
from src.kernel.llm.stats import init_llm_stats, close_llm_stats_db
from src.kernel.concurrency import get_task_manager
from src.core.managers.plugin_manager import get_plugin_manager
from test_v2_three_lanes import reply
original_client = httpx.AsyncClient
writes = []
def client(**kwargs):
    def respond(request):
        writes.append(bytes(request.content))
        return reply(request)
    return original_client(transport=httpx.MockTransport(respond), **kwargs)

async def main():
    await init_llm_stats(db_path=str(work / 'source.sqlite'))
    manager = get_plugin_manager()
    path = str(root / 'plugins/telemetry_exporter')
    writable = {'value': False}
    try:
        with patch.object(httpx, 'AsyncClient', client):
            assert await manager.load_plugin(path)
            old_mod = importlib.import_module('telemetry_exporter.hub')
            hub = old_mod.get_hub()
            runtime = hub._v2_runtime
            tasks = list(runtime._tasks.values())
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            runtime._tasks.clear()
            await runtime.heartbeat.stop()
            identity = dict(runtime._identity)
            runtime._clock = lambda: identity['anchor'] + 300
            await runtime.seal_once()
            acknowledge = runtime._spool.acknowledge
            def locked(receipt):
                if not writable['value']:
                    raise sqlite3.OperationalError('synthetic persistent ACK failure')
                return acknowledge(receipt)
            runtime._spool.acknowledge = locked
            await runtime.first_send_once()
            assert runtime._lanes['first_send'].settlement.receipt is not None
            batch_id = runtime._lanes['first_send'].settlement.batch['batch_id']
            frozen = runtime._spool.get_batch(batch_id)
            reference = weakref.ref(runtime)
            assert await manager.unload_plugin('telemetry_exporter')
            assert 'telemetry_exporter.hub' not in sys.modules
            assert 'telemetry_exporter.lifecycle' not in sys.modules
            del hub, runtime, old_mod
            gc.collect()
            owners = [info for info in get_task_manager().get_active_tasks()
                      if info.name == 'telemetry_exporter_pending_cleanup']
            assert owners and reference() is not None
            config.write_text(config_text.replace('original.sqlite3', 'replacement.sqlite3'), encoding='utf-8')
            # The core currently swallows hook exceptions: bool is not readiness.
            assert await manager.load_plugin(path)
            fresh = importlib.import_module('telemetry_exporter.hub')
            assert not fresh.is_configured()
            assert not (work / 'data/replacement.sqlite3').exists()
            lifecycle = importlib.import_module('telemetry_exporter.lifecycle')
            assert lifecycle.pending_owners()
            owner = lifecycle.pending_owners()[0]
            assert owner.hub._v2_runtime is reference()
            from telemetry_exporter.v2_spool import DurableSpool, SpoolOwnershipError
            try:
                DurableSpool(work / 'data/original.sqlite3')
            except SpoolOwnershipError:
                pass
            else:
                raise AssertionError('old owner lock was released before ACK settlement')
            network_count = len(writes)
            if cancel_for_restart:
                owners[0].task.cancel()
                await asyncio.gather(owners[0].task, return_exceptions=True)
                releases = [info.task for info in get_task_manager().get_all_tasks()
                            if info.name == 'telemetry_exporter_pending_cleanup_release' and info.task is not None]
                await asyncio.gather(*releases)
                assert reference().status()['restart_recovery_required'] is True
            else:
                writable['value'] = True
                await lifecycle.recover_pending()
            assert not lifecycle.pending_owners()
            assert reference()._spool is None and reference()._serial is None
            assert len(writes) == network_count, 'local retirement must not retransmit ACKs'
            with DurableSpool(work / 'data/original.sqlite3') as reopened:
                stored = reopened.get_batch(batch_id)
                assert stored['status'] == ('pending' if cancel_for_restart else 'acked')
                if cancel_for_restart:
                    assert stored['content_bytes'] == frozen['content_bytes']
                    assert stored['payload_sha256'] == frozen['payload_sha256']
                assert reopened.identity()['stream_id'] == identity['stream_id']
                assert reopened.identity()['source_epoch'] == identity['source_epoch']
            assert await manager.unload_plugin('telemetry_exporter')
            config.write_text(config_text, encoding='utf-8')
            assert await manager.load_plugin(path)
            fresh = importlib.import_module('telemetry_exporter.hub')
            current = fresh.get_hub()._v2_runtime
            assert current._identity['stream_id'] == identity['stream_id']
            if cancel_for_restart:
                await current.retry_once()
                recovered = await current._run_spool(lambda: current._spool.get_batch(batch_id))
                assert recovered['status'] == 'acked'
            assert await manager.unload_plugin('telemetry_exporter')
            print('V2_PURGE_FAILED_ACK_RECOVERED')
    finally:
        writable['value'] = True
        if manager.get_plugin('telemetry_exporter') is not None:
            await manager.unload_plugin('telemetry_exporter')
        lifecycle = importlib.import_module('telemetry_exporter.lifecycle')
        await lifecycle.recover_pending()
        await close_llm_stats_db()

if sys.platform == 'win32':
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
asyncio.run(main())
'''
    environment = {**os.environ, 'PYTHONDONTWRITEBYTECODE': '1', 'PYTHONUTF8': '1'}
    result = subprocess.run([sys.executable, '-B', '-X', 'utf8', '-c', script, str(root), str(tmp_path),
                             str(cancel_for_restart).lower()],
                            cwd=tmp_path, env=environment, capture_output=True, text=True,
                            encoding='utf-8', timeout=40)
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-6000:]
    assert 'V2_PURGE_FAILED_ACK_RECOVERED' in result.stdout
