"""新进程中的真实PluginManager v2加载、按需采集、重载及资源释放回归。"""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys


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
mode = "reliable_v2"
server_url = "http://127.0.0.1"
spool_path = "data/test-outbox.sqlite3"
upload_timeout_seconds = 0.1
[exporter]
enabled = true
auth_token = "synthetic-only"
''' + '"""' + r''', encoding='utf-8')
import httpx
from src.kernel.llm.stats import init_llm_stats, close_llm_stats_db, LLMRequestRecord
from src.core.managers.plugin_manager import get_plugin_manager
from src.app.plugin_system.api import service_api
original_client = httpx.AsyncClient

def client(**kwargs):
    return original_client(transport=httpx.MockTransport(lambda request: httpx.Response(503)), **kwargs)

async def main():
    stats = await init_llm_stats(db_path=str(work / 'source.sqlite'))
    manager = get_plugin_manager()
    path = str(root / 'plugins/telemetry_exporter')
    try:
        with patch.object(httpx, 'AsyncClient', client):
            assert await manager.load_plugin(path)
            hub_mod = importlib.import_module('telemetry_exporter.hub')
            first = hub_mod.get_hub()
            assert first.v2_mode and first._v2_runtime is not None
            assert first._v2_runtime.status()['running']
            await stats.record(LLMRequestRecord(model_name='source-model', total_tokens=7, prompt_tokens=7))
            service = service_api.get_service('telemetry_exporter:service:telemetry')
            await service.collect()
            assert first._v2_runtime._identity['source_cursor'] == 1
            identity = dict(first._v2_runtime._identity)
            old_runtime = first._v2_runtime
            old_serial = old_runtime._serial
            assert await manager.reload_plugin('telemetry_exporter')
            fresh_mod = importlib.import_module('telemetry_exporter.hub')
            second = fresh_mod.get_hub()
            assert second is not first and second._v2_runtime is not old_runtime
            assert old_runtime._spool is None and old_runtime._serial is None and old_serial._closed
            assert second._v2_runtime._identity['stream_id'] == identity['stream_id']
            assert second._v2_runtime._identity['source_epoch'] == identity['source_epoch']
            assert second._v2_runtime._identity['source_cursor'] == 1
            new_serial = second._v2_runtime._serial
            assert await manager.unload_plugin('telemetry_exporter')
            assert not fresh_mod.is_configured()
            assert new_serial._closed
            from telemetry_exporter.v2_spool import DurableSpool
            with DurableSpool(work / 'data/test-outbox.sqlite3') as reopened:
                assert reopened.identity()['source_cursor'] == 1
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
