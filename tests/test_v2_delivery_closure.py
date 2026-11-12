"""Durable delivery closure: commit boundaries, old attempts and cleanup owners."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import sqlite3
import threading
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from telemetry_exporter.v2_runtime import V2Runtime
from telemetry_exporter.v2_spool import DurableSpool, SpoolOwnershipError
from test_v2_three_lanes import runtime_for_lanes, seal_at, seed_retry, spawn, reply


async def await_thread(event: threading.Event) -> None:
    """Exercise await thread with disposable resources."""
    for _ in range(400):
        if event.is_set():
            return
        await asyncio.sleep(0.005)
    assert event.is_set(), 'verification boundary was not reached'

@pytest.mark.parametrize('lane', ['first_send', 'retry'])
@pytest.mark.parametrize('phase', ['claim', 'ack'])
@pytest.mark.parametrize('interruption', ['cache', 'cancel'])
async def test_committed_claim_or_ack_keeps_exact_responsibility(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lane: str, phase: str, interruption: str) -> None:
    """Exercise test committed claim or ack keeps exact responsibility with disposable resources."""
    clock = SimpleNamespace(now=1200.125)
    writes = []
    async def handler(request: httpx.Request) -> httpx.Response:
        """Exercise handler with disposable resources."""
        if not request.url.path.endswith('/streams'):
            writes.append(bytes(request.content))
        return reply(request)
    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    task = None
    entered, release = threading.Event(), threading.Event()
    original = None
    method = 'get_due' if phase == 'claim' else 'acknowledge'
    failures = []
    try:
        if lane == 'retry':
            seed = await seed_retry(runtime, clock)
            batch_id = seed['batch_id']
        else:
            await seal_at(runtime, clock, 1500)
            batch_id = f"{runtime._identity['stream_id']}:0"
        before = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
        if interruption == 'cancel':
            original = getattr(runtime._spool, method)
            def delayed(*args: Any, **kwargs: Any) -> Any:
                """Exercise delayed with disposable resources."""
                result = original(*args, **kwargs)
                entered.set()
                assert release.wait(5)
                return result
            monkeypatch.setattr(runtime._spool, method, delayed)
            task = spawn(getattr(runtime, lane + '_once')())
            await await_thread(entered)
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            monkeypatch.setattr(runtime._spool, method, original)
        else:
            status = runtime._spool.status
            def fail_one_refresh() -> dict[str, Any]:
                """Exercise fail one refresh with disposable resources."""
                batch = runtime._spool.get_batch(batch_id)
                expected = 'inflight' if phase == 'claim' else 'acked'
                if not failures and batch['status'] == expected:
                    failures.append(True)
                    raise sqlite3.OperationalError('synthetic post-commit status read failure')
                return status()
            monkeypatch.setattr(runtime._spool, 'status', fail_one_refresh)
            if phase == 'claim':
                with pytest.raises(sqlite3.OperationalError):
                    await getattr(runtime, lane + '_once')()
            else:
                await getattr(runtime, lane + '_once')()
            assert len(failures) == 1
        pending = runtime._lanes[lane].settlement
        assert pending is not None and pending.batch['batch_id'] == batch_id
        committed = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
        assert committed['status'] == ('inflight' if phase == 'claim' else 'acked')
        if phase == 'claim':
            assert pending.receipt is None and not writes
            assert committed['content_bytes'] == before['content_bytes']
        else:
            assert pending.receipt is not None and len(writes) == 1
            assert committed['content_bytes'] is None
        await getattr(runtime, lane + '_once')()
        assert runtime._lanes[lane].settlement is None
        assert len(writes) == (0 if phase == 'claim' else 1)
        after = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
        assert after['status'] == ('pending' if phase == 'claim' else 'acked')
        assert after['attempts'] == before['attempts'] + 1
        identity = dict(runtime._identity)
        await runtime.stop()
        with DurableSpool(Path(runtime._delivery.spool_path), now=lambda: clock.now) as reopened:
            saved = reopened.get_batch(batch_id)
            assert saved['status'] == after['status'] and saved['attempts'] == after['attempts']
            assert saved['payload_sha256'] == before['payload_sha256']
            assert reopened.identity()['stream_id'] == identity['stream_id']
            assert reopened.identity()['source_epoch'] == identity['source_epoch']
        print('BOUNDARY_OK', json.dumps({'lane':lane, 'phase':phase, 'interruption':interruption, 'http_attempts':len(writes), 'state_after_reopen':after['status']}))
    finally:
        release.set()
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        await runtime.stop()

async def prepared_ack_owner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[V2Runtime, Any]:
    """Exercise prepared ack owner with disposable resources."""
    clock = SimpleNamespace(now=1200.125)
    async def handler(request: httpx.Request) -> httpx.Response:
        """Exercise handler with disposable resources."""
        return reply(request)
    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    await seal_at(runtime, clock, 1500)
    original = runtime._spool.acknowledge
    def unavailable(receipt: dict[str, Any]) -> None:
        """Exercise unavailable with disposable resources."""
        raise sqlite3.OperationalError('synthetic persistent ACK write failure')
    monkeypatch.setattr(runtime._spool, 'acknowledge', unavailable)
    await runtime.first_send_once()
    assert runtime._lanes['first_send'].settlement.receipt is not None
    return runtime, original

async def test_unload_failure_keeps_recoverable_owner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise test unload failure keeps recoverable owner with disposable resources."""
    from telemetry_exporter import hub as hub_module
    from telemetry_exporter.plugin import TelemetryExporterPlugin
    from src.app.plugin_system.api import config_api
    runtime, acknowledge = await prepared_ack_owner(tmp_path, monkeypatch)
    runtime._config.collector.collect_log_counts = False
    runtime._config.collector.collect_llm_delta = False
    hub = hub_module.configure(runtime._config)
    hub._v2_runtime = runtime
    plugin = object.__new__(TelemetryExporterPlugin)
    async def quiet() -> None:
        """Exercise quiet with disposable resources."""
        return None
    monkeypatch.setattr(plugin, '_unmount_routers', quiet)
    monkeypatch.setattr(config_api, 'remove_config', lambda name: None)
    original_stop = runtime.stop
    calls = []
    async def counted_stop() -> None:
        """Exercise counted stop with disposable resources."""
        calls.append(True)
        await original_stop()
    monkeypatch.setattr(runtime, 'stop', counted_stop)
    try:
        await plugin.on_plugin_unloaded()
        configured_after_first = hub_module.is_configured()
        await plugin.on_plugin_unloaded()
        lock_held = False
        try:
            replacement = DurableSpool(Path(runtime._delivery.spool_path))
        except SpoolOwnershipError:
            lock_held = True
        else:
            replacement.close()
        print('UNLOAD_OWNER', json.dumps({'global_owner_retained':configured_after_first, 'runtime_stop_calls_after_two_unloads':len(calls), 'ack_pending':runtime._lanes['first_send'].settlement.receipt is not None, 'spool_lock_held':lock_held, 'executor_retained':runtime._serial is not None, 'plugin_retains_hub':any(value is hub for value in vars(plugin).values())}))
        assert configured_after_first, 'unload discarded the only public Hub recovery entry after failed stop'
    finally:
        monkeypatch.setattr(runtime._spool, 'acknowledge', acknowledge)
        await original_stop()
        from telemetry_exporter.lifecycle import recover_pending
        await recover_pending()
        hub_module.reset()

async def test_heartbeat_close_error_does_not_skip_delivery_settlement(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise test heartbeat close error does not skip delivery settlement with disposable resources."""
    runtime, acknowledge = await prepared_ack_owner(tmp_path, monkeypatch)
    monkeypatch.setattr(runtime._spool, 'acknowledge', acknowledge)
    batch_id = runtime._lanes['first_send'].settlement.batch['batch_id']
    heartbeat_stop = runtime.heartbeat.stop
    async def fail_close() -> None:
        """Exercise fail close with disposable resources."""
        await heartbeat_stop()
        raise OSError('synthetic heartbeat close failure')
    monkeypatch.setattr(runtime.heartbeat, 'stop', fail_close)
    try:
        with pytest.raises(OSError, match='heartbeat close'):
            await runtime.stop()
        assert runtime._lanes['first_send'].settlement is None
        assert runtime._spool is None and runtime._serial is None
        with DurableSpool(Path(runtime._delivery.spool_path)) as reopened:
            saved = reopened.get_batch(batch_id)
        print('CLEANUP_ORDER', json.dumps({'ack_write_available':True, 'batch_status':saved['status'], 'ack_still_pending':runtime._lanes['first_send'].settlement is not None, 'spool_retained':runtime._spool is not None}))
        assert saved['status'] == 'acked', 'unrelated heartbeat cleanup error skipped healthy delivery settlement'
    finally:
        monkeypatch.setattr(runtime.heartbeat, 'stop', heartbeat_stop)
        await runtime.stop()

async def test_spool_close_error_preserves_retryable_resource_handle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise test spool close error preserves retryable resource handle with disposable resources."""
    clock = SimpleNamespace(now=1200.125)
    async def handler(request: httpx.Request) -> httpx.Response:
        """Exercise handler with disposable resources."""
        return reply(request)
    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    serial, spool = runtime._serial, runtime._spool
    original = spool.close
    def fail_close() -> None:
        """Exercise fail close with disposable resources."""
        raise sqlite3.OperationalError('synthetic SQLite close failure')
    monkeypatch.setattr(spool, 'close', fail_close)
    try:
        with pytest.raises(sqlite3.OperationalError, match='SQLite close'):
            await runtime.stop()
        retained = runtime._spool is spool
        monkeypatch.setattr(spool, 'close', original)
        await runtime.stop()
        lock_held = False
        try:
            candidate = DurableSpool(Path(runtime._delivery.spool_path))
        except SpoolOwnershipError:
            lock_held = True
        else:
            candidate.close()
        print('CLOSE_OWNER', json.dumps({'handle_retained_after_error':retained, 'second_stop_returned':True, 'original_spool_closed':spool._closed, 'original_executor_closed':serial._closed, 'original_owner_lock_held':lock_held}))
        assert retained and spool._closed and not lock_held, 'failed close lost the handle and repeated stop falsely finished'
    finally:
        original()
        await runtime.stop()


@pytest.mark.parametrize('case', [401, 403, 409, 422, 429])
async def test_pause_or_hold_does_not_block_ack_settlement_and_reentrant_stop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: int) -> None:
    """Exercise test pause or hold does not block ack settlement and reentrant stop with disposable resources."""
    clock = SimpleNamespace(now=1200.125)
    writes = []
    async def handler(request: httpx.Request) -> httpx.Response:
        """Exercise handler with disposable resources."""
        if request.url.path.endswith('/streams'):
            return reply(request)
        seq = json.loads(request.content)['content']['seq']
        writes.append((seq, bytes(request.content)))
        if seq == 0:
            return httpx.Response(case, json={'error':'writer_fenced'}, headers={'Retry-After':'17'})
        return reply(request)
    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    try:
        seed = await seed_retry(runtime, clock)
        acknowledge = runtime._spool.acknowledge
        def locked(receipt: dict[str, Any]) -> None:
            """Exercise locked with disposable resources."""
            raise sqlite3.OperationalError('synthetic pre-commit ACK failure')
        monkeypatch.setattr(runtime._spool, 'acknowledge', locked)
        await runtime.first_send_once()
        assert runtime._lanes['first_send'].settlement.receipt is not None
        await runtime.retry_once()
        expected_pause = 'credentials_rejected' if case in (401,403) else 'server_fenced' if case == 409 else None
        assert runtime.transport.pause_reason == expected_pause
        before = await runtime._run_spool(lambda: runtime._spool.get_batch(seed['batch_id']))
        assert before['status'] == ('held' if case in (409,422) else 'pending')
        if case == 429:
            assert before['next_retry_at_ms'] == 1817000
        monkeypatch.setattr(runtime._spool, 'acknowledge', acknowledge)
        serial = runtime._serial
        await runtime.stop()
        await runtime.stop()
        assert serial._closed and all(not thread.is_alive() for thread in serial._executor._threads)
        assert not runtime.status()['settlement_pending']
        assert runtime._spool is None and runtime._serial is None
        # Install a MockTransport before reopening even if a regression sends unexpectedly.
        runtime.transport._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        await runtime.start()
        assert runtime.transport.pause_reason == expected_pause
        after = await runtime._run_spool(lambda: runtime._spool.get_batch(seed['batch_id']))
        acked_id = f"{runtime._identity['stream_id']}:1"
        acked = await runtime._run_spool(lambda: runtime._spool.get_batch(acked_id))
        assert acked['status'] == 'acked' and acked['content_bytes'] is None
        assert after['status'] == before['status']
        assert after['next_retry_at_ms'] == before['next_retry_at_ms']
        assert after['content_bytes'] == before['content_bytes']
        assert after['payload_sha256'] == before['payload_sha256']
        await runtime.first_send_once()
        await runtime.retry_once()
        assert len(writes) == 2
        if case == 409:
            assert not runtime.resume_credentials()
        print('CONTROL_OK', json.dumps({'case':case, 'pause':expected_pause, 'ack_saved':True, 'stop_reentered':True, 'error_state':after['status'], 'attempts_preserved':after['attempts'] == before['attempts'], 'http_attempts':len(writes)}))
    finally:
        await runtime.stop()


@pytest.mark.parametrize('interruption', ['none', 'cache', 'cancel'])
@pytest.mark.parametrize('outcome', ['active', 'held', 'throttled'])
async def test_postcommit_cache_failure_preserves_exclusive_claim_and_stop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str, interruption: str) -> None:
    """Exercise test postcommit cache failure preserves exclusive claim and stop with disposable resources."""
    clock = SimpleNamespace(now=1200.125)
    entered, release = asyncio.Event(), asyncio.Event()
    commit_entered, commit_release = threading.Event(), threading.Event()
    writes, read_failures = [], []
    async def handler(request: httpx.Request) -> httpx.Response:
        """Exercise handler with disposable resources."""
        if request.url.path.endswith('/streams'):
            return reply(request)
        writes.append(bytes(request.content))
        if len(writes) == 1:
            return httpx.Response(503)
        entered.set()
        if outcome == 'active':
            await release.wait()
            return reply(request)
        if outcome == 'throttled':
            return httpx.Response(429, headers={'Retry-After': '17'}) if len(writes) == 2 else reply(request)
        return httpx.Response(422)
    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    task = None
    first = None
    try:
        await seal_at(runtime, clock, 1500)
        original = runtime._spool.status
        batch_id = f"{runtime._identity['stream_id']}:0"
        def status() -> dict[str, Any]:
            """Exercise status with disposable resources."""
            batch = runtime._spool.get_batch(batch_id)
            if interruption == 'cache' and not read_failures and batch['status'] == 'pending' and batch['error_code'] == 'http_503':
                read_failures.append(True)
                raise sqlite3.OperationalError('synthetic post-commit status read failure')
            return original()
        monkeypatch.setattr(runtime._spool, 'status', status)
        if interruption == 'cancel':
            original_attempt = runtime._spool.record_attempt
            def delayed_attempt(*args: Any, **kwargs: Any) -> Any:
                """Exercise delayed attempt with disposable resources."""
                result = original_attempt(*args, **kwargs)
                if not commit_entered.is_set():
                    commit_entered.set()
                    assert commit_release.wait(3)
                return result
            monkeypatch.setattr(runtime._spool, 'record_attempt', delayed_attempt)
            first = spawn(runtime.first_send_once())
            for _ in range(200):
                if commit_entered.is_set():
                    break
                await asyncio.sleep(0.005)
            assert commit_entered.is_set()
            first.cancel()
            await asyncio.sleep(0)
            first.cancel()
            commit_release.set()
            with pytest.raises(asyncio.CancelledError):
                await first
        else:
            await runtime.first_send_once()
        assert bool(read_failures) == (interruption == 'cache')
        assert (runtime._lanes['first_send'].settlement is not None) == (interruption != 'none')
        clock.now = 1502
        task = spawn(runtime.retry_once())
        await asyncio.wait_for(entered.wait(), 1)
        if outcome == 'active':
            before = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
            assert before['status'] == 'inflight' and before['attempts'] == 2
            await runtime.first_send_once()
            after = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
            extra = await runtime._run_spool(lambda: runtime._spool.get_due(1502000, lane='retry'))
            print('POSTCOMMIT_ACTIVE', json.dumps({'interruption':interruption, 'before':before['status'], 'after':after['status'], 'duplicate_claim':extra is not None, 'same_batch':extra is not None and extra['batch_id'] == batch_id, 'original_http_still_running':not task.done(), 'network_attempts':len(writes)}))
            assert extra is None, 'stale first-send settlement requeued the active retry batch'
        elif outcome == 'throttled':
            await task
            before = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
            assert before['status'] == 'pending' and before['next_retry_at_ms'] == 1519000
            await runtime.first_send_once()
            after = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
            await runtime.retry_once()
            print('POSTCOMMIT_THROTTLED', json.dumps({'interruption':interruption, 'retry_after_due':before['next_retry_at_ms'], 'due_after_old_settlement':after['next_retry_at_ms'], 'now_ms':1502000, 'network_attempts':len(writes), 'bytes_equal':all(raw == writes[0] for raw in writes)}))
            assert len(writes) == 2, 'stale first-send settlement bypassed newer retry Retry-After'
        else:
            await task
            held = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
            assert held['status'] == 'held' and runtime._lanes['retry'].settlement is None
            errors = []
            for _ in range(2):
                try:
                    await runtime.stop()
                except RuntimeError as exc:
                    errors.append(str(exc))
            print('POSTCOMMIT_HELD', json.dumps({'interruption':interruption, 'read_failures':len(read_failures), 'stop_errors':errors, 'spool_retained':runtime._spool is not None, 'executor_retained':runtime._serial is not None, 'stale_owner':runtime._lanes['first_send'].settlement is not None, 'batch_status':held['status'], 'bytes_equal':writes[0] == writes[1]}))
            assert errors == [], 'storage healthy again but stop cannot settle stale owner'
    finally:
        release.set()
        commit_release.set()
        if first is not None:
            await asyncio.gather(first, return_exceptions=True)
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        await runtime.stop()


@pytest.mark.parametrize("new_state", ["inflight", "pending", "held", "acked"])
def test_attempt_cas_retires_stale_and_same_generation_without_mutation(
    tmp_path: Path, new_state: str,
) -> None:
    """Storage itself rejects stale responsibility even without an in-memory flag."""
    from test_v2_runtime import ack

    with DurableSpool(tmp_path / "cas.sqlite3", now=lambda: 1500) as spool:
        spool.bootstrap(0, 1200000)
        spool.seal_due(1500000)
        first = spool.get_due(1500000, lane="first_send")
        spool.record_attempt(first["batch_id"], expected_attempt=1, now_ms=1500000,
                             next_retry_at_ms=1500000, error_code="timeout")
        second = spool.get_due(1500000, lane="retry")
        if new_state in ("pending", "held"):
            spool.record_attempt(second["batch_id"], expected_attempt=2, now_ms=1500000,
                                 next_retry_at_ms=1517000, error_code="new_error",
                                 held=new_state == "held")
        elif new_state == "acked":
            assert spool.acknowledge(ack(second))
        before = spool.get_batch(second["batch_id"])
        for expected in ([1] if new_state == "inflight" else [1, 2]):
            spool.record_attempt(first["batch_id"], expected_attempt=expected, now_ms=1500000,
                                 next_retry_at_ms=1500000, error_code="stale_error")
            assert spool.get_batch(first["batch_id"]) == before
        # A late, authenticated durable receipt proves the same frozen batch,
        # not one attempt. It may supersede newer inflight/held failure outcomes.
        assert spool.acknowledge(ack(first))
        assert spool.get_batch(first["batch_id"])["status"] == "acked"
        spool.record_attempt(second["batch_id"], expected_attempt=2, now_ms=1500000,
                             next_retry_at_ms=1500000, error_code="late_failure", held=True)
        assert spool.get_batch(first["batch_id"])["status"] == "acked"


@pytest.mark.parametrize("stage", ["connection", "owner"])
def test_spool_close_retries_actual_failed_handle(tmp_path: Path, stage: str) -> None:
    """Neither _closed nor the OS lock may pretend a failed close succeeded."""
    spool = DurableSpool(tmp_path / "close.sqlite3")
    original = spool._connection if stage == "connection" else spool._owner

    class FailingClose:
        """Fault only close while preserving the actual SQLite/lock handle."""

        def close(self) -> None:
            """Model a transient failure before the original handle was closed."""
            raise OSError("synthetic handle close")

    attribute = "_connection" if stage == "connection" else "_owner"
    setattr(spool, attribute, FailingClose())
    try:
        with pytest.raises(OSError, match="handle close"):
            spool.close()
        assert not spool._closed
        with pytest.raises(SpoolOwnershipError):
            DurableSpool(spool.path)
    finally:
        setattr(spool, attribute, original)
        spool.close()
    assert spool._closed
    with DurableSpool(spool.path):
        pass


async def test_reset_identity_survives_diagnostic_refresh_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A successful authoritative identity read is applied before optional status."""
    from test_v2_runtime import FakeSource, runtime_for

    source = FakeSource()
    clock = SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    original = runtime._spool.status

    def failed_status() -> dict[str, Any]:
        """Do not let a diagnostic read hide the committed source reset latch."""
        raise sqlite3.OperationalError("synthetic status read")

    try:
        monkeypatch.setattr(runtime._spool, "status", failed_status)
        runtime._source_reset_pending = True
        with pytest.raises(sqlite3.OperationalError):
            await runtime._persist_source_reset()
        assert runtime._identity["source_reset_required"]
        assert runtime._source_state == "reset_required"
        assert not runtime._source_reset_pending
        assert runtime.status()["cache_error"] == "spool_cache_refresh_failed"
        monkeypatch.setattr(runtime._spool, "status", original)
        await runtime.collect_once()
        assert source.cursors == []
    finally:
        monkeypatch.setattr(runtime._spool, "status", original)
        await runtime.stop()


async def test_runtime_checkpoint_tracks_only_committed_capacity_prefix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A SourceReader subclass receives durable proof, not the last queried page tip."""
    from telemetry_exporter.v2_source import SourcePage, V2SourceReader, proof_for_record
    from test_v2_runtime import runtime_for, source_record

    class CheckpointSource(V2SourceReader):
        """Supply a deterministic page while retaining the real checkpoint contract."""

        def __init__(self) -> None:
            """Record the checkpoint presented before each source read."""
            super().__init__()
            self.checkpoints: list[dict[str, Any] | None] = []

        async def current_cursor(self) -> int:
            """Start before the synthetic page without replaying source history."""
            return 0

        async def read_after(
            self, cursor: int, source_epoch: str, observed_at_ms: int, limit: int = 1000,
        ) -> SourcePage:
            """Return long, valid model identities that force a capacity prefix."""
            self.checkpoints.append(self._checkpoint)
            rows = [
                {**source_record(i, source_epoch, observed_at_ms),
                 "model_id": str(i) + "m" * 7000, "model_name": "n" * 7000}
                for i in range(cursor + 1, 21)
            ]
            proof = proof_for_record(rows[-1]) if rows else self._checkpoint
            return SourcePage(rows, 20, 20, True, False, proof)

    source = CheckpointSource()
    clock = SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    try:
        runtime._spool.max_bytes = 500000
        runtime._spool.reserve_bytes = 65536
        await runtime.collect_once()
        committed = dict(runtime._identity)
        assert 0 < committed["source_cursor"] < 20
        assert committed["source_proof"]["cursor"] == committed["source_cursor"]
        assert source.checkpoints == [None]
        assert runtime.status()["source_state"] == "partial"
        assert runtime.status()["last_error"] == "spool_capacity_partial"
        runtime._spool.max_bytes = 10 * 1024**2
        await runtime.collect_once()
        assert source.checkpoints == [None, committed["source_proof"]]
        assert runtime._identity["source_cursor"] == 20
        assert runtime._identity["source_proof"]["cursor"] == 20
        assert runtime._spool._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 20
    finally:
        await runtime.stop()


async def test_stale_authoritative_identity_blocks_further_source_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unreadable identity may not be ignored as if it were optional status."""
    from test_v2_runtime import FakeSource, runtime_for

    source = FakeSource()
    runtime = await runtime_for(tmp_path, monkeypatch, source, SimpleNamespace(now=1200.125))
    identity = runtime._spool.identity

    def unavailable() -> dict[str, Any]:
        """Model an authoritative read failing after a durable reset commit."""
        raise sqlite3.OperationalError("synthetic identity read")

    try:
        monkeypatch.setattr(runtime._spool, "identity", unavailable)
        with pytest.raises(sqlite3.OperationalError):
            await runtime._run_spool(lambda: runtime._spool.mark_source_reset(1200125))
        assert runtime.status()["identity_stale"]
        with pytest.raises(sqlite3.OperationalError):
            await runtime.collect_once()
        assert source.cursors == []
        monkeypatch.setattr(runtime._spool, "identity", identity)
        await runtime.collect_once()
        assert runtime.status()["source_state"] == "reset_required"
        assert source.cursors == []
    finally:
        monkeypatch.setattr(runtime._spool, "identity", identity)
        await runtime.stop()


@pytest.mark.parametrize("cancel_before_run", [False, True])
async def test_host_cancel_retires_owner_without_respawning_and_preserves_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancel_before_run: bool,
) -> None:
    """Three real host snapshots converge; cleanup cannot discard an open spool."""
    from src.kernel.concurrency.task_manager import TaskManager
    from telemetry_exporter import lifecycle, v2_heartbeat, v2_runtime

    manager = TaskManager(process_workers=1)
    for module in (lifecycle, v2_heartbeat, v2_runtime):
        monkeypatch.setattr(module, "get_task_manager", lambda: manager)
    runtime, acknowledge = await prepared_ack_owner(tmp_path, monkeypatch)
    spool, serial = runtime._spool, runtime._serial
    batch_id = runtime._lanes["first_send"].settlement.batch["batch_id"]
    frozen = spool.get_batch(batch_id)
    identity = spool.identity()
    calls = {"stop": 0, "release": 0}

    class HubOwner:
        """Use the exact public Hub restart-release protocol with a real runtime."""

        async def stop(self) -> None:
            """Keep the pending receipt owned while normal stopping fails."""
            calls["stop"] += 1
            await runtime.stop()

        async def release_for_restart(self) -> None:
            """Close resources without manufacturing a successful ACK commit."""
            calls["release"] += 1
            await runtime.release_for_restart()

    with pytest.raises(RuntimeError, match="local_settlement_failed"):
        await runtime.stop()
    hub = HubOwner()
    lifecycle.retain_cleanup(hub)
    owner = lifecycle.pending_owners()[0]
    try:
        if not cancel_before_run:
            for _ in range(100):
                if calls["stop"] and runtime._stop_task.done():
                    break
                await asyncio.sleep(0.005)
            assert calls["stop"] > 0
        counts = []
        for _ in range(3):
            snapshot = manager.get_active_tasks()
            for info in snapshot:
                manager.cancel_task(info.task_id)
            tasks = [info.task for info in snapshot if info.task is not None]
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            await manager.wait_all_tasks()
            for _ in range(4):
                await asyncio.sleep(0)
            counts.append(len(manager.get_active_tasks()))
        assert counts == [0, 0, 0]
        assert calls["release"] == 1 and owner.retired
        manager.cleanup_tasks()
        assert not lifecycle.pending_owners()
        assert runtime._spool is None and runtime._serial is None
        assert spool._closed and serial._closed
        assert all(not thread.is_alive() for thread in serial._executor._threads)
        with sqlite3.connect(spool.path) as connection:
            saved = connection.execute(
                "SELECT status,content,payload_sha256,attempts FROM batches WHERE batch_id=?", (batch_id,),
            ).fetchone()
        assert saved == ("inflight", frozen["content_bytes"], frozen["payload_sha256"], frozen["attempts"])
        with DurableSpool(spool.path, now=lambda: 1500) as reopened:
            saved = reopened.get_batch(batch_id)
            assert saved["status"] == "pending" and saved["content_bytes"] == frozen["content_bytes"]
            assert saved["payload_sha256"] == frozen["payload_sha256"]
            assert reopened.identity()["stream_id"] == identity["stream_id"]
            assert reopened.identity()["source_epoch"] == identity["source_epoch"]
            assert reopened.identity()["source_cursor"] == identity["source_cursor"]
    finally:
        if runtime._spool is not None:
            monkeypatch.setattr(spool, "acknowledge", acknowledge)
            await runtime.stop()
        await lifecycle.recover_pending()
        for info in manager.get_active_tasks():
            manager.cancel_task(info.task_id)
        await manager.wait_all_tasks()
        manager.cleanup_tasks()
        manager.shutdown_process_pool(wait=False)


async def test_restart_release_waits_for_serial_transaction_and_keeps_pause(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation during an actual worker transaction cannot race SQLite close."""
    runtime, acknowledge = await prepared_ack_owner(tmp_path, monkeypatch)
    spool, serial = runtime._spool, runtime._serial
    batch_id = runtime._lanes["first_send"].settlement.batch["batch_id"]
    frozen = spool.get_batch(batch_id)
    runtime.transport.pause_reason = "server_fenced"
    entered, release = threading.Event(), threading.Event()

    def pending_transaction() -> None:
        """Hold a real SQLite transaction until the cancellation boundary is reached."""
        with spool._transaction():
            entered.set()
            assert release.wait(5)

    work = spawn(runtime._run_spool(pending_transaction))
    closing = None
    try:
        await await_thread(entered)
        closing = spawn(runtime.release_for_restart())
        await asyncio.sleep(0)
        work.cancel()
        closing.cancel()
        await asyncio.sleep(0)
        closing.cancel()
        await asyncio.sleep(0.02)
        assert not spool._closed and not serial._closed
        with pytest.raises(SpoolOwnershipError):
            DurableSpool(spool.path)
        release.set()
        await asyncio.gather(work, closing, return_exceptions=True)
        assert runtime._spool is None and runtime._serial is None
        assert serial._closed and all(not thread.is_alive() for thread in serial._executor._threads)
        assert runtime.transport.pause_reason == "server_fenced"
        with DurableSpool(spool.path, now=lambda: 1500) as reopened:
            saved = reopened.get_batch(batch_id)
            assert saved["status"] == "pending"
            assert saved["payload_sha256"] == frozen["payload_sha256"]
            assert saved["content_bytes"] == frozen["content_bytes"]
    finally:
        release.set()
        await asyncio.gather(work, *([closing] if closing is not None else []), return_exceptions=True)
        if runtime._spool is not None:
            monkeypatch.setattr(spool, "acknowledge", acknowledge)
        await runtime.stop()


async def _terminal_anchor_scenario(tmp_path: Path, failure: str) -> tuple[Any, Any, Any, str]:
    """Exercise real Hub, SQLite, TaskManager cleanup and PluginManager purge."""
    import importlib
    import sys
    import weakref

    from src.core.managers.plugin_manager import get_plugin_manager
    from src.kernel.concurrency import get_task_manager
    from telemetry_exporter import hub as hub_module, lifecycle
    from telemetry_exporter.config import TelemetryExporterConfig

    manager = get_task_manager()
    patch = pytest.MonkeyPatch()
    runtime, _ = await prepared_ack_owner(tmp_path / "old", patch)
    patch.undo()
    runtime._config.collector.collect_log_counts = False
    runtime._config.collector.collect_llm_delta = False
    hub = hub_module.configure(runtime._config)
    hub._v2_runtime = runtime
    spool, serial = runtime._spool, runtime._serial
    batch_id = runtime._lanes["first_send"].settlement.batch["batch_id"]
    frozen = spool.get_batch(batch_id)
    identity = spool.identity()
    actual_close = spool.close
    close_state = {"blocked": failure == "persistent_close"}

    def blocked_ack(receipt: dict[str, Any]) -> bool:
        """Leave the receipt in memory, never simulate a successful durable ACK."""
        raise sqlite3.OperationalError("synthetic ACK unavailable")

    def close_spool() -> None:
        """Keep an actual open SQLite handle and OS lock until explicitly released."""
        if close_state["blocked"]:
            raise sqlite3.OperationalError("synthetic close unavailable")
        actual_close()

    spool.acknowledge = blocked_ack
    spool.close = close_spool
    with pytest.raises(RuntimeError, match="local_settlement_failed"):
        await hub.stop()
    lifecycle.retain_cleanup(hub)
    owner = lifecycle.pending_owners()[0]
    references = (weakref.ref(owner), weakref.ref(hub), weakref.ref(runtime))
    task = next(info.task for info in manager.get_active_tasks() if info.name == lifecycle.OWNER_TASK_NAME)
    task.cancel()
    if failure == "release_cancel_before_first_run":
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        terminal = next(info.task for info in manager.get_active_tasks()
                        if info.name == lifecycle.OWNER_TASK_NAME + "_release")
        terminal.cancel()
    async with asyncio.timeout(5):
        while manager.get_active_tasks():
            await asyncio.sleep(0.005)
    assert not owner.retired and not spool._closed
    assert manager.cleanup_tasks() > 0
    assert lifecycle.pending_owners() == [owner]
    registry_name = lifecycle._REGISTRY_MODULE
    assert registry_name in sys.modules
    plugin_path = str(Path(__file__).resolve().parents[1])
    # Use the framework's real purge implementation, not a test-side deletion loop.
    get_plugin_manager()._cleanup_sys_modules("telemetry_exporter", plugin_path)
    assert "telemetry_exporter.lifecycle" not in sys.modules
    fresh = importlib.import_module("telemetry_exporter.lifecycle")
    assert fresh is not lifecycle and fresh.pending_owners() == [owner]
    fresh.retain_cleanup(hub)
    fresh.retain_cleanup(hub)
    assert fresh.pending_owners() == [owner] and not manager.get_active_tasks()

    from telemetry_exporter.v2_runtime import V2Runtime as FreshRuntime
    from telemetry_exporter.v2_spool import DurableSpool as FreshSpool
    from telemetry_exporter.v2_spool import SpoolOwnershipError as FreshOwnershipError

    replacement = TelemetryExporterConfig()
    replacement.delivery.enabled = True
    replacement.delivery.server_url = "http://127.0.0.1"
    replacement.delivery.auth_token = "synthetic-only"
    replacement.delivery.spool_path = str(tmp_path / "replacement.sqlite3")
    candidate = FreshRuntime(replacement)
    try:
        with pytest.raises(RuntimeError, match="telemetry_cleanup_pending"):
            await candidate.start()
        assert candidate._spool is None and candidate._serial is None
        assert not Path(replacement.delivery.spool_path).exists()
        with pytest.raises(FreshOwnershipError):
            FreshSpool(spool.path)
        manager.cleanup_tasks()
        assert fresh.pending_owners() == [owner]
        if failure == "persistent_close":
            with pytest.raises(RuntimeError, match="telemetry_cleanup_pending"):
                await fresh.recover_pending(for_restart=True)
            manager.cleanup_tasks()
            assert fresh.pending_owners() == [owner]
            assert not manager.get_active_tasks() and not owner.retired
        close_state["blocked"] = False
        await fresh.recover_pending(for_restart=True)
        assert owner.retired and not fresh.pending_owners()
        assert registry_name not in sys.modules
        assert runtime._spool is None and runtime._serial is None
        assert serial._closed and all(not thread.is_alive() for thread in serial._executor._threads)
        with FreshSpool(spool.path, now=lambda: 1500) as reopened:
            saved = reopened.get_batch(batch_id)
            assert saved["status"] == "pending"
            assert saved["content_bytes"] == frozen["content_bytes"]
            assert saved["payload_sha256"] == frozen["payload_sha256"]
            assert reopened.identity()["stream_id"] == identity["stream_id"]
            assert reopened.identity()["source_cursor"] == identity["source_cursor"]
    finally:
        close_state["blocked"] = False
        await candidate.transport.close()
        await fresh.recover_pending(for_restart=True)
        hub_module.reset()
        manager.cleanup_tasks()
    return (*references, registry_name)


@pytest.mark.parametrize("failure", ["persistent_close", "release_cancel_before_first_run"])
def test_terminal_anchor_survives_real_purge_then_releases_for_gc(tmp_path: Path, failure: str) -> None:
    """A separate process proves module purge and GC without contaminating pytest imports."""
    import os
    import subprocess
    import sys

    root = next(parent for parent in Path(__file__).resolve().parents if (parent / "pyproject.toml").is_file())
    script = r'''
import asyncio, gc, os, sys
from pathlib import Path
root, work, failure = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
sys.path[:0] = [str(root), str(root / "plugins"), str(root / "plugins/telemetry_exporter/tests")]
os.chdir(work)
from test_v2_delivery_closure import _terminal_anchor_scenario
from src.kernel.concurrency import get_task_manager
async def main():
    owner_ref, hub_ref, runtime_ref, registry_name = await _terminal_anchor_scenario(work, failure)
    for _ in range(8):
        await asyncio.sleep(0)
    get_task_manager().cleanup_tasks()
    gc.collect()
    assert not get_task_manager().get_active_tasks()
    assert registry_name not in sys.modules
    assert owner_ref() is None and hub_ref() is None and runtime_ref() is None
    print("TERMINAL_ANCHOR_PURGE_AND_GC_PASS", failure)
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
asyncio.run(main())
'''
    result = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", script, str(root), str(tmp_path), failure],
        cwd=tmp_path, env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "PYTHONUTF8": "1"},
        capture_output=True, text=True, encoding="utf-8", timeout=30,
    )
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-6000:]
    assert "TERMINAL_ANCHOR_PURGE_AND_GC_PASS" in result.stdout
