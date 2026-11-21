"""Three-lane delivery regressions using real SQLite claims and HTTP MockTransport."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sqlite3
import threading
from types import SimpleNamespace
from typing import Any, Awaitable, Callable

import httpx
import pytest

from src.kernel.concurrency import get_task_manager
from telemetry_exporter.config import TelemetryExporterConfig
from telemetry_exporter.v2_runtime import V2Runtime
from telemetry_exporter.v2_spool import DurableSpool
from telemetry_exporter.v2_transport import V2Transport
from test_v2_runtime import FakeSource, ack, registration


def spawn(operation: Awaitable[Any]) -> asyncio.Task[Any]:
    """Give every concurrent test operation framework-managed ownership."""
    task = get_task_manager().create_task(operation, name="three_lane_test").task
    assert task is not None
    return task


async def runtime_for_lanes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, clock: SimpleNamespace,
    handler: Callable[[httpx.Request], Awaitable[httpx.Response]],
) -> V2Runtime:
    """Park periodic scheduling but retain real runtime, transport and spool ownership."""
    config = TelemetryExporterConfig()
    config.delivery.enabled = True
    config.delivery.server_url = "http://127.0.0.1"
    config.delivery.auth_token = "synthetic-three-lanes"
    config.delivery.spool_path = str(tmp_path / "outbox.sqlite3")
    transport = V2Transport(
        config.delivery.server_url, auth_token=config.delivery.auth_token,
        clock=lambda: clock.now,
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    runtime = V2Runtime(config, source=FakeSource(), transport=transport, clock=lambda: clock.now)

    async def idle(*args: Any) -> None:
        """Keep managed tasks cancellable without uncontrolled test ticks."""
        await asyncio.Event().wait()

    monkeypatch.setattr(runtime, "_loop", idle)
    monkeypatch.setattr(runtime.heartbeat, "_run", idle)
    await runtime.start()
    return runtime


def reply(request: httpx.Request) -> httpx.Response:
    """Return the exact registration or durable ACK shape expected by the real transport."""
    body = json.loads(request.content)
    if request.url.path.endswith("/streams"):
        return httpx.Response(201, json=registration(body))
    return httpx.Response(201, json=ack({**body["content"], "payload_sha256": body["payload_sha256"]}))


async def seal_at(runtime: V2Runtime, clock: SimpleNamespace, now: float) -> None:
    """Create deterministic frozen windows independently of HTTP."""
    clock.now = now
    await runtime.seal_once()


@pytest.mark.parametrize("blocked_lane", ["first_send", "retry"])
async def test_slow_lane_does_not_block_other_lane_or_collection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, blocked_lane: str,
) -> None:
    """One slow HTTP attempt cannot serialize fresh/retry delivery or source commits."""
    clock = SimpleNamespace(now=1200.125)
    entered, release = asyncio.Event(), asyncio.Event()
    calls: list[tuple[int, bytes]] = []
    registrations = 0
    active = 0
    maximum = 0
    seeded = False

    async def handler(request: httpx.Request) -> httpx.Response:
        """Fail the seed once, then hold only the selected lane at the HTTP boundary."""
        nonlocal registrations, active, maximum
        if request.url.path.endswith("/streams"):
            registrations += 1
            return reply(request)
        seq = json.loads(request.content)["content"]["seq"]
        calls.append((seq, bytes(request.content)))
        if not seeded:
            return httpx.Response(503)
        active += 1
        maximum = max(maximum, active)
        try:
            if seq == (1 if blocked_lane == "first_send" else 0):
                entered.set()
                await release.wait()
            return reply(request)
        finally:
            active -= 1

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    blocked: asyncio.Task[Any] | None = None
    try:
        assert set(runtime.status()["tasks"]) == {"collect", "seal", "first_send", "retry"}
        await seal_at(runtime, clock, 1500)
        await runtime.first_send_once()
        seeded = True
        await seal_at(runtime, clock, 1800)
        blocked = spawn(getattr(runtime, blocked_lane + "_once")())
        await asyncio.wait_for(entered.wait(), 1)
        other_lane = "retry" if blocked_lane == "first_send" else "first_send"
        await asyncio.wait_for(getattr(runtime, other_lane + "_once")(), 1)
        runtime._source.ids = [4]
        await asyncio.wait_for(runtime.collect_once(), 1)
        assert runtime._identity["source_cursor"] == 4
        await asyncio.wait_for(runtime.seal_once(), 1)
        await asyncio.gather(*(getattr(runtime, blocked_lane + "_once")() for _ in range(8)))
        assert [seq for seq, _ in calls].count(0) == 2
        assert [seq for seq, _ in calls].count(1) == 1
        assert calls[0][1] == next(raw for seq, raw in calls[1:] if seq == 0)
        assert maximum == 2 and registrations == 1
        assert not blocked.done()
        release.set()
        await blocked
        assert runtime.status()["delivery"]["inflight_batches"] == 0
        assert not runtime.status()["settlement_pending"]
    finally:
        release.set()
        if blocked is not None:
            await asyncio.gather(blocked, return_exceptions=True)
        await runtime.stop()


def test_real_spool_claims_are_unique_and_bounded_per_lane(tmp_path: Path) -> None:
    """Competing thread callers cannot double-claim a batch or exceed either lane limit."""
    clock = SimpleNamespace(now=1200.125)
    with DurableSpool(tmp_path / "claims.sqlite3", now=lambda: clock.now) as spool:
        spool.bootstrap(3, 1200125)
        clock.now = 1500
        spool.seal_due(1500000)
        seed = spool.get_due(1500000)
        assert seed is not None
        spool.record_attempt(seed["batch_id"], now_ms=1500000, next_retry_at_ms=1500000, error_code="timeout")
        clock.now = 2100
        spool.seal_due(2100000)

        def claim(lane: str) -> dict[str, Any] | None:
            """Exercise real SQLite transactions from simultaneous callers."""
            return spool.get_due(2100000, lane=lane)

        with ThreadPoolExecutor(max_workers=8) as workers:
            claims = list(workers.map(claim, ["first_send", "retry"] * 16))
        accepted = [batch for batch in claims if batch is not None]
        assert len(accepted) == 2
        assert len({batch["batch_id"] for batch in accepted}) == 2
        assert sorted(batch["attempts"] for batch in accepted) == [1, 2]
        assert spool.get_due(2100000) is None
        assert spool.status()["inflight_batches"] == 2


async def test_first_failure_moves_to_due_retry_and_held_stays_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """First send never repeats a failed batch; retry respects persisted Retry-After and HELD."""
    clock = SimpleNamespace(now=1200.125)
    writes: list[bytes] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        """Throttle the first request, permanently reject its later retry."""
        if request.url.path.endswith("/streams"):
            return reply(request)
        writes.append(bytes(request.content))
        return httpx.Response(429 if len(writes) == 1 else 422, headers={"Retry-After": "17"})

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    try:
        await seal_at(runtime, clock, 1500)
        await runtime.first_send_once()
        await runtime.first_send_once()
        await runtime.retry_once()
        assert len(writes) == 1
        clock.now = 1516.999
        await runtime.retry_once()
        assert len(writes) == 1
        clock.now = 1517
        await runtime.first_send_once()
        assert len(writes) == 1
        await runtime.retry_once()
        assert writes[0] == writes[1]
        assert runtime.status()["delivery"]["held_batches"] == 1
        clock.now = 1700
        await runtime.first_send_once()
        await runtime.retry_once()
        assert len(writes) == 2
    finally:
        await runtime.stop()


async def test_registration_is_shared_once_before_two_concurrent_claims(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both lanes await one control-plane registration and use the same fenced writer."""
    clock = SimpleNamespace(now=1200.125)
    entered, release = asyncio.Event(), asyncio.Event()
    registrations = 0
    headers: list[tuple[str, str]] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        """Pause registration so both lane callers reach the shared registration gate."""
        nonlocal registrations
        if request.url.path.endswith("/streams"):
            registrations += 1
            entered.set()
            await release.wait()
        else:
            headers.append((request.headers["X-Telemetry-Writer"], request.headers["X-Telemetry-Fence"]))
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    tasks: list[asyncio.Task[Any]] = []
    try:
        await seal_at(runtime, clock, 1500)
        seed = await runtime._run_spool(lambda: runtime._spool.get_due(1500000))
        await runtime._run_spool(lambda: runtime._spool.record_attempt(
            seed["batch_id"], now_ms=1500000, next_retry_at_ms=1500000, error_code="timeout",
        ))
        await seal_at(runtime, clock, 1800)
        tasks = [spawn(runtime.first_send_once()), spawn(runtime.retry_once())]
        await asyncio.wait_for(entered.wait(), 1)
        await asyncio.sleep(0)
        assert registrations == 1 and not headers
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 2)
        assert registrations == 1 and len(headers) == 2 and len(set(headers)) == 1
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await runtime.stop()


async def test_two_ack_settlements_keep_independent_responsibility(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure settling either ACK cannot erase or resend the other lane's verified ACK."""
    clock = SimpleNamespace(now=1200.125)
    writes: list[int] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        """Count real frozen requests and acknowledge every network delivery."""
        if not request.url.path.endswith("/streams"):
            writes.append(json.loads(request.content)["content"]["seq"])
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    original = runtime._spool.acknowledge
    locked = {0, 1}

    def acknowledge(receipt: dict[str, Any]) -> bool:
        """Inject independent local ACK write failures without replacing claim logic."""
        if receipt["seq"] in locked:
            raise sqlite3.OperationalError("database is locked")
        return original(receipt)

    try:
        await seal_at(runtime, clock, 1500)
        seed = await runtime._run_spool(lambda: runtime._spool.get_due(1500000))
        await runtime._run_spool(lambda: runtime._spool.record_attempt(
            seed["batch_id"], now_ms=1500000, next_retry_at_ms=1500000, error_code="timeout",
        ))
        await seal_at(runtime, clock, 1800)
        monkeypatch.setattr(runtime._spool, "acknowledge", acknowledge)
        await asyncio.gather(runtime.first_send_once(), runtime.retry_once())
        assert runtime.status()["delivery"]["inflight_batches"] == 2
        assert all(runtime.status()["lanes"][name]["settlement_pending"] for name in ("first_send", "retry"))
        clock.now += 120
        locked.remove(1)
        await runtime.first_send_once()
        await runtime.retry_once()
        assert not runtime.status()["lanes"]["first_send"]["settlement_pending"]
        assert runtime.status()["lanes"]["retry"]["settlement_pending"]
        assert sorted(writes) == [0, 1]
        locked.clear()
        await runtime.retry_once()
        assert not runtime.status()["settlement_pending"]
    finally:
        locked.clear()
        await runtime.stop()


@pytest.mark.parametrize("version", [2, 3])
def test_legacy_queue_reopens_without_lane_schema_or_payload_changes(tmp_path: Path, version: int) -> None:
    """Old pending/inflight/held/acked rows retain identity, cursor and frozen content."""
    path = tmp_path / "legacy.sqlite3"
    clock = SimpleNamespace(now=1200.125)
    with DurableSpool(path, now=lambda: clock.now) as spool:
        spool.bootstrap(3, 1200125)
        clock.now = 2700
        spool.seal_due(2700000)
        identity = spool.identity()
        archived = spool.get_due(2700000)
        assert archived["seq"] == 4
        assert spool.acknowledge(ack(archived))
        delayed = spool.get_due(2700000)
        assert delayed["seq"] == 0
        spool.record_attempt(delayed["batch_id"], now_ms=2700000, next_retry_at_ms=2800000, error_code="timeout")
        held = spool.get_due(2700000)
        assert held["seq"] == 1
        spool.record_attempt(held["batch_id"], now_ms=2700000, next_retry_at_ms=2700000, error_code="invalid", held=True)
        interrupted = spool.get_due(2700000)
        assert interrupted["seq"] == 2
        before = {seq: spool.get_batch(f"{identity['stream_id']}:{seq}") for seq in range(5)}
    from test_v2_held_recovery import remove_recovery_schema

    with sqlite3.connect(path) as connection:
        remove_recovery_schema(connection)
        connection.execute("ALTER TABLE state DROP COLUMN source_proof")
        connection.execute(f"PRAGMA user_version={version}")
        if version == 2:
            connection.execute("ALTER TABLE state DROP COLUMN source_reset_required")
            connection.execute("PRAGMA user_version=2")
        columns = [row[1] for row in connection.execute("PRAGMA table_info(batches)")]
    with DurableSpool(path, now=lambda: clock.now) as spool:
        assert spool.identity() == identity
        assert [row[1] for row in spool._db.execute("PRAGMA table_info(batches)")][:len(columns)] == columns
        assert spool._db.execute("PRAGMA user_version").fetchone()[0] == 5
        for seq, old in before.items():
            current = spool.get_batch(old["batch_id"])
            assert current["content_bytes"] == old["content_bytes"]
            assert current["payload_sha256"] == old["payload_sha256"]
            assert current["attempts"] == old["attempts"]
            assert current["status"] == ("pending" if seq == 2 else old["status"])
        first = spool.get_due(2700000, lane="first_send")
        retry = spool.get_due(2700000, lane="retry")
        assert first["seq"] == 3 and first["attempts"] == 1
        assert retry["seq"] == 2 and retry["attempts"] == 2
        assert spool.get_due(2700000, lane="retry") is None
        assert spool.get_due(2700000, lane="first_send") is None
        assert spool.get_batch(delayed["batch_id"])["next_retry_at_ms"] == 2800000
        assert spool.get_batch(held["batch_id"])["status"] == "held"
        assert spool.get_batch(archived["batch_id"])["status"] == "acked"


@pytest.mark.parametrize("status", [429, 401, 422, 409])
async def test_registration_failure_is_shared_and_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int,
) -> None:
    """Waiting lanes cannot bypass registration Retry-After, auth pause, HELD or fencing."""
    clock = SimpleNamespace(now=1200.125)
    registrations = 0
    writes = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        """Fail one registration with a deterministic control-plane outcome."""
        nonlocal registrations, writes
        if request.url.path.endswith("/streams"):
            registrations += 1
            if registrations == 1:
                await asyncio.sleep(0)
                return httpx.Response(status, json={"error": "writer_fenced"}, headers={"Retry-After": "17"})
        else:
            writes += 1
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    try:
        await seal_at(runtime, clock, 1500)
        await asyncio.gather(runtime.first_send_once(), runtime.retry_once())
        assert registrations == 1 and writes == 0
        await runtime.first_send_once()
        await runtime.retry_once()
        assert registrations == 1
        clock.now = 1517
        await asyncio.gather(runtime.first_send_once(), runtime.retry_once())
        assert registrations == (2 if status == 429 else 1)
        assert writes == (1 if status == 429 else 0)
        if status == 409:
            assert not runtime.resume_credentials()
    finally:
        await runtime.stop()


async def seed_retry(runtime: V2Runtime, clock: SimpleNamespace) -> dict[str, Any]:
    """Prepare a real historical attempted batch without mocking lane claims."""
    await seal_at(runtime, clock, 1500)
    seed = await runtime._run_spool(lambda: runtime._spool.get_due(1500000))
    assert seed is not None
    await runtime._run_spool(lambda: runtime._spool.record_attempt(
        seed["batch_id"], now_ms=1500000, next_retry_at_ms=1500000, error_code="timeout",
    ))
    await seal_at(runtime, clock, 1800)
    return seed


@pytest.mark.parametrize("fenced", [False, True])
async def test_concurrent_outcomes_do_not_clear_shared_auth_or_fencing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fenced: bool,
) -> None:
    """A late success cannot clear auth pause, and a late 401 cannot unfence a writer."""
    clock = SimpleNamespace(now=1200.125)
    entered, release = asyncio.Event(), asyncio.Event()
    calls: list[int] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        """Delay retry while first-send establishes the shared fail-closed state."""
        if request.url.path.endswith("/streams"):
            return reply(request)
        seq = json.loads(request.content)["content"]["seq"]
        calls.append(seq)
        if seq == 0:
            entered.set()
            await release.wait()
            return httpx.Response(401) if fenced else reply(request)
        return httpx.Response(409, json={"error": "writer_fenced"}) if fenced else httpx.Response(401)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    task: asyncio.Task[Any] | None = None
    try:
        await seed_retry(runtime, clock)
        task = spawn(runtime.retry_once())
        await asyncio.wait_for(entered.wait(), 1)
        await runtime.first_send_once()
        release.set()
        await task
        assert runtime.transport.pause_reason == ("server_fenced" if fenced else "credentials_rejected")
        await seal_at(runtime, clock, 2100)
        await asyncio.gather(runtime.first_send_once(), runtime.retry_once())
        assert sorted(calls) == [0, 1]
        if fenced:
            assert not runtime.resume_credentials()
        else:
            saved = await runtime._run_spool(lambda: runtime._spool.get_batch(f"{runtime._identity['stream_id']}:0"))
            assert saved["status"] == "acked"
    finally:
        release.set()
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        await runtime.stop()


async def test_stop_failure_retains_one_ack_and_still_settles_other_lane(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Persistent storage failure is explicit and reentrant, never silent ACK loss on close."""
    clock = SimpleNamespace(now=1200.125)

    async def handler(request: httpx.Request) -> httpx.Response:
        """Acknowledge both frozen bodies without touching a real endpoint."""
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    serial = runtime._serial
    original = runtime._spool.acknowledge
    locked = {0, 1}

    def acknowledge(receipt: dict[str, Any]) -> bool:
        """Keep one lane unavailable while permitting the other lane's cleanup."""
        if receipt["seq"] in locked:
            raise sqlite3.OperationalError("database is locked")
        return original(receipt)

    try:
        await seed_retry(runtime, clock)
        monkeypatch.setattr(runtime._spool, "acknowledge", acknowledge)
        await asyncio.gather(runtime.first_send_once(), runtime.retry_once())
        locked.remove(0)
        with pytest.raises(RuntimeError, match="local_settlement_failed"):
            await runtime.stop()
        assert not serial._closed and runtime._spool is not None
        assert runtime.status()["lanes"]["first_send"]["ack_pending"]
        assert not runtime.status()["lanes"]["retry"]["settlement_pending"]
        locked.clear()
        await runtime.stop()
        assert serial._closed and runtime._spool is None
        assert not runtime.status()["settlement_pending"]
    finally:
        locked.clear()
        await runtime.stop()


@pytest.mark.parametrize("cancelled_lane", ["first_send", "retry"])
async def test_cancelling_one_lane_leaves_other_request_and_collector_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancelled_lane: str,
) -> None:
    """One cancelled HTTP owner cannot cancel, reclaim or lose the other lane's batch."""
    clock = SimpleNamespace(now=1200.125)
    entered = {0: asyncio.Event(), 1: asyncio.Event()}
    release = {0: asyncio.Event(), 1: asyncio.Event()}

    async def handler(request: httpx.Request) -> httpx.Response:
        """Keep each request independently blocked until the test releases that sequence."""
        if not request.url.path.endswith("/streams"):
            seq = json.loads(request.content)["content"]["seq"]
            entered[seq].set()
            await release[seq].wait()
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    tasks: dict[str, asyncio.Task[Any]] = {}
    try:
        seed = await seed_retry(runtime, clock)
        tasks = {"first_send": spawn(runtime.first_send_once()), "retry": spawn(runtime.retry_once())}
        await asyncio.wait_for(asyncio.gather(*(event.wait() for event in entered.values())), 1)
        tasks[cancelled_lane].cancel()
        with pytest.raises(asyncio.CancelledError):
            await tasks[cancelled_lane]
        other_lane = "retry" if cancelled_lane == "first_send" else "first_send"
        assert not tasks[other_lane].done()
        runtime._source.ids = [4]
        await asyncio.wait_for(runtime.collect_once(), 1)
        assert runtime._identity["source_cursor"] == 4
        other_seq = 0 if other_lane == "retry" else 1
        release[other_seq].set()
        await tasks[other_lane]
        batches = await runtime._run_spool(lambda: runtime._spool.list_batches(include_acked=True))
        assert batches[other_seq]["status"] == "acked"
        assert batches[1 - other_seq]["status"] == "pending"
        assert not runtime.status()["settlement_pending"]
        if cancelled_lane == "retry":
            frozen = await runtime._run_spool(lambda: runtime._spool.get_batch(seed["batch_id"]))
            assert frozen["content_bytes"] == seed["content_bytes"]
    finally:
        for event in release.values():
            event.set()
        await asyncio.gather(*tasks.values(), return_exceptions=True)
        await runtime.stop()


async def test_stop_cancels_both_public_lane_calls_before_resource_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated caller cancellation cannot orphan manual lane HTTP tasks or their claims."""
    clock = SimpleNamespace(now=1200.125)
    entered = {0: asyncio.Event(), 1: asyncio.Event()}
    release = asyncio.Event()

    async def handler(request: httpx.Request) -> httpx.Response:
        """Hold both data requests until stop cancels their owning lane tasks."""
        if not request.url.path.endswith("/streams"):
            entered[json.loads(request.content)["content"]["seq"]].set()
            await release.wait()
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    tasks: list[asyncio.Task[Any]] = []
    stop: asyncio.Task[Any] | None = None
    try:
        seed = await seed_retry(runtime, clock)
        tasks = [spawn(runtime.first_send_once()), spawn(runtime.retry_once())]
        await asyncio.wait_for(asyncio.gather(*(event.wait() for event in entered.values())), 1)
        with monkeypatch.context() as patcher:
            def no_database() -> dict[str, Any]:
                """Fail if synchronous public status performs any SQLite query."""
                raise AssertionError("status must be cached")

            patcher.setattr(runtime._spool, "status", no_database)
            patcher.setattr(runtime._spool, "identity", no_database)
            assert all(runtime.status()["lanes"][name]["inflight_batches"] == 1 for name in ("first_send", "retry"))
            diagnostics = json.dumps(runtime.status())
            assert "synthetic-three-lanes" not in diagnostics and "content_bytes" not in diagnostics
        serial = runtime._serial
        stop = spawn(runtime.stop())
        await asyncio.sleep(0)
        stop.cancel()
        await asyncio.sleep(0)
        stop.cancel()
        with pytest.raises(asyncio.CancelledError):
            await stop
        assert all(task.done() for task in tasks)
        assert serial._closed and all(not thread.is_alive() for thread in serial._executor._threads)
        assert runtime._spool is None and runtime.transport._client is None
        assert not runtime.status()["settlement_pending"]
        with DurableSpool(Path(runtime._delivery.spool_path), now=lambda: clock.now) as spool:
            batches = spool.list_batches()
            assert len(batches) == 2 and all(batch["status"] == "pending" for batch in batches)
            assert sorted(batch["attempts"] for batch in batches) == [1, 2]
            assert spool.get_batch(seed["batch_id"])["content_bytes"] == seed["content_bytes"]
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        if stop is not None:
            await asyncio.gather(stop, return_exceptions=True)
        await runtime.stop()


@pytest.mark.parametrize("lane", ["first_send", "retry"])
@pytest.mark.parametrize("phase", ["claim", "http", "ack"])
async def test_repeated_lane_cancellation_preserves_claim_and_shutdown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lane: str, phase: str,
) -> None:
    """Cancellation at any ownership boundary leaves exact settlement responsibility."""
    clock = SimpleNamespace(now=1200.125)
    thread_entered, thread_release = threading.Event(), threading.Event()
    http_entered, http_release = asyncio.Event(), asyncio.Event()
    writes: list[bytes] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        """Optionally keep the actual HTTP attempt pending until caller cancellation."""
        if not request.url.path.endswith("/streams"):
            writes.append(bytes(request.content))
            if phase == "http":
                http_entered.set()
                await http_release.wait()
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    task: asyncio.Task[Any] | None = None
    try:
        await seal_at(runtime, clock, 1500)
        if lane == "retry":
            seed = await runtime._run_spool(lambda: runtime._spool.get_due(1500000))
            await runtime._run_spool(lambda: runtime._spool.record_attempt(
                seed["batch_id"], now_ms=1500000, next_retry_at_ms=1500000, error_code="timeout",
            ))
        method = "get_due" if phase == "claim" else "acknowledge"
        original = getattr(runtime._spool, method)

        def delayed(*args: Any, **kwargs: Any) -> Any:
            """Block after the real transaction commits, before executor cancellation returns."""
            result = original(*args, **kwargs)
            thread_entered.set()
            assert thread_release.wait(3)
            return result

        if phase != "http":
            monkeypatch.setattr(runtime._spool, method, delayed)
        task = spawn(getattr(runtime, lane + "_once")())
        if phase == "http":
            await asyncio.wait_for(http_entered.wait(), 1)
        else:
            for _ in range(200):
                if thread_entered.is_set():
                    break
                await asyncio.sleep(0.005)
            assert thread_entered.is_set()
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        thread_release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        serial = runtime._serial
        await runtime.stop()
        assert serial._closed and serial._executor._shutdown
        assert not runtime.status()["settlement_pending"]
        assert runtime._spool is None and runtime._serial is None
        with DurableSpool(Path(runtime._delivery.spool_path), now=lambda: clock.now) as reopened:
            saved = reopened.get_batch(f"{reopened.identity()['stream_id']}:0")
            assert saved["status"] == ("acked" if phase == "ack" else "pending")
            assert saved["attempts"] == (2 if lane == "retry" else 1)
            assert (saved["content_bytes"] is None) == (phase == "ack")
    finally:
        thread_release.set()
        http_release.set()
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        await runtime.stop()
