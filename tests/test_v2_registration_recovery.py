"""Registration compatibility recovery persists before HTTP and never bypasses permanent pauses."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from src.kernel.concurrency import get_task_manager
from telemetry_exporter.v2_codec import PROTOCOL
from telemetry_exporter.v2_spool import DurableSpool
from test_v2_three_lanes import reply, runtime_for_lanes, seal_at

REGISTRATION_COLUMNS = (
    "registration_state", "registration_attempts", "registration_next_retry_at_ms",
    "registration_error_code", "registration_error_category", "registration_http_status",
)


@pytest.mark.parametrize("status", [400, 422, 426])
@pytest.mark.parametrize("code", ["unsupported_protocol", "unsupported_batch_capability"])
async def test_registration_compatibility_retries_same_identity_and_persists_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int, code: str,
) -> None:
    """Real SQLite state reserves before HTTP, survives boot, and honors a longer Retry-After."""
    clock = SimpleNamespace(now=1200.125)
    upgraded = False
    registrations: list[dict[str, Any]] = []
    writes: list[bytes] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        """Inspect the actual durable control-plane reservation at the network boundary."""
        if request.url.path.endswith("/streams"):
            current = await runtime._run_spool(lambda: runtime._spool._registration_metadata(runtime._spool._state()))
            assert current["state"] == "checking"
            assert current["attempts"] == len(registrations) + 1
            assert current["next_retry_at_ms"] >= int(clock.now * 1000) + 60_000
            registrations.append(json.loads(request.content))
            if not upgraded:
                return httpx.Response(status, json={"protocol": PROTOCOL, "error": {
                    "code": code, "category": "compatibility", "message": "private-test-registration",
                }}, headers={"Retry-After": "900"})
        else:
            writes.append(request.content)
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    await seal_at(runtime, clock, 1500)
    identity = dict(runtime._identity)
    original = await runtime._run_spool(lambda: runtime._spool.get_batch(f"{identity['stream_id']}:0"))
    try:
        await asyncio.gather(runtime.first_send_once(), runtime.retry_once())
        assert len(registrations) == 1 and writes == []
        registration = runtime.status()["delivery"]["registration"]
        assert registration["state"] == "compatibility" and registration["attempts"] == 1
        assert registration["next_retry_at_ms"] >= 2400000
        assert not runtime._registration_held
        clock.now = 2400
        await runtime.first_send_once()
        assert len(registrations) == 2 and registrations[0] == registrations[1]
        deadline = runtime.status()["delivery"]["registration"]["next_retry_at_ms"]
        assert deadline >= 3300000
        assert "private-test-registration" not in json.dumps(runtime.status())
    finally:
        await runtime.stop()
    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    try:
        assert runtime._identity == identity
        assert runtime.status()["delivery"]["registration"]["attempts"] == 2
        clock.now = deadline / 1000 - 0.001
        assert runtime.resume_credentials()
        await runtime.first_send_once()
        await runtime.retry_once()
        assert (await runtime.recover_held())["scheduled"] == 0
        assert len(registrations) == 2 and writes == []
        upgraded = True
        clock.now = deadline / 1000
        await runtime.first_send_once()
        assert len(registrations) == 3 and len(writes) == 1
        assert registrations[2]["writer_id"] != registrations[1]["writer_id"]
        for key in ("stream_id", "source_epoch", "anchor", "owner_token"):
            assert registrations[2][key] == registrations[0][key]
        assert original["content_bytes"] in writes[0]
        assert runtime.status()["delivery"]["registration"]["state"] == "ready"
        assert runtime.status()["delivery"]["registration"]["attempts"] == 0
        assert runtime.status()["delivery"]["stored_batches"] == 1
    finally:
        await runtime.stop()


@pytest.mark.parametrize("status,code,expected", [
    (401, "unsupported_protocol", "auth"), (403, "unsupported_protocol", "auth"),
    (409, "writer_fenced", "fenced"), (409, "server_fenced", "fenced"),
    (410, "unsupported_protocol", "held"), (413, "unsupported_protocol", "held"),
    (418, "unsupported_protocol", "held"), (422, "invalid_fields", "held"),
    (422, "private_test_unknown", "held"),
])
async def test_registration_noncompatibility_does_not_unlock_after_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int, code: str, expected: str,
) -> None:
    """Auth requires explicit retry; permanent unknown/schema failures and fencing remain stopped."""
    clock = SimpleNamespace(now=1200.125)
    calls = []
    allowed = False

    async def handler(request: httpx.Request) -> httpx.Response:
        """Return one refused registration, then accept only if the correct control path permits it."""
        calls.append(request.url.path)
        if not allowed:
            return httpx.Response(status, json={"protocol": PROTOCOL, "error": {
                "code": code, "category": "compatibility", "message": "private-test-message",
            }})
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    await seal_at(runtime, clock, 1500)
    await runtime.first_send_once()
    assert runtime.status()["delivery"]["registration"]["state"] == expected
    await runtime.stop()
    clock.now += 86400
    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    try:
        allowed = True
        await runtime.first_send_once()
        await runtime.retry_once()
        assert (await runtime.recovery_once())["scheduled"] == 0
        assert (await runtime.recover_held())["scheduled"] == 0
        assert len(calls) == 1
        resumed = runtime.resume_credentials()
        assert resumed is (expected != "fenced")
        await runtime.first_send_once()
        assert len(calls) == (3 if expected == "auth" else 1)
        assert "private" not in json.dumps(runtime.status())
    finally:
        await runtime.stop()


async def test_registration_cancelled_in_http_retains_preflight_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancellation after request dispatch cannot turn restart into immediate re-registration."""
    clock = SimpleNamespace(now=1200.125)
    entered = asyncio.Event()
    calls = []
    blocked = True

    async def handler(request: httpx.Request) -> httpx.Response:
        """Cancel precisely while registration is outstanding, before any outcome is known."""
        calls.append(request.url.path)
        if blocked:
            entered.set()
            await asyncio.Event().wait()
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    await seal_at(runtime, clock, 1500)
    task = get_task_manager().create_task(runtime.first_send_once(), name="test_registration_cancel").task
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    deadline = runtime.status()["delivery"]["registration"]["next_retry_at_ms"]
    assert deadline >= 1560000
    await runtime.stop()
    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    try:
        blocked = False
        await runtime.first_send_once()
        assert len(calls) == 1
        clock.now = deadline / 1000
        await runtime.first_send_once()
        assert len(calls) == 3
        assert runtime.status()["delivery"]["stored_batches"] == 1
    finally:
        await runtime.stop()


@pytest.mark.parametrize("compatibility", [False, True])
async def test_registration_result_write_failure_retains_settlement_without_resending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, compatibility: bool,
) -> None:
    """A successful registration or known refusal is retried locally before any new network work."""
    clock = SimpleNamespace(now=1200.125)
    calls = []

    async def handler(request: httpx.Request) -> httpx.Response:
        """Supply a definitive remote outcome while the next local metadata commit fails once."""
        calls.append(request.url.path)
        if compatibility:
            return httpx.Response(422, json={"protocol": PROTOCOL, "error": {"code": "unsupported_protocol"}})
        return reply(request)

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, handler)
    await seal_at(runtime, clock, 1500)
    original = runtime._spool.finish_registration
    failures = 1

    def fail_once(*args: Any, **kwargs: Any) -> None:
        """Inject only a local test transaction failure, never patch framework behavior."""
        nonlocal failures
        if failures:
            failures -= 1
            raise sqlite3.OperationalError("test_registration_write_failure")
        original(*args, **kwargs)

    monkeypatch.setattr(runtime._spool, "finish_registration", fail_once)
    try:
        with pytest.raises(sqlite3.OperationalError):
            await runtime.first_send_once()
        assert runtime._registration_settlement is not None
        await runtime.first_send_once()
        assert runtime._registration_settlement is None
        assert calls.count("/ingest/v2/streams") == 1
        assert runtime.status()["delivery"]["registration"]["state"] == ("compatibility" if compatibility else "ready")
    finally:
        await runtime.stop()


@pytest.mark.parametrize("status,code,outcome", [
    (403, "invalid_fields", "auth"),
    (409, "writer_fenced", "fenced"),
    (422, "unsupported_protocol", "compatibility"),
])
async def test_retirement_retains_ownership_until_known_registration_result_is_durable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int, code: str, outcome: str,
) -> None:
    """Persist the known pause/deadline before allowing a different boot to open the spool."""
    from telemetry_exporter.v2_spool import SpoolOwnershipError

    clock = SimpleNamespace(now=1200.125)
    calls: list[str] = []

    def reject(request: httpx.Request) -> httpx.Response:
        """Supply a definite result before the injected local failure."""
        calls.append(request.url.path)
        return httpx.Response(status, json={"protocol": PROTOCOL, "error": {"code": code}},
                              headers={"Retry-After": "7200"})

    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, reject)
    await seal_at(runtime, clock, 1500)
    spool = runtime._spool
    path = spool.path
    original = spool.finish_registration

    def fail_write(*args: Any, **kwargs: Any) -> None:
        """Keep registration result writes unavailable until the test releases the fault."""
        raise sqlite3.OperationalError("registration_storage_unavailable")

    try:
        monkeypatch.setattr(spool, "finish_registration", fail_write)
        with pytest.raises(sqlite3.OperationalError):
            await runtime.first_send_once()
        with pytest.raises(sqlite3.OperationalError):
            await runtime.release_for_restart()
        assert runtime._spool is spool and runtime._registration_settlement["outcome"] == outcome
        with pytest.raises(SpoolOwnershipError):
            DurableSpool(path, now=lambda: clock.now)
        assert calls == ["/ingest/v2/streams"]
    finally:
        monkeypatch.setattr(spool, "finish_registration", original)
        await runtime.release_for_restart()

    clock.now += 61
    runtime = await runtime_for_lanes(tmp_path, monkeypatch, clock, reject)
    try:
        await runtime.first_send_once()
        assert calls == ["/ingest/v2/streams"]
        state = runtime.status()["delivery"]["registration"]
        assert state["state"] == outcome
        if outcome == "compatibility":
            assert state["next_retry_at_ms"] == 8_700_000
    finally:
        await runtime.stop()


def test_early_schema_five_adds_registration_metadata_without_changing_batches(tmp_path: Path) -> None:
    """Earlier schema-5 candidates upgrade atomically without touching identity or frozen content."""
    path = tmp_path / "earlier-five.sqlite"
    with DurableSpool(path, now=lambda: 1500) as spool:
        spool.bootstrap(0, 1200000)
        spool.seal_due(1500000)
        identity = spool.identity()
        original = spool.get_batch(f"{identity['stream_id']}:0")
        budget = spool.status()["logical_bytes"]
        for column in REGISTRATION_COLUMNS:
            spool._db.execute("ALTER TABLE state DROP COLUMN " + column)
        assert spool._db.execute("PRAGMA user_version").fetchone()[0] == 5
    with DurableSpool(path, now=lambda: 1500) as spool:
        assert spool.identity() == identity
        assert spool.get_batch(original["batch_id"])["content_bytes"] == original["content_bytes"]
        assert spool.status()["logical_bytes"] == budget
        assert spool.status()["registration"]["state"] == "ready"
        attempt = spool.reserve_registration(1500000)
        assert attempt == 1
        spool.finish_registration(attempt, outcome="compatibility", next_retry_at_ms=2400000,
                                  error_code="unsupported_protocol", error_category="compatibility", http_status=422)
    with DurableSpool(path, now=lambda: 1500) as spool:
        assert spool.reserve_registration(1500000) is None
        assert spool.status()["registration"]["next_retry_at_ms"] == 2400000
        assert spool.get_batch(original["batch_id"])["content_bytes"] == original["content_bytes"]
