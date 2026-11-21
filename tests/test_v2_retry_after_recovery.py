"""Retry-After survives oversized error bodies and durable HELD recovery restarts."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from telemetry_exporter.v2_codec import PROTOCOL
from telemetry_exporter.v2_spool import DurableSpool
from telemetry_exporter.v2_transport import DeliveryError
from test_v2_held_recovery import attach_capabilities, capabilities, seed_held
from test_v2_runtime import FakeSource, ack, empty_batch, runtime_for, transport_for


@pytest.mark.parametrize("status", [429, 503])
async def test_oversize_error_keeps_retry_after(status: int) -> None:
    """Reject the body at 64 KiB without discarding the server's safe retry deadline."""
    marker = "private-test-error-marker"
    transport = await transport_for(lambda _: httpx.Response(status, json={
        "protocol": PROTOCOL, "error": {"code": "unsupported_protocol", "category": "compatibility",
                                         "message": marker * 4000},
    }, headers={"Retry-After": "900", "X-Private-Test": marker}))
    try:
        with pytest.raises(DeliveryError) as caught:
            await transport.upload(empty_batch())
        error = caught.value
        assert error.http_status == status
        assert error.retry_after_seconds == 900
        assert error.code == f"http_{status}" and not error.compatibility
        assert marker not in repr(vars(error)) + str(error) + json.dumps(transport.status())
    finally:
        await transport.close()


@pytest.mark.parametrize("status", [200, 422, 429, 503])
async def test_oversize_response_stops_reading_at_existing_limit(status: int) -> None:
    """Header preservation must not permit larger bodies, extra reads or a false durable ACK."""
    chunks_read = []

    class LargeBody(httpx.AsyncByteStream):
        """A bounded prefix followed by data that must never be consumed."""

        async def __aiter__(self) -> AsyncIterator[bytes]:
            """The first oversized prefix alone must terminate response processing."""
            chunks_read.append(1)
            yield b"x" * (64 * 1024 + 1)
            chunks_read.append(2)
            yield b"unread-private-test-body"

    transport = await transport_for(lambda _: httpx.Response(status, stream=LargeBody(), headers={
        "Content-Type": "application/json", "Retry-After": "900",
    }))
    try:
        with pytest.raises(DeliveryError) as caught:
            await transport.upload(empty_batch())
        assert chunks_read == [1]
        assert caught.value.code == ("invalid_response" if status == 200 else f"http_{status}")
        assert not caught.value.compatibility
    finally:
        await transport.close()


def test_server_recovery_floor_is_atomic_monotonic_and_does_not_reopen_acked_ticket(tmp_path: Path) -> None:
    """A shared Retry-After updates only waiting ticket generations and never shortens cooldown."""
    with DurableSpool(tmp_path / "retry-floor.sqlite", now=lambda: 1800) as spool:
        spool.bootstrap(0, 1200000)
        spool.seal_due(1800000)
        originals = {}
        for _ in range(2):
            batch = spool.get_due(1800000)
            originals[batch["batch_id"]] = batch["content_bytes"]
            spool.record_attempt(batch["batch_id"], now_ms=1800000, next_retry_at_ms=1800000,
                                 error_code="unsupported_protocol", error_category="compatibility", held=True)
        tickets = spool.reserve_recovery(1860000, limit=2)
        assert len(tickets) == 2
        assert spool.acknowledge(ack(tickets[0]))
        spool.defer_recovery(tickets, 2760000)
        spool.defer_recovery(tickets, 1960000)
        assert spool._state()["recovery_gate_at_ms"] == 2760000
        settled = spool.get_batch(tickets[0]["batch_id"])
        assert settled["status"] == "acked" and settled["next_recovery_at_ms"] is None
        waiting = spool.get_batch(tickets[1]["batch_id"])
        assert waiting["next_recovery_at_ms"] == 2760000
        assert waiting["content_bytes"] == originals[waiting["batch_id"]]
        with pytest.raises(KeyError):
            spool.defer_recovery([{}], 9999999)
        assert spool._state()["recovery_gate_at_ms"] == 2760000
        for invalid in ([], tickets * 26):
            with pytest.raises(ValueError, match="recovery_limit"):
                spool.defer_recovery(invalid, 9999999)
        with pytest.raises(ValueError, match="not_before_ms"):
            spool.defer_recovery(tickets, -1)


async def test_recovery_summary_counts_all_held_beyond_limit_cooldown_and_ineligible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """still_held is the cached total, not just failed inspections in this bounded invocation."""
    clock = SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock)
    await seed_held(runtime, clock, legacy=True, count=4)
    clock.now += 300
    await runtime.seal_once()
    invalid = await runtime._run_spool(lambda: runtime._spool.get_due(int(clock.now * 1000)))
    await runtime._run_spool(lambda: runtime._spool.record_attempt(
        invalid["batch_id"], now_ms=int(clock.now * 1000), next_retry_at_ms=int(clock.now * 1000),
        error_code="invalid_fields", error_category="invalid_batch", held=True, http_status=422,
    ))
    attach_capabilities(runtime, lambda _: httpx.Response(200, json=capabilities()))
    try:
        result = await runtime.recover_held(limit=2)
        assert (result["checked"], result["scheduled"], result["still_held"]) == (2, 2, 3)
        queries: list[str] = []
        await runtime._run_spool(lambda: runtime._spool._db.set_trace_callback(queries.append))
        result = await runtime.recover_held(limit=2)
        assert result["checked"] == 0 and result["still_held"] == 3
        assert not any("select content from batches" in query.lower()
                       or "select * from batches" in query.lower() for query in queries)
        await runtime._run_spool(lambda: runtime._spool._db.set_trace_callback(None))
        clock.now += 60
        result = await runtime.recover_held(limit=2)
        assert (result["checked"], result["scheduled"], result["still_held"]) == (2, 2, 1)
        clock.now += 60
        result = await runtime.recover_held()
        assert (result["checked"], result["scheduled"], result["still_held"]) == (0, 0, 1)
        result = await runtime.recovery_once()
        assert result["checked"] == 0 and result["still_held"] == 1
    finally:
        await runtime.stop()


@pytest.mark.parametrize("status", [429, 503])
@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("retry_seconds", [900, 7200])
async def test_recovery_capabilities_honors_retry_after(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int, legacy: bool, retry_seconds: int,
) -> None:
    """Fresh capability refusal delays all recovery entrances, tickets and restarts without payload mutation."""
    clock = SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock)
    batches = await seed_held(runtime, clock, legacy=legacy, count=3)
    # Seed an eligible batch for the other entrance, proving the global gate matters too.
    clock.now += 300
    await runtime.seal_once()
    other = await runtime._run_spool(lambda: runtime._spool.get_due(int(clock.now * 1000)))
    await runtime._run_spool(lambda: runtime._spool.record_attempt(
        other["batch_id"], now_ms=int(clock.now * 1000), next_retry_at_ms=int(clock.now * 1000),
        error_code="unsupported_batch_capability" if legacy else "http_422", held=True,
        expected_attempt=other["attempts"], error_category="compatibility" if legacy else None,
        http_status=422 if legacy else None,
    ))
    batches.append(other)
    calls: list[float] = []
    throttled = True

    def capability(_: httpx.Request) -> httpx.Response:
        """One isolated HTTP response supplies a longer deadline than local probe backoff."""
        calls.append(clock.now)
        if throttled:
            return httpx.Response(status, json={}, headers={"Retry-After": str(retry_seconds)})
        return httpx.Response(200, json=capabilities())

    attach_capabilities(runtime, capability)
    clock.now += 60
    attempted_at = clock.now
    expected_deadline = int((attempted_at + retry_seconds) * 1000)
    try:
        result = await runtime.recover_held(limit=2) if legacy else await runtime.recovery_once()
        assert result["checked"] == (2 if legacy else 1) and result["scheduled"] == 0
        assert result["next_recovery_at_ms"] >= expected_deadline
        rows = await runtime._run_spool(lambda: [runtime._spool.get_batch(batch["batch_id"]) for batch in batches])
        checked = [row for row in rows if row["recovery_attempts"] > 0]
        assert len(checked) == result["checked"]
        assert all(row["next_recovery_at_ms"] >= expected_deadline for row in checked)
        gate = await runtime._run_spool(lambda: runtime._spool._state()["recovery_gate_at_ms"])
        assert gate >= expected_deadline
        clock.now += 60
        assert (await runtime.recovery_once())["checked"] == 0
        assert (await runtime.recover_held())["checked"] == 0
        assert len(calls) == 1
    finally:
        await runtime.stop()
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock)
    attach_capabilities(runtime, capability)
    try:
        for elapsed in (60, retry_seconds - 1, retry_seconds - 0.001):
            clock.now = attempted_at + elapsed
            assert (await runtime.recovery_once())["checked"] == 0
            assert (await runtime.recover_held())["checked"] == 0
        assert len(calls) == 1
        assert runtime.status()["delivery"]["next_recovery_at_ms"] >= expected_deadline
        throttled = False
        clock.now = expected_deadline / 1000
        result = await runtime.recover_held(limit=2) if legacy else await runtime.recovery_once()
        assert result["scheduled"] == (2 if legacy else 1)
        assert len(calls) == 2
        for original in batches:
            current = await runtime._run_spool(lambda: runtime._spool.get_batch(original["batch_id"]))
            assert current["content_bytes"] == original["content_bytes"]
            assert current["payload_sha256"] == original["payload_sha256"]
        assert runtime.status()["delivery"]["stored_batches"] == 0
    finally:
        await runtime.stop()
