"""Historical HTTP-only holds recover through the normal retry worker, with no operator command."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from telemetry_exporter.v2_codec import PROTOCOL, canonical_bytes
from test_v2_held_recovery import attach_capabilities, capabilities, seed_held
from test_v2_runtime import FakeSource, ack, runtime_for


async def test_retry_worker_repairs_gaps_before_later_retries_across_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repair only the oldest missing batch, even while later work sees receiver backpressure."""
    clock = SimpleNamespace(now=1200.125)
    sent: list[tuple[int, bytes, str]] = []
    accepted: list[int] = []
    probes: list[float] = []

    def upload(request: httpx.Request) -> httpx.Response:
        """Emulate a saturated waiting area; the next expected sequence remains admissible."""
        envelope = json.loads(request.content)
        content = envelope["content"]
        seq = content["seq"]
        raw = canonical_bytes(content)
        digest = envelope["payload_sha256"]
        sent.append((seq, raw, digest))
        if seq != len(accepted):
            return httpx.Response(429, json={"protocol": PROTOCOL, "error": {"code": "waiting_capacity"}})
        accepted.append(seq)
        return httpx.Response(201, json=ack({**content, "payload_sha256": digest}))

    def probe(_: httpx.Request) -> httpx.Response:
        """Advertise a compatible receiver and count actual checks."""
        probes.append(clock.now)
        return httpx.Response(200, json=capabilities())

    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, upload)
    try:
        frozen = await seed_held(runtime, clock, legacy=True, count=2)
        clock.now += 300
        await runtime.seal_once()
        later = await runtime._run_spool(lambda: runtime._spool.get_due(int(clock.now * 1000)))
        assert later["seq"] == 2
        frozen.append(later)
        await runtime._run_spool(lambda: runtime._spool.record_attempt(
            later["batch_id"], now_ms=int(clock.now * 1000), next_retry_at_ms=int(clock.now * 1000),
            error_code="waiting_capacity", expected_attempt=later["attempts"],
            http_status=429, error_category="capacity",
        ))
        attach_capabilities(runtime, probe)
        await runtime.retry_once()
        assert accepted == [0]
        assert runtime.status()["delivery"]["earliest_blocking_seq"] == 1
        next_probe = runtime.status()["delivery"]["next_automatic_legacy_recovery_at_ms"]
        assert next_probe == int(clock.now * 1000) + 60_000
        await runtime.retry_once()
        assert accepted == [0] and [item[0] for item in sent] == [0, 2]
        assert len(probes) == 1
    finally:
        await runtime.stop()

    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, upload)
    attach_capabilities(runtime, probe)
    try:
        clock.now = next_probe / 1000 - 1
        await runtime.retry_once()
        assert accepted == [0] and len(probes) == 1
        clock.now = next_probe / 1000
        await runtime.retry_once()
        assert accepted == [0, 1]
        pending = await runtime._run_spool(lambda: runtime._spool.get_batch(frozen[2]["batch_id"]))
        clock.now = max(clock.now, pending["next_retry_at_ms"] / 1000)
        await runtime.retry_once()
        assert accepted == [0, 1, 2]
        assert len(probes) == 2
        assert runtime.status()["delivery"]["outbox_batches"] == 0
        for seq, raw, digest in sent:
            assert (raw, digest) == (frozen[seq]["content_bytes"], frozen[seq]["payload_sha256"])
    finally:
        await runtime.stop()


async def test_unknown_rejection_stops_the_head_without_recovering_later_legacy_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Actual HTTP-only rejection from the current receiver cannot reset a legacy probe budget."""
    clock = SimpleNamespace(now=1200.125)
    attempts: list[bytes] = []
    probes: list[httpx.Request] = []

    def reject(request: httpx.Request) -> httpx.Response:
        """Reject the original bytes without a trustworthy compatibility code."""
        attempts.append(canonical_bytes(json.loads(request.content)["content"]))
        return httpx.Response(422, json={"error": "private"})

    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, reject)
    originals = await seed_held(runtime, clock, legacy=True, count=2)
    attach_capabilities(runtime, lambda request: probes.append(request) or httpx.Response(200, json=capabilities()))
    try:
        await runtime.retry_once()
        clock.now += 7200
        await runtime.retry_once()
        assert attempts == [originals[0]["content_bytes"]]
        assert len(probes) == 1
        head, later = await runtime._run_spool(lambda: [runtime._spool.get_batch(x["batch_id"]) for x in originals])
        assert head["status"] == "held" and head["recovery_state"] == "stopped"
        assert later["status"] == "held" and later["recovery_attempts"] == 0
        assert runtime.status()["delivery"]["next_automatic_legacy_recovery_at_ms"] is None
    finally:
        await runtime.stop()


async def test_auto_requires_current_contract_and_honors_longer_retry_after(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Do not post to an older receiver; a transient capability refusal survives restart."""
    clock = SimpleNamespace(now=1200.125)
    sent: list[int] = []
    steps: list[float] = []

    def upload(request: httpx.Request) -> httpx.Response:
        """Return a receipt only after the upgraded capabilities have passed."""
        envelope = json.loads(request.content)
        content = envelope["content"]
        sent.append(content["seq"])
        return httpx.Response(201, json=ack({**content, "payload_sha256": envelope["payload_sha256"]}))

    def probe(_: httpx.Request) -> httpx.Response:
        """Model old capability, temporary throttling, then a compatible upgraded receiver."""
        steps.append(clock.now)
        if len(steps) == 2:
            return httpx.Response(429, json={}, headers={"Retry-After": "7200"})
        data: dict[str, Any] = capabilities()
        if len(steps) == 1:
            del data["error_contract"]
        return httpx.Response(200, json=data)

    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, upload)
    await seed_held(runtime, clock, legacy=True)
    attach_capabilities(runtime, probe)
    try:
        await runtime.retry_once()
        delivery = runtime.status()["delivery"]
        assert delivery["earliest_blocking_recovery_reason"] == "receiver_error_contract_required"
        assert not sent
        clock.now = delivery["next_automatic_legacy_recovery_at_ms"] / 1000
        await runtime.retry_once()
        next_probe = runtime.status()["delivery"]["next_automatic_legacy_recovery_at_ms"]
        assert next_probe == int(clock.now * 1000) + 7_200_000
        assert not sent
    finally:
        await runtime.stop()

    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, upload)
    attach_capabilities(runtime, probe)
    try:
        clock.now = next_probe / 1000 - 1
        await runtime.retry_once()
        assert len(steps) == 2 and not sent
        clock.now = next_probe / 1000
        await runtime.retry_once()
        assert len(steps) == 3 and sent == [0]
        assert runtime.status()["delivery"]["stored_batches"] == 1
    finally:
        await runtime.stop()
