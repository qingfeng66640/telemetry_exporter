"""HELD upgrades use durable bounded probes, immutable bytes and existing upload ownership."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable
from unittest.mock import AsyncMock

import httpx
import pytest

from src.kernel.concurrency import get_task_manager
from telemetry_exporter.config import TelemetryExporterConfig
from telemetry_exporter.hub import TelemetryHub
from telemetry_exporter.v2_codec import PROTOCOL, canonical_bytes, sha256_bytes
from telemetry_exporter.v2_heartbeat import DELIVERY_FIELDS
from telemetry_exporter.v2_recovery import recovery_delay_ms
from telemetry_exporter.v2_runtime import V2Runtime
from telemetry_exporter.v2_spool import DurableSpool
from telemetry_exporter.v2_transport import DeliveryError, check_http, safe_server_runtime
from test_v2_runtime import EPOCH, FakeSource, ack, runtime_for


@pytest.mark.parametrize("status,code,category,held,auth,fenced", [
    (422, "unsupported_protocol", "compatibility", True, False, False),
    (422, "unsupported_batch_capability", "compatibility", True, False, False),
    (422, "invalid_fields", "invalid_batch", True, False, False),
    (422, "secret-path-token", "unknown", True, False, False),
    (400, "secret-path-token", "unknown", True, False, False),
    (404, "secret-path-token", "unknown", True, False, False),
    (401, "unsupported_protocol", "auth", False, True, False),
    (403, "unsupported_protocol", "auth", False, True, False),
    (409, "writer_fenced", "fenced", True, False, True),
    (409, "server_fenced", "fenced", True, False, True),
    (409, "unsupported_protocol", "unknown", True, False, False),
    (410, "unsupported_protocol", "invalid_batch", True, False, False),
    (413, "unsupported_protocol", "invalid_batch", True, False, False),
    (408, "unsupported_protocol", "transient", False, False, False),
    (429, "unsupported_protocol", "capacity", False, False, False),
    (503, "unsupported_protocol", "transient", False, False, False),
])
def test_http_precedence_and_untrusted_category(
    status: int, code: str, category: str, held: bool, auth: bool, fenced: bool,
) -> None:
    """Remote categories cannot grant recovery, and unsafe codes/messages never survive."""
    response = httpx.Response(status, json={"protocol": PROTOCOL, "error": {
        "code": code, "category": "compatibility", "message": "secret-path-token",
    }}, headers={"Retry-After": "75"})
    with pytest.raises(DeliveryError) as caught:
        check_http(response, 100)
    error = caught.value
    assert (error.category, error.held, error.auth, error.fenced) == (category, held, auth, fenced)
    assert error.http_status == status
    assert "secret-path-token" not in repr(vars(error)) + str(error)
    assert error.compatibility is (category == "compatibility")
    if status in (408, 429, 503):
        assert error.retry_after_seconds == 75


@pytest.mark.parametrize("body", [
    {"protocol": "wrong", "error": {"code": "unsupported_protocol"}},
    {"protocol": PROTOCOL, "error": {"code": ["unsupported_protocol"]}},
    {"error": {"code": "unsupported_protocol"}},
    {"protocol": PROTOCOL, "error": {"code": "private" * 100000}},
])
def test_malformed_error_cannot_enable_recovery(body: dict[str, Any]) -> None:
    """Bounded malformed responses are conservative even when they resemble an upgrade code."""
    with pytest.raises(DeliveryError) as caught:
        check_http(httpx.Response(422, json=body), 100)
    assert caught.value.code == "http_422"
    assert caught.value.category == "unknown"
    assert not caught.value.compatibility


def capabilities() -> dict[str, Any]:
    """Advertise only the agreed test protocol extensions."""
    return {"protocol": PROTOCOL, "batch_features": ["log_counter_identity", "model_identity_extended"],
            "model_identity_max_chars": 65536, "error_contract": "delivery-errors/1"}


def attach_capabilities(runtime: V2Runtime, handler: Callable[[httpx.Request], Any]) -> None:
    """Keep all auxiliary traffic on a local fake HTTP boundary."""
    runtime.transport._auxiliary_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def seed_held(
    runtime: V2Runtime, clock: SimpleNamespace, *, legacy: bool = False, count: int = 1,
) -> list[dict[str, Any]]:
    """Use real claims/settlements; a None category exactly represents old http_422 metadata."""
    clock.now = 1200 + 300 * count
    await runtime.seal_once()
    batches = []
    for _ in range(count):
        batch = await runtime._run_spool(lambda: runtime._spool.get_due(int(clock.now * 1000)))
        await runtime._run_spool(lambda: runtime._spool.record_attempt(
            batch["batch_id"], now_ms=int(clock.now * 1000), next_retry_at_ms=int(clock.now * 1000),
            error_code="http_422" if legacy else "unsupported_batch_capability", held=True,
            expected_attempt=batch["attempts"], error_category=None if legacy else "compatibility",
            http_status=None if legacy else 422,
        ))
        batches.append(batch)
    return sorted(batches, key=lambda batch: batch["seq"])


async def test_declared_support_is_not_acceptance_and_backoff_survives_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated real compatibility refusals re-enter HELD despite fresh advertised features."""
    clock = SimpleNamespace(now=1200.125)
    writes: list[bytes] = []
    probes: list[str] = []

    def refused(request: httpx.Request) -> httpx.Response:
        """A proxy still rejects seq0 while capabilities claim support."""
        writes.append(request.content)
        return httpx.Response(422, json={"protocol": PROTOCOL, "error": {
            "code": "unsupported_batch_capability", "category": "compatibility", "message": "private",
        }})

    def supported(request: httpx.Request) -> httpx.Response:
        """Each call is a fresh network capability check, not a cache hit."""
        probes.append(request.url.path)
        return httpx.Response(200, json=capabilities())

    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, refused)
    attach_capabilities(runtime, supported)
    original = (await seed_held(runtime, clock))[0]
    assert (await runtime.recovery_once())["checked"] == 0
    clock.now += 60
    assert (await runtime.recovery_once())["scheduled"] == 1
    assert runtime.status()["delivery"]["stored_batches"] == 0
    await runtime.retry_once()
    status = runtime.status()["delivery"]
    assert status["held_batches"] == 1 and status["earliest_blocking_seq"] == 0
    next_at = status["next_recovery_at_ms"]
    assert next_at >= int(clock.now * 1000) + 120_000
    await runtime.stop()
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, refused)
    attach_capabilities(runtime, supported)
    try:
        for _ in range(5):
            assert (await runtime.recovery_once())["checked"] == 0
            assert (await runtime.recover_held())["checked"] == 0
        assert len(probes) == len(writes) == 1
        clock.now = next_at / 1000
        assert (await runtime.recovery_once())["scheduled"] == 1
        await runtime.retry_once()
        assert len(probes) == len(writes) == 2 and writes[0] == writes[1]
        batch = await runtime._run_spool(lambda: runtime._spool.get_batch(original["batch_id"]))
        assert batch["content_bytes"] == original["content_bytes"]
        assert batch["recovery_attempts"] == 2
        assert runtime.status()["delivery"]["next_recovery_at_ms"] >= int(clock.now * 1000) + 240_000
    finally:
        await runtime.stop()


async def test_legacy_entry_is_bounded_and_unknown_second_422_is_terminal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An operator schedules only eligible legacy rows; new unknown 422 cannot loop via that entrance."""
    clock = SimpleNamespace(now=1200.125)
    probes = []
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock,
                                lambda _: httpx.Response(422, json={"error": "private"}))
    attach_capabilities(runtime, lambda request: probes.append(request) or httpx.Response(200, json=capabilities()))
    original = (await seed_held(runtime, clock, legacy=True, count=2))[0]
    try:
        assert (await runtime.recovery_once())["checked"] == 0
        summary = await runtime.recover_held(limit=1)
        assert (summary["checked"], summary["scheduled"], summary["still_held"]) == (1, 1, 1)
        assert len(probes) == 1
        assert (await runtime.recover_held())["checked"] == 0
        await runtime.retry_once()
        first = await runtime._run_spool(lambda: runtime._spool.get_batch(original["batch_id"]))
        assert first["status"] == "held" and first["recovery_state"] == "stopped"
        assert first["content_bytes"] == original["content_bytes"]
        clock.now += 60
        assert (await runtime.recover_held(limit=1))["scheduled"] == 1
        await runtime.retry_once()
        clock.now += 3600
        assert (await runtime.recover_held())["checked"] == 0
        assert len(probes) == 2
    finally:
        await runtime.stop()


@pytest.mark.parametrize("status,code", [(410, "unsupported_protocol"), (413, "unsupported_protocol"),
    (422, "invalid_fields"), (422, "unknown"), (409, "writer_fenced"), (401, "unsupported_protocol"),
    (403, "unsupported_protocol")])
async def test_real_permanent_auth_and_fencing_never_unfreeze(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int, code: str,
) -> None:
    """Only actual compatibility batch errors create an automatic recovery registration."""
    clock = SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, lambda _: httpx.Response(
        status, json={"protocol": PROTOCOL, "error": {"code": code, "category": "compatibility"}},
    ))
    probes = []
    attach_capabilities(runtime, lambda request: probes.append(request) or httpx.Response(200, json=capabilities()))
    try:
        clock.now = 1500
        await runtime.seal_once()
        await runtime.first_send_once()
        clock.now += 3600
        assert (await runtime.recovery_once())["scheduled"] == 0
        assert (await runtime.recover_held())["scheduled"] == 0
        assert not probes
        assert runtime.status()["delivery"]["stored_batches"] == 0
    finally:
        await runtime.stop()


@pytest.mark.parametrize("damage", ["hash", "schema", "identity"])
async def test_legacy_local_validation_stops_before_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, damage: str,
) -> None:
    """Recovery validates bounded bytes/hash/full protocol identity rather than trusting metadata alone."""
    clock = SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock)
    batch = (await seed_held(runtime, clock, legacy=True))[0]
    probes = []
    attach_capabilities(runtime, lambda request: probes.append(request) or httpx.Response(200, json=capabilities()))
    try:
        def corrupt() -> None:
            """Change only the isolated test database to model broken historical storage."""
            content = json.loads(batch["content_bytes"])
            if damage == "schema":
                content["payload"]["semantic"] = "invalid"
            elif damage == "identity":
                content["source_epoch"] = EPOCH
            raw = canonical_bytes(content)
            digest = "f" * 64 if damage == "hash" else sha256_bytes(raw)
            runtime._spool._db.execute("UPDATE batches SET content=?,content_size=?,payload_sha256=? WHERE seq=0",
                                       (raw, len(raw), digest))
        await runtime._run_spool(corrupt)
        result = await runtime.recover_held()
        assert result["still_held"] == 1 and result["reasons"] == {"local_batch_invalid": 1}
        clock.now += 3600
        assert (await runtime.recover_held())["checked"] == 0
        assert not probes
    finally:
        await runtime.stop()


async def test_probe_reservation_survives_cancellation_and_blocks_manual_storm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Network cancellation/restart keeps both the global and row cooldown committed."""
    clock = SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock)
    await seed_held(runtime, clock, legacy=True, count=2)
    entered = asyncio.Event()

    async def blocked(_: httpx.Request) -> httpx.Response:
        """Cancel exactly after the durable reservation and before capabilities complete."""
        entered.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    attach_capabilities(runtime, blocked)
    task = get_task_manager().create_task(runtime.recover_held(1), name="test_recover_cancel").task
    await entered.wait()
    assert (await runtime.recover_held(1))["reasons"] == {"recovery_busy": 1}
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await runtime.stop()
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock)
    probes = []
    attach_capabilities(runtime, lambda request: probes.append(request) or httpx.Response(200, json=capabilities()))
    try:
        assert (await runtime.recover_held())["checked"] == 0
        assert not probes
        clock.now += 60
        assert (await runtime.recover_held(1))["scheduled"] == 1
    finally:
        await runtime.stop()


async def test_missing_epoch_feature_is_held_without_upload_and_later_ack_is_not_applied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Feature checks prevent repeated uploads to old servers; recovery retains the exact bytes."""
    clock = SimpleNamespace(now=1200.125)
    writes = []
    supported = False

    def data(request: httpx.Request) -> httpx.Response:
        """ACK durable storage only, without claiming projector progress."""
        writes.append(request.content)
        body = json.loads(request.content)
        return httpx.Response(201, json=ack({**body["content"], "payload_sha256": body["payload_sha256"]}))

    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, data)
    attach_capabilities(runtime, lambda _: httpx.Response(200, json=capabilities() if supported else {"protocol": PROTOCOL}))
    try:
        await runtime._run_spool(lambda: runtime._spool.observe_prefix(
            [], 3, observed_at_ms=1200125, snapshot_metrics={"logs": {"data": {
                "counter_epoch": EPOCH, "counter_started_at": "1200.125", "total": 0,
            }}},
        ))
        clock.now = 1500
        await runtime.seal_once()
        await runtime.first_send_once()
        assert not writes and runtime.status()["delivery"]["held_batches"] == 1
        supported = True
        clock.now += 60
        assert (await runtime.recovery_once())["scheduled"] == 1
        await runtime.retry_once()
        status = runtime.status()["delivery"]
        assert len(writes) == 1 and status["stored_batches"] == 1
        assert status["applied_batches"] == 0 and status["last_observed_applied_through_seq"] == -1
        assert status["applied_watermark_freshness"] == "unknown"
        assert "next_recovery_at_ms" not in DELIVERY_FIELDS
    finally:
        await runtime.stop()


@pytest.mark.parametrize("case", ["capability_404", "upload_retry_after"])
async def test_capability_failure_and_write_retry_after_preserve_frozen_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str,
) -> None:
    """Preflight 404 is retryable, while a compatible write refusal paces later capability probes."""
    clock = SimpleNamespace(now=1200.125)
    available = False
    probes: list[float] = []
    writes: list[bytes] = []

    def get_capabilities(_: httpx.Request) -> httpx.Response:
        """Model a missing discovery route or a working discovery on an incompatible writer."""
        probes.append(clock.now)
        if case == "capability_404" and not available:
            return httpx.Response(404, json={}, headers={"Retry-After": "7200"})
        return httpx.Response(200, json=capabilities())

    def upload(request: httpx.Request) -> httpx.Response:
        """Require unchanged bytes on recovery and use a two-hour compatibility delay."""
        body = json.loads(request.content)
        writes.append(canonical_bytes(body["content"]))
        if case == "upload_retry_after" and not available:
            return httpx.Response(422, headers={"Retry-After": "7200"}, json={
                "protocol": PROTOCOL, "error": {"code": "unsupported_batch_capability"},
            })
        return httpx.Response(201, json=ack({**body["content"], "payload_sha256": body["payload_sha256"]}))

    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, upload)
    attach_capabilities(runtime, get_capabilities)
    try:
        await runtime._run_spool(lambda: runtime._spool.observe_prefix(
            [], 3, observed_at_ms=1200125, snapshot_metrics={"logs": {"data": {
                "counter_epoch": EPOCH, "counter_started_at": "1200.125", "total": 0,
            }}},
        ))
        clock.now = 1500
        await runtime.seal_once()
        batch_id = f"{runtime._identity['stream_id']}:0"
        frozen = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
        await runtime.first_send_once()
        refused = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
        assert probes == [1500]
        assert refused["payload_sha256"] == frozen["payload_sha256"]
        if case == "capability_404":
            assert refused["status"] == "pending" and not writes
            assert refused["error_code"] == "http_404" and refused["http_status"] == 404
            assert refused["next_retry_at_ms"] == 8_700_000
            clock.now = 8699.999
            await runtime.retry_once()
            assert probes == [1500] and not writes
            clock.now = 8700
        else:
            assert refused["status"] == "held" and writes == [frozen["content_bytes"]]
            assert refused["next_retry_at_ms"] == refused["next_recovery_at_ms"] == 8_700_000
            for t in (1560, 8699.999):
                clock.now = t
                await runtime.retry_once()
                assert probes == [1500] and len(writes) == 1
            clock.now = 8700
        available = True
        await runtime.retry_once()
        await runtime.retry_once()
        assert runtime.status()["delivery"]["stored_batches"] == 1
        assert probes == [1500, clock.now]
        assert writes == [frozen["content_bytes"]] * (2 if case == "upload_retry_after" else 1)
    finally:
        await runtime.stop()


def remove_recovery_schema(connection: sqlite3.Connection) -> None:
    """Recreate a true schema-4 fixture, including its original metadata byte budget."""
    connection.execute("DROP INDEX batches_recovery")
    connection.execute("DROP INDEX batches_legacy_held")
    for column in ("error_category", "http_status", "recovery_kind", "recovery_state",
                   "recovery_attempts", "next_recovery_at_ms", "recovery_reason"):
        connection.execute("ALTER TABLE batches DROP COLUMN " + column)
    connection.execute("ALTER TABLE state DROP COLUMN recovery_gate_at_ms")
    connection.execute("ALTER TABLE state DROP COLUMN last_failure")
    connection.execute("UPDATE batches SET logical_bytes=logical_bytes-384")
    connection.execute("PRAGMA user_version=4")


def test_schema_four_and_recovery_cas_preserve_frozen_bytes(tmp_path: Path) -> None:
    """Migration touches metadata only; stale recovery tickets cannot undo ACK or a new claim."""
    clock = SimpleNamespace(now=1200.125)
    path = tmp_path / "migration.sqlite"
    with DurableSpool(path, now=lambda: clock.now) as spool:
        spool.bootstrap(0, 1200125)
        clock.now = 1500
        spool.seal_due(1500000)
        batch = spool.get_due(1500000)
        spool.record_attempt(batch["batch_id"], now_ms=1500000, next_retry_at_ms=1500000,
                             error_code="http_422", held=True)
        identity = spool.identity()
        remove_recovery_schema(spool._db)
    with DurableSpool(path, now=lambda: clock.now) as spool:
        assert spool._db.execute("PRAGMA user_version").fetchone()[0] == 5
        assert spool.identity() == identity
        assert spool.get_batch(batch["batch_id"])["content_bytes"] == batch["content_bytes"]
        ticket = spool.reserve_recovery(1500000, legacy=True)[0]
        assert spool.recovery_requirements(ticket) == {}
        assert spool.finish_recovery(ticket, 1500000, schedule=True)
        claimed = spool.get_due(1500000, lane="retry")
        assert claimed["content_bytes"] == batch["content_bytes"]
        assert not spool.finish_recovery(ticket, 1500000, terminal=True)
        spool.record_attempt(batch["batch_id"], now_ms=1500000, next_retry_at_ms=1500000,
                             error_code="old_attempt", held=True, expected_attempt=batch["attempts"])
        assert spool.get_batch(batch["batch_id"])["status"] == "inflight"
        assert spool.acknowledge(ack(claimed))
        assert not spool.finish_recovery(ticket, 1500000, schedule=True)
        assert spool.get_batch(batch["batch_id"])["status"] == "acked"


def test_runtime_projection_and_delay_bounds() -> None:
    """Only the exact safe runtime identity is exposed, and backoff has floor and cap."""
    value = {"instance_id": EPOCH, "started_at_ms": 1000, "build_fingerprint": "a" * 64,
             "product_version": "1.0.0", "path": "secret-path"}
    assert "secret" not in json.dumps(safe_server_runtime(value))
    assert safe_server_runtime({**value, "instance_id": "secret"}) is None
    assert safe_server_runtime({**value, "started_at_ms": True}) is None
    assert recovery_delay_ms(0) == 60_000
    assert recovery_delay_ms(999) == 3_600_000


async def test_hub_recovery_limit_and_delegation() -> None:
    """A stopped hub does not open a database; live calls retain the requested bounded limit."""
    hub = TelemetryHub(TelemetryExporterConfig())
    assert (await hub.recover_v2_held())["reasons"] == {"not_running": 1}
    for invalid in (0, 51, True, "1"):
        with pytest.raises(ValueError):
            await hub.recover_v2_held(invalid)
    fake = SimpleNamespace(recover_held=AsyncMock(return_value={"checked": 1}))
    hub._v2_runtime = fake
    assert await hub.recover_v2_held(1) == {"checked": 1}
    fake.recover_held.assert_awaited_once_with(1)
