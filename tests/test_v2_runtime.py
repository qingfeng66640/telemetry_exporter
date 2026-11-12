"""Reliable v2 transport/runtime tests; HTTP is fake and SQLite uses pytest basetemp."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable
from unittest.mock import AsyncMock

import httpx
import pytest

from src.kernel.concurrency import get_task_manager
from telemetry_exporter.config import TelemetryExporterConfig
from telemetry_exporter.hub import TelemetryHub
from telemetry_exporter.v2_codec import PROTOCOL, canonical_bytes, make_content
from telemetry_exporter.v2_runtime import SerialSpoolExecutor, V2Runtime
from telemetry_exporter.v2_source import SourcePage, SourceResetError, record_from_source
from telemetry_exporter.v2_transport import (
    DeliveryError, V2Transport, parse_retry_after, retry_delay, server_base,
)

STREAM = "11111111-1111-4111-8111-111111111111"
EPOCH = "22222222-2222-4222-8222-222222222222"
OWNER = "f" * 64
IDENTITY = {"stream_id": STREAM, "source_epoch": EPOCH, "anchor": 1200, "owner_token": OWNER}


def registration(body: dict[str, Any]) -> dict[str, Any]:
    """Build a matching registration reply without echoing the private owner token."""
    return {
        **{key: body[key] for key in ("protocol", "stream_id", "source_epoch", "anchor", "window_seconds", "writer_id")},
        "fence_term": 1, "next_expected_seq": 0, "applied_through_seq": -1, "limits": {},
    }


def ack(batch: dict[str, Any], **changes: Any) -> dict[str, Any]:
    """Build the complete durable receipt identity and ordering metadata."""
    return {
        "protocol": PROTOCOL, "stream_id": batch["stream_id"], "seq": batch["seq"],
        "batch_id": batch["batch_id"], "payload_sha256": batch["payload_sha256"],
        "status": "stored", "ordering_state": "pending_apply", "applied_through_seq": -1,
        "missing_expected_seq": None, **changes,
    }


def batch_for(content: dict[str, Any]) -> dict[str, Any]:
    """Make a transport batch with the same frozen bytes used by the durable spool."""
    raw = canonical_bytes(content)
    return {
        "stream_id": content["stream_id"], "seq": content["seq"], "batch_id": content["batch_id"],
        "payload_sha256": hashlib.sha256(raw).hexdigest(), "content_bytes": raw, "attempts": 1,
    }


def empty_batch() -> dict[str, Any]:
    """Return a valid zero-record fixed window."""
    return batch_for(make_content(STREAM, EPOCH, 0, 1200, [], {"status": "complete", "reasons": []}, {}))


def source_record(source_id: int, epoch: str = EPOCH, observed: int = 1200125) -> dict[str, Any]:
    """Use real source conversion, with model identity and unknown origin retained."""
    return record_from_source({
        "id": source_id, "timestamp": 1200.0, "model_identifier": "real-model-id",
        "model_name": "model-name", "success": True, "stream": False,
        "prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5,
        "cache_hit_tokens": 0, "cache_miss_tokens": 2, "cache_write_tokens": None,
        "cost": "0.001", "latency": 0.05, "request_name": "chat", "retry_count": 0,
    }, epoch, observed)


async def transport_for(
    handler: Callable[[httpx.Request], Any], *, timeout: float = 10,
    limits: dict[str, int] | None = None,
) -> V2Transport:
    """Register an isolated transport and route its data requests to the supplied fake."""
    async def dispatch(request: httpx.Request) -> httpx.Response:
        """Serve registration locally and await asynchronous data handlers if needed."""
        if request.url.path.endswith("/streams"):
            return httpx.Response(201, json={**registration(json.loads(request.content)), "limits": limits or {}})
        result = handler(request)
        return await result if hasattr(result, "__await__") else result

    transport = V2Transport(
        "http://127.0.0.1/prefix", auth_token="test-secret", timeout_seconds=timeout,
        client=httpx.AsyncClient(transport=httpx.MockTransport(dispatch)),
    )
    await transport.register(IDENTITY)
    return transport


@pytest.mark.parametrize("case", ["202", "html", "redirect", "protocol", "stream_id", "seq", "batch_id", "hash", "status", "bool_seq"])
async def test_only_exact_durable_ack_is_accepted(case: str) -> None:
    """Old endpoints, HTML, redirects and identity mismatches must never acknowledge."""
    batch = empty_batch()
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        """Return one intentionally invalid durable-ACK candidate."""
        calls.append(request)
        if case == "202":
            return httpx.Response(202, json=ack(batch))
        if case == "html":
            return httpx.Response(200, text="<html>OK</html>", headers={"Content-Type": "text/html"})
        if case == "redirect":
            return httpx.Response(307, headers={"Location": "http://127.0.0.1/ingest"})
        changes = {
            "protocol": {"protocol": "1.1.0"}, "stream_id": {"stream_id": EPOCH},
            "seq": {"seq": 1}, "batch_id": {"batch_id": STREAM + ":1"},
            "hash": {"payload_sha256": "0" * 64}, "status": {"status": "accepted"},
            "bool_seq": {"seq": False},
        }
        return httpx.Response(200, json=ack(batch, **changes[case]))

    transport = await transport_for(handler)
    try:
        with pytest.raises(DeliveryError):
            await transport.upload(batch)
        assert len(calls) == 1
        assert batch["content_bytes"] is not None
    finally:
        await transport.close()


@pytest.mark.parametrize("status", ["stored", "already_stored"])
async def test_small_batch_sends_frozen_content_and_valid_ack(status: str) -> None:
    """The digest covers content, and write headers do not enter body or public status."""
    batch = empty_batch()

    def handler(request: httpx.Request) -> httpx.Response:
        """Assert prefix/path, immutable bytes and exact private HTTP headers."""
        assert request.url.path == "/prefix/ingest/v2/batches"
        body = json.loads(request.content)
        assert canonical_bytes(body["content"]) == batch["content_bytes"]
        assert body["payload_sha256"] == batch["payload_sha256"]
        assert request.headers["X-Telemetry-Owner"] == OWNER
        assert request.headers["X-Telemetry-Fence"] == "1"
        assert request.headers["X-Api-Key"] == "test-secret"
        return httpx.Response(201 if status == "stored" else 200, json=ack(batch, status=status))

    transport = await transport_for(handler)
    try:
        assert (await transport.upload(batch))["status"] == status
        diagnostic = json.dumps(transport.status())
        for secret in (OWNER, "test-secret", transport.writer_id, "127.0.0.1"):
            assert secret not in diagnostic
    finally:
        await transport.close()


async def test_registration_retries_keep_same_writer_and_do_not_reclaim_fenced() -> None:
    """Lost registration replies do not create a second writer/term takeover loop."""
    bodies = []
    fenced = False

    def handler(request: httpx.Request) -> httpx.Response:
        """Capture retries, then simulate fencing of this exact boot writer."""
        bodies.append(json.loads(request.content))
        if fenced:
            return httpx.Response(409, json={"protocol": PROTOCOL, "error": {"code": "writer_fenced", "message": "must not be logged"}})
        return httpx.Response(201, json=registration(bodies[-1]))

    transport = V2Transport("http://127.0.0.1", auth_token="key", client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    try:
        await transport.register(IDENTITY)
        await transport.register(IDENTITY)
        assert bodies[0] == bodies[1]
        fenced = True
        with pytest.raises(DeliveryError, match="server_fenced"):
            await transport.register(IDENTITY)
        with pytest.raises(DeliveryError, match="server_fenced"):
            await transport.register(IDENTITY)
        assert len(bodies) == 3
        assert not transport.resume_credentials()
    finally:
        await transport.close()


@pytest.mark.parametrize("status,held,paused", [(401, False, True), (403, False, True), (409, True, False), (422, True, False), (429, False, False), (503, False, False)])
async def test_http_failure_classes(status: int, held: bool, paused: bool) -> None:
    """Only credential/fencing errors pause the channel; poison batches are held."""
    transport = await transport_for(lambda request: httpx.Response(status, json={"error": "not echoed"}, headers={"Retry-After": "17"}))
    try:
        with pytest.raises(DeliveryError) as caught:
            await transport.upload(empty_batch())
        assert caught.value.held is held
        assert (transport.pause_reason is not None) is paused
        if status in (429, 503):
            assert caught.value.retry_after_seconds == 17
        assert "not echoed" not in str(caught.value)
    finally:
        await transport.close()


async def test_total_deadline_bounds_slow_http() -> None:
    """A handler that never completes cannot bypass phase-specific client timeouts."""
    async def slow(request: httpx.Request) -> httpx.Response:
        """Block past the overall timeout without consuming any source/spool resources."""
        await asyncio.Event().wait()
        return httpx.Response(200)

    transport = await transport_for(slow, timeout=0.01)
    try:
        with pytest.raises(DeliveryError, match="request_timeout"):
            await asyncio.wait_for(transport.upload(empty_batch()), 0.5)
    finally:
        await transport.close()


async def test_multipart_keeps_whole_batch_until_commit_ack() -> None:
    """Part ACKs do not substitute for a durable whole-batch commit receipt."""
    content = make_content(STREAM, EPOCH, 0, 1200, [source_record(i) for i in range(1, 1601)], {"status": "complete", "reasons": []}, {})
    batch = batch_for(content)
    assert len(batch["content_bytes"]) > 1024 * 1024
    manifest: dict[str, Any] = {}
    parts: list[bytes] = []
    valid_commit = False

    def handler(request: httpx.Request) -> httpx.Response:
        """Check deterministic part boundaries and vary only the final ACK."""
        if request.url.path.endswith("/manifest"):
            manifest.update(json.loads(request.content))
            parts.clear()
            return httpx.Response(201, json={"status": "manifest_stored"})
        if "/parts/" in request.url.path:
            assert request.headers["Content-Type"] == "application/octet-stream"
            assert len(request.content) <= 256 * 1024
            parts.append(request.content)
            return httpx.Response(201, json={"status": "part_stored"})
        assert request.url.path.endswith("/commit")
        assert b"".join(parts) == batch["content_bytes"]
        assert manifest["part_sha256"] == [hashlib.sha256(part).hexdigest() for part in parts]
        assert manifest["part_bytes"] == [len(part) for part in parts]
        return httpx.Response(201 if valid_commit else 202, json=ack(batch))

    transport = await transport_for(handler)
    raw = batch["content_bytes"]
    try:
        with pytest.raises(DeliveryError, match="http_202"):
            await transport.upload(batch)
        assert batch["content_bytes"] == raw
        valid_commit = True
        assert (await transport.upload(batch))["status"] == "stored"
        assert batch["content_bytes"] == raw  # only spool.acknowledge may reclaim
    finally:
        await transport.close()


async def test_final_server_capability_names_reduce_single_and_part_sizes() -> None:
    """A lower server single_bytes/part_bytes must not be ignored for local defaults."""
    batch = empty_batch()
    parts: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        """No direct request is permitted under the negotiated small-envelope cap."""
        if request.url.path.endswith("/manifest"):
            manifest = json.loads(request.content)
            assert max(manifest["part_bytes"]) <= 128
            return httpx.Response(201, json={"status": "manifest_stored"})
        if "/parts/" in request.url.path:
            assert len(request.content) <= 128
            parts.append(request.content)
            return httpx.Response(201, json={"status": "part_stored"})
        assert request.url.path.endswith("/commit")
        assert b"".join(parts) == batch["content_bytes"]
        return httpx.Response(201, json=ack(batch))

    transport = await transport_for(handler, limits={"single_bytes": 64, "part_bytes": 128})
    try:
        assert (await transport.upload(batch))["status"] == "stored"
    finally:
        await transport.close()


@pytest.mark.parametrize("limit_name,limit_value,error", [
    ("max_content_bytes", 1, "batch_too_large"),
    ("manifest_bytes", 1, "manifest_too_large"),
    ("max_parts", 1, "batch_too_large"),
])
async def test_smaller_server_capacity_holds_before_sending(
    limit_name: str, limit_value: int, error: str,
) -> None:
    """Oversized content/manifests/part counts are held without changing frozen bytes."""
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        """Any outbound write would violate the server's explicit limit."""
        calls.append(request)
        return httpx.Response(201, json={})

    batch = empty_batch()
    transport = await transport_for(handler, limits={"single_bytes": 64, "part_bytes": 128, limit_name: limit_value})
    try:
        with pytest.raises(DeliveryError, match=error) as caught:
            await transport.upload(batch)
        assert caught.value.held
        assert not calls
        assert batch["content_bytes"] is not None
    finally:
        await transport.close()


@pytest.mark.parametrize("value", [0, -1, False])
async def test_invalid_negotiated_limit_does_not_fall_back_to_defaults(value: Any) -> None:
    """An invalid declared capacity cannot silently authorize a larger local limit."""
    def handler(request: httpx.Request) -> httpx.Response:
        """Advertise an unusable single-request limit."""
        body = json.loads(request.content)
        return httpx.Response(201, json={**registration(body), "limits": {"single_bytes": value}})

    transport = V2Transport("http://127.0.0.1", auth_token="key", client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    try:
        with pytest.raises(DeliveryError, match="registration_limits_invalid"):
            await transport.register(IDENTITY)
        assert not transport.registered
    finally:
        await transport.close()


def test_retry_and_endpoint_validation() -> None:
    """Backoff remains short, Retry-After wins, and credential-bearing URLs are rejected."""
    assert retry_delay(1, jitter=lambda: 0) == 0.5
    assert retry_delay(30, jitter=lambda: 1) == 60
    assert retry_delay(30, 3600, jitter=lambda: 0) == 3600
    assert parse_retry_after("Thu, 01 Jan 1970 00:00:20 GMT", 5) == 15
    assert parse_retry_after("invalid", 5) == 0
    assert server_base("https://example.test/proxy/") == "https://example.test/proxy"
    for url in ("https://user:secret@example.test", "https://example.test/?key=x", "http://remote.test", "https://example.test/#fragment"):
        with pytest.raises(DeliveryError, match="invalid_server_url"):
            server_base(url)


class FakeSource:
    """Paged source with explicit baseline and injectable errors, never a real statistics DB."""

    def __init__(self, baseline: int | None = 3) -> None:
        """Start without additional records; tests append after the baseline commits."""
        self.baseline = baseline
        self.ids: list[int] = []
        self.cursors: list[int] = []
        self.fail_at: int | None = None
        self.reset = False
        self.after_read: Callable[[], None] | None = None

    async def current_cursor(self) -> int | None:
        """Return the current known baseline or disabled state."""
        return self.baseline

    async def read_after(self, cursor: int, source_epoch: str, observed_at_ms: int, limit: int = 1000) -> SourcePage:
        """Convert one page while retaining complete/gap metadata."""
        self.cursors.append(cursor)
        if self.reset:
            raise SourceResetError("synthetic reset")
        if cursor == self.fail_at:
            raise RuntimeError("must never appear in public diagnostics")
        pending = [number for number in self.ids if number > cursor]
        selected = pending[:limit]
        rows = [source_record(number, source_epoch, observed_at_ms) for number in selected]
        if self.after_read:
            self.after_read()
        upper = max([cursor, *self.ids])
        next_cursor = selected[-1] if selected else cursor
        return SourcePage(rows, upper, next_cursor, len(pending) <= limit, False)


async def runtime_for(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: FakeSource,
    clock: SimpleNamespace, handler: Callable[[httpx.Request], httpx.Response] | None = None,
) -> V2Runtime:
    """Start real WAL spool ownership but park periodic tasks for deterministic steps."""
    config = TelemetryExporterConfig()
    config.delivery.enabled = True
    config.delivery.auth_token = "fake-key"

    config.delivery.server_url = "http://127.0.0.1"
    config.delivery.spool_path = str(tmp_path / "outbox.sqlite3")
    config.delivery.source_page_size = 1

    def dispatch(request: httpx.Request) -> httpx.Response:
        """Serve registration and valid ACKs without contacting any configured endpoint."""
        body = json.loads(request.content)
        if request.url.path.endswith("/streams"):
            return httpx.Response(201, json=registration(body))
        if handler:
            return handler(request)
        batch = {**body["content"], "payload_sha256": body["payload_sha256"]}
        return httpx.Response(201, json=ack(batch))

    transport = V2Transport("http://127.0.0.1", auth_token="fake-key", clock=lambda: clock.now, client=httpx.AsyncClient(transport=httpx.MockTransport(dispatch)))
    runtime = V2Runtime(config, source=source, transport=transport, clock=lambda: clock.now)

    async def idle(*args: Any) -> None:
        """Keep framework tasks owned and cancellable without running a periodic tick."""
        await asyncio.Event().wait()

    monkeypatch.setattr(runtime, "_loop", idle)
    monkeypatch.setattr(runtime.heartbeat, "_run", idle)
    await runtime.start()
    return runtime


async def test_pages_commit_before_cursor_and_recover_from_second_page_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed second page cannot advance the first uncommitted cursor or lose records."""
    source, clock = FakeSource(), SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    source.ids = [4, 5]
    source.fail_at = 4
    try:
        assert set(runtime._tasks) == {"collect", "seal", "first_send", "retry"}
        assert runtime.heartbeat.status()["running"]
        with pytest.raises(RuntimeError):
            await runtime.collect_once()
        assert runtime._identity["source_cursor"] == 4
        source.fail_at = None
        await runtime.collect_once()
        assert source.cursors == [3, 4, 4]
        assert runtime._identity["source_cursor"] == 5
        clock.now = 1500
        await runtime.seal_once()
        batch = await runtime._run_spool(lambda: runtime._spool.get_due(1500000))
        records = json.loads(batch["content_bytes"])["payload"]["request_records"]
        assert [row["source_record_id"] for row in records] == [4, 5]
        assert all(row["observed_at_ms"] == 1200125 for row in records)
        assert all(row["model_id"] == "real-model-id" and row["origin_plugin"] is None for row in records)
        assert "must never appear" not in json.dumps(runtime.status())
    finally:
        await runtime.stop()


async def test_query_crossing_boundary_restamps_page(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Query start time cannot force late-read records into a previous fixed window."""
    source, clock = FakeSource(), SimpleNamespace(now=1499.9)
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    source.ids = [4]
    source.after_read = lambda: setattr(clock, "now", 1500.01)
    try:
        await runtime.collect_once()
        clock.now = 1800
        await runtime.seal_once()
        identity = runtime._identity
        second = await runtime._run_spool(lambda: runtime._spool.get_batch(f"{identity['stream_id']}:1"))
        content = json.loads(second["content_bytes"])
        assert content["window_start"] == 1500
        assert content["payload"]["request_records"][0]["observed_at_ms"] == 1500010
    finally:
        await runtime.stop()


async def test_unavailable_first_baseline_can_register_without_fake_cursor(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Disabled source still has a durable identity and unavailable windows for heartbeat."""
    source, clock = FakeSource(None), SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    try:
        assert runtime._identity["source_cursor"] is None
        await runtime.collect_once()
        await runtime.upload_once()  # registration has no dependency on source availability
        assert runtime.transport.registered
        clock.now = 1500
        await runtime.seal_once()
        batch = await runtime._run_spool(lambda: runtime._spool.get_due(1500000))
        payload = json.loads(batch["content_bytes"])["payload"]
        assert payload["coverage"]["status"] == "unavailable"
        assert payload["request_records"] == []
        source.baseline = 42
        await runtime.collect_once()
        assert runtime._identity["source_cursor"] == 42
        assert source.cursors == [42]
    finally:
        await runtime.stop()


async def test_runtime_persists_retry_after_then_only_ack_reclaims(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Retry timing and frozen bytes survive a local runtime restart after a lost ACK."""
    source, clock = FakeSource(), SimpleNamespace(now=1200.125)
    first = True

    def handler(request: httpx.Request) -> httpx.Response:
        """A server throttle leaves all content local; a later matching ACK may reclaim."""
        nonlocal first
        if first:
            first = False
            return httpx.Response(429, json={"error": "busy"}, headers={"Retry-After": "17"})
        body = json.loads(request.content)
        return httpx.Response(200, json=ack({**body["content"], "payload_sha256": body["payload_sha256"]}, status="already_stored"))

    runtime = await runtime_for(tmp_path, monkeypatch, source, clock, handler)
    clock.now = 1500
    await runtime.seal_once()
    batch_id = f"{runtime._identity['stream_id']}:0"
    await runtime.upload_once()
    saved = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
    assert saved["next_retry_at_ms"] == 1517000
    assert saved["status"] == "pending"
    await runtime.stop()
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock, handler)
    try:
        same = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
        assert same["content_bytes"] == saved["content_bytes"]
        assert same["next_retry_at_ms"] == saved["next_retry_at_ms"]
        clock.now = 1517
        await runtime.upload_once()
        confirmed = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
        assert confirmed["status"] == "acked"
        assert confirmed["content_bytes"] is None
    finally:
        await runtime.stop()


@pytest.mark.parametrize("outcome", ["ack", "retry", "auth", "held"])
async def test_local_settlement_retries_original_outcome_before_more_http(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str,
) -> None:
    """A failed local write retains ACK/Retry-After/pause/held responsibility exactly."""
    clock = SimpleNamespace(now=1200.125)
    writes: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        """Return the network result whose local settlement will fail once."""
        writes.append(bytes(request.content))
        if outcome == "ack":
            body = json.loads(request.content)
            return httpx.Response(201, json=ack({**body["content"], "payload_sha256": body["payload_sha256"]}))
        status = {"retry": 429, "auth": 401, "held": 422}[outcome]
        return httpx.Response(status, headers={"Retry-After": "17"})

    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, handler)
    method = "acknowledge" if outcome == "ack" else "record_attempt"
    original = getattr(runtime._spool, method)
    failed = False

    def locked_once(*args: Any, **kwargs: Any) -> Any:
        """Inject one transaction-boundary SQLite lock failure."""
        nonlocal failed
        if not failed:
            failed = True
            raise sqlite3.OperationalError("database is locked")
        return original(*args, **kwargs)

    monkeypatch.setattr(runtime._spool, method, locked_once)
    try:
        clock.now = 1500
        await runtime.seal_once()
        batch_id = f"{runtime._identity['stream_id']}:0"
        await runtime.upload_once()
        assert runtime.status()["settlement_pending"]
        assert runtime.status()["delivery"]["inflight_batches"] == 1
        frozen = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
        await runtime.upload_once()
        assert len(writes) == 1
        assert not runtime.status()["settlement_pending"]
        settled = await runtime._run_spool(lambda: runtime._spool.get_batch(batch_id))
        if outcome == "ack":
            assert settled["status"] == "acked" and settled["content_bytes"] is None
        else:
            assert settled["content_bytes"] == frozen["content_bytes"]
            assert settled["status"] == ("held" if outcome == "held" else "pending")
            if outcome == "retry":
                assert settled["next_retry_at_ms"] == 1517000
        assert runtime.status()["delivery"]["inflight_batches"] == 0
    finally:
        await runtime.stop()


async def test_failed_settlement_resends_only_owned_frozen_batch_after_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Persistent retry-lane settlement failure permits only its own frozen retransmission."""
    clock = SimpleNamespace(now=1200.125)
    writes: list[bytes] = []

    def unavailable(request: httpx.Request) -> httpx.Response:
        """Record immutable requests while the remote endpoint is down."""
        writes.append(bytes(request.content))
        return httpx.Response(503)

    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, unavailable)
    original = runtime._spool.record_attempt
    locked = False

    def record_attempt(*args: Any, **kwargs: Any) -> None:
        """Keep local settlement unavailable until the test releases it."""
        if locked:
            raise sqlite3.OperationalError("database is locked")
        original(*args, **kwargs)

    monkeypatch.setattr(runtime._spool, "record_attempt", record_attempt)
    try:
        clock.now = 1500
        await runtime.seal_once()
        await runtime.first_send_once()
        seed_bytes = writes.pop()
        locked = True
        clock.now += 120
        await runtime.retry_once()
        await runtime.upload_once()
        assert writes == [seed_bytes]
        clock.now += 120
        await runtime.upload_once()
        assert len(writes) == 2 and writes[0] == writes[1]
        assert runtime.status()["settlement_pending"]
        locked = False
        await runtime.upload_once()
        assert len(writes) == 2
        assert not runtime.status()["settlement_pending"]
        assert runtime.status()["delivery"]["inflight_batches"] == 0
        clock.now += 120
        # A different caller owns this claim; runtime must not steal it on a later tick.
        other = await runtime._run_spool(lambda: runtime._spool.get_due(runtime._now_ms()))
        assert other is not None
        await runtime.upload_once()
        assert len(writes) == 2
    finally:
        locked = False
        await runtime.stop()


async def test_health_expires_and_reset_latch_preserves_snapshot_refresh_after_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Old healthy values expire independently of wall time; reset never rereads details."""
    clock = SimpleNamespace(now=1200.125, mono=0.0)
    source = FakeSource()
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    monkeypatch.setattr(runtime, "_monotonic", lambda: clock.mono)
    snapshot = {"runtime": {
        "watchdog": {"available": True, "stats": {"thread_alive": True}},
        "stream_loop_manager": {"available": True, "stats": {"is_running": True}},
    }}
    collector = AsyncMock(return_value=snapshot)
    runtime._snapshot_collector = collector
    epoch = runtime._identity["source_epoch"]
    try:
        source.reset = True
        await runtime.collect_once()
        assert runtime._identity["source_reset_required"]
        assert runtime.heartbeat_cache()["health"]["watchdog_alive"] is True
        clock.mono = 121
        assert runtime.heartbeat_cache()["health"]["watchdog_alive"] is None
        assert runtime.heartbeat_cache()["health"]["loop_running"] is None
        collector.return_value = {"runtime": {
            "watchdog": {"available": True, "stats": {"thread_alive": False}},
        }}
        await runtime.collect_once()
        assert collector.await_count == 2 and source.cursors == [3]
        assert runtime.heartbeat_cache()["health"]["watchdog_alive"] is False
    finally:
        await runtime.stop()
    new_source = FakeSource(4)
    new_source.ids = [1, 2, 3, 4]
    runtime = await runtime_for(tmp_path, monkeypatch, new_source, clock)
    try:
        await runtime.collect_once()
        assert runtime.status()["source_state"] == "reset_required"
        assert runtime._identity["source_cursor"] == 3
        assert runtime._identity["source_epoch"] == epoch
        assert new_source.cursors == []
    finally:
        await runtime.stop()


async def test_public_v2_collect_interval_zero_observes_pages_once_without_recursion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Public collection reaches durable v2 even when automatic sampling is disabled."""
    from telemetry_exporter import v2_runtime as runtime_module
    from telemetry_exporter.v2_heartbeat import HeartbeatWorker

    source = FakeSource()
    config = TelemetryExporterConfig()
    config.collector.interval_seconds = 0
    config.collector.collect_log_counts = False

    config.delivery.server_url = "http://127.0.0.1"
    config.delivery.spool_path = str(tmp_path / "manual.sqlite3")
    config.delivery.enabled = True
    config.delivery.auth_token = "test-only"

    async def idle(*args: Any) -> None:
        """Park automatic network/seal tasks, leaving the real public collection path."""
        await asyncio.Event().wait()

    class InjectedSource:
        """Keep the production constructor symbol a type, returning the fake source."""

        def __new__(cls) -> FakeSource:
            """Inject only the source instance, not the checkpoint reader protocol."""
            return source

    monkeypatch.setattr(runtime_module, "V2SourceReader", InjectedSource)
    monkeypatch.setattr(V2Runtime, "_loop", idle)
    monkeypatch.setattr(HeartbeatWorker, "_run", idle)
    hub = TelemetryHub(config)
    snapshot = {"runtime": {}, "collected_at": 1}
    collector = AsyncMock(return_value=snapshot)

    monkeypatch.setattr(hub.collector, "collect", collector)

    try:
        await hub.start()
        source.ids = [4]
        first, second = await asyncio.wait_for(asyncio.gather(hub.collect_once(), hub.collect_once()), 2)
        assert first == second == snapshot
        assert source.cursors == [3]
        assert hub._v2_runtime._identity["source_cursor"] == 4
        collector.assert_awaited_once()

        source.reset = True
        await hub.collect_once()
        assert hub._v2_runtime.status()["source_state"] == "reset_required"
        calls = collector.await_count
        light = AsyncMock(return_value={
            "runtime.watchdog": {"available": True, "stats": {"thread_alive": False}},
        })
        monkeypatch.setattr(hub.collector, "collect_runtime", light)
        await hub.collect_once()
        assert collector.await_count == calls  # reset path never calls full source-backed snapshot
        light.assert_awaited_once()
        assert hub._v2_runtime.heartbeat_cache()["health"]["watchdog_alive"] is False
        assert source.cursors == [3, 4]

    finally:
        await hub.stop()


async def test_repeated_direct_cleanup_cancellation_finishes_real_executor_and_reenters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling telemetry_v2_stop itself cannot skip the actual worker shutdown."""
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), SimpleNamespace(now=1200.125))
    serial = runtime._serial
    entered, release = threading.Event(), threading.Event()
    original = runtime._spool.close

    def delayed_close() -> None:
        """Hold SQLite close in its owning thread while the manager cancels cleanup."""
        entered.set()
        assert release.wait(3)
        original()

    monkeypatch.setattr(runtime._spool, "close", delayed_close)
    stop = get_task_manager().create_task(runtime.stop(), name="v2_test_stop_caller").task
    try:
        for _ in range(100):
            if entered.is_set():
                break
            await asyncio.sleep(0.005)
        assert entered.is_set()
        for _ in range(3):
            runtime._stop_task.cancel()
            await asyncio.sleep(0)
        release.set()
        await asyncio.wait_for(stop, 2)
        assert serial._closed and serial._executor._shutdown
        assert all(not thread.is_alive() for thread in serial._executor._threads)
        assert runtime._serial is None and runtime._spool is None
        await runtime.stop()
    finally:
        release.set()
        await asyncio.gather(stop, return_exceptions=True)
        if not serial._closed:
            await serial.close()


async def test_health_uses_only_available_framework_snapshot_and_collector_task_liveness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sleeping collector is alive; runtime's own loop cannot stand in for framework health."""
    source, clock = FakeSource(), SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    try:
        initial = runtime.heartbeat_cache()["health"]
        assert initial == {"watchdog_alive": None, "loop_running": None, "collector_running": True}
        runtime._snapshot_collector = AsyncMock(return_value={"runtime": {
            "watchdog": {"available": True, "stats": {"thread_alive": True, "running": True}},
            "stream_loop_manager": {"available": True, "stats": {"is_running": False}},
        }})
        await runtime.collect_once()
        assert runtime.heartbeat_cache()["health"] == {
            "watchdog_alive": True, "loop_running": False, "collector_running": True,
        }
        runtime._snapshot_collector = AsyncMock(return_value={"runtime": {
            "watchdog": {"available": False, "stats": {"thread_alive": True}},
            "stream_loop_manager": {"available": True, "stats": {"is_running": 1}},
        }})
        await runtime.collect_once()
        assert runtime.heartbeat_cache()["health"] == initial
    finally:
        await runtime.stop()


async def test_source_reset_is_visible_and_not_auto_rebased(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A source rollback cannot silently create a new epoch or replay history."""
    source, clock = FakeSource(), SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, source, clock)
    epoch = runtime._identity["source_epoch"]
    source.reset = True
    try:
        await runtime.collect_once()
        await runtime.collect_once()
        assert source.cursors == [3]
        assert runtime._identity["source_epoch"] == epoch
        assert runtime._identity["source_cursor"] == 3
        assert runtime.status()["source_state"] == "reset_required"
        assert runtime.status()["attribution_complete"] is False
    finally:
        await runtime.stop()


async def test_serial_executor_settles_cancelled_transaction_before_next_owner() -> None:
    """Cancelling an awaiter must not release SQLite ownership while its thread runs."""
    serial = SerialSpoolExecutor()
    entered, release = threading.Event(), threading.Event()
    order: list[str] = []

    def first() -> None:
        """Stay in a synthetic transaction until the test permits a commit."""
        entered.set()
        assert release.wait(2)
        order.append("first_committed")

    task = get_task_manager().create_task(serial.run(first), name="v2_test_transaction").task
    try:
        for _ in range(100):
            if entered.is_set():
                break
            await asyncio.sleep(0.005)
        assert entered.is_set()
        task.cancel()
        await asyncio.sleep(0.01)
        assert not task.done()
        second = get_task_manager().create_task(serial.run(lambda: order.append("second")), name="v2_test_next_owner").task
        await asyncio.sleep(0.01)
        assert order == []
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        await second
        assert order == ["first_committed", "second"]
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
        await serial.close()


async def test_hub_uses_v2_only_and_keeps_local_collection_without_delivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No legacy sender exists; an unconfigured v2 endpoint still permits local snapshots."""
    config = TelemetryExporterConfig()
    config.collector.interval_seconds = 0
    config.collector.collect_log_counts = False
    config.delivery.spool_path = str(tmp_path / "must-not-exist.sqlite3")
    config.delivery.enabled = True
    hub = TelemetryHub(config)
    snapshot = {"llm": {"summary": {"available": False}}}
    monkeypatch.setattr(hub.collector, "collect", AsyncMock(return_value=snapshot))
    try:
        await hub.start()
        result = await hub.collect_once()
        assert result == snapshot
        assert hub._v2_runtime is None
        assert hub.delivery_status()["mode"] == "reliable_v2"
        assert hub.delivery_status()["state"] == "not_configured"
        assert hub.registry.stats()["collect_count"] == 1
        assert hub._delta_collector is not None
        assert not hasattr(config.delivery, "mode")
        assert not hasattr(config.delivery, "endpoint")
        assert not hasattr(hub, "exporter")
        assert not Path(config.delivery.spool_path).exists()
    finally:
        await hub.stop()
