"""Optional live gauge negotiation cannot stall nonce heartbeat or bypass auth/fencing."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from typing import Any, Callable
from unittest.mock import Mock

import httpx
import pytest

from telemetry_exporter.hub import TelemetryHub
from telemetry_exporter.v2_codec import PROTOCOL
from telemetry_exporter.v2_heartbeat import LIVE_STREAMS_FEATURE, HeartbeatWorker
from telemetry_exporter.v2_transport import V2Transport
from test_v2_heartbeat import IDENTITY, FakeHeartbeatServer


class LiveReceiver(FakeHeartbeatServer):
    """Model a separate capability endpoint and capture actual nonce-bearing wire shapes."""

    def __init__(self, clock: SimpleNamespace) -> None:
        """Start with an explicitly compatible capability response."""
        super().__init__(clock)
        self.features: Any = [LIVE_STREAMS_FEATURE]
        self.cap_status = 200
        self.cap_calls = 0
        self.cap_lock: asyncio.Event | None = None
        self.cap_entered = asyncio.Event()
        self.shape_error: tuple[int, str] | None = None
        self.retry_after = "90"

    async def capability(self, request: httpx.Request) -> httpx.Response:
        """Never require possession of a nonce or receive a sample for negotiation."""
        assert request.method == "GET" and request.url.path == "/prefix/ingest/v2/capabilities"
        assert request.headers["X-Api-Key"] == "fixture-key"
        assert "X-Telemetry-Owner" not in request.headers
        self.cap_calls += 1
        self.cap_entered.set()
        if self.cap_lock is not None:
            await self.cap_lock.wait()
        data = {"protocol": PROTOCOL}
        if self.features is not None:
            data["heartbeat_features"] = self.features
        return httpx.Response(self.cap_status, json=data)

    async def handle(self, request: httpx.Request) -> httpx.Response:
        """Allow a strict old node to reject a live envelope without consuming the nonce."""
        payload = json.loads(request.content)
        if request.url.path.endswith("/heartbeat") and "live_streams" in payload and self.shape_error:
            self.requests.append(payload)
            status, code = self.shape_error
            return httpx.Response(status, headers={"Retry-After": self.retry_after}, json={
                "protocol": PROTOCOL, "error": {"code": code, "message": "private"},
            })
        return await super().handle(request)


async def pair(
    clock: SimpleNamespace, sample: Callable[[], int | None],
) -> tuple[V2Transport, HeartbeatWorker, LiveReceiver]:
    """Inject HTTP boundaries only; share production transport and heartbeat code."""
    receiver = LiveReceiver(clock)
    transport = V2Transport(
        "http://127.0.0.1/prefix", auth_token="fixture-key", clock=lambda: clock.now,
        client=httpx.AsyncClient(transport=httpx.MockTransport(receiver.handle)),
        auxiliary_client=httpx.AsyncClient(transport=httpx.MockTransport(receiver.capability)),
    )
    await transport.register(IDENTITY)
    heartbeat = HeartbeatWorker(
        transport, lambda: {}, live_running_count=sample,
        client=httpx.AsyncClient(transport=httpx.MockTransport(receiver.handle)),
        clock=lambda: clock.now, monotonic=lambda: clock.mono,
    )
    return transport, heartbeat, receiver


def advance(clock: SimpleNamespace, seconds: float) -> None:
    """Advance both clocks without sleeping."""
    clock.mono += seconds
    clock.now += seconds


async def probe_done(worker: HeartbeatWorker) -> None:
    """Synchronize on probe completion instead of treating a delay as evidence."""
    assert worker._live is not None and worker._live.probe is not None
    await asyncio.wait_for(asyncio.shield(worker._live.probe), .5)


async def test_capability_probe_does_not_block_heartbeat_and_sampling_keeps_zero() -> None:
    """No sample is read before support; later sends capture new values instead of replaying."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    sampler = Mock(side_effect=[3, 0, RuntimeError("private"), 2])
    transport, worker, receiver = await pair(clock, sampler)
    receiver.cap_lock = asyncio.Event()
    try:
        assert not await worker.tick()
        await asyncio.wait_for(receiver.cap_entered.wait(), .5)
        assert await asyncio.wait_for(worker.tick(), .5)
        assert "live_streams" not in receiver.requests[-1]
        sampler.assert_not_called()
        receiver.cap_lock.set()
        await probe_done(worker)
        for expected in (3, 0, None, 2):
            advance(clock, 1)
            assert await worker.tick()
            body = receiver.requests[-1]
            assert body["live_streams"] == {"sampled_at_ms": int(clock.now * 1000), "running_count": expected}
            assert body["live_streams"]["sampled_at_ms"] <= body["generated_at_ms"]
        assert receiver.cap_calls == 1 and sampler.call_count == 4
        assert "private" not in json.dumps(worker.status())
    finally:
        await worker.stop()
        await transport.close()


@pytest.mark.parametrize("features", [None, [], ["unrelated"], LIVE_STREAMS_FEATURE, [LIVE_STREAMS_FEATURE, 0]])
async def test_old_or_malformed_capability_keeps_original_envelope(features: Any) -> None:
    """Only a well-shaped explicit feature announcement enables the new wire field."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    sampler = Mock(return_value=2)
    transport, worker, receiver = await pair(clock, sampler)
    receiver.features = features
    try:
        assert not await worker.tick()
        await probe_done(worker)
        assert await worker.tick()
        assert "live_streams" not in receiver.requests[-1]
        sampler.assert_not_called()
    finally:
        await worker.stop()
        await transport.close()


@pytest.mark.parametrize("reason", ["expired", "failed", "removed"])
async def test_support_expires_or_is_cleared_on_capability_failure_or_removal(reason: str) -> None:
    """In-flight, failed and downgraded discovery cannot accidentally extend a stale grant."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, worker, receiver = await pair(clock, lambda: 6)
    try:
        assert not await worker.tick()
        await probe_done(worker)
        assert await worker.tick() and receiver.requests[-1]["live_streams"]["running_count"] == 6
        advance(clock, 30)
        if reason == "expired":
            receiver.cap_entered.clear()
            receiver.cap_lock = asyncio.Event()
        elif reason == "failed":
            receiver.cap_status = 503
        else:
            receiver.features = None
        assert await worker.tick()
        if reason == "expired":
            await asyncio.wait_for(receiver.cap_entered.wait(), .5)
            advance(clock, 60)
        else:
            await probe_done(worker)
        assert await worker.tick()
        assert "live_streams" not in receiver.requests[-1]
        assert receiver.cap_calls == 2
    finally:
        await worker.stop()
        await transport.close()


async def test_optional_capability_403_keeps_original_liveness_and_credentials() -> None:
    """A legacy proxy denying discovery cannot pause the valid writer's original heartbeats."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, worker, receiver = await pair(clock, lambda: 9)
    receiver.cap_status = 403
    try:
        assert not await worker.tick()
        await probe_done(worker)
        assert transport.pause_reason is None and transport.last_failure is None
        assert await worker.tick()
        assert "live_streams" not in receiver.requests[-1]
        assert transport.writer_headers()["X-Api-Key"] == "fixture-key"
    finally:
        await worker.stop()
        await transport.close()


async def test_maximum_heartbeat_interval_keeps_live_on_consecutive_ticks() -> None:
    """No livelock at the supported 60-second heartbeat interval while refreshing."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, worker, receiver = await pair(clock, lambda: 5)
    try:
        assert not await worker.tick()
        await probe_done(worker)
        for _ in range(4):
            advance(clock, 60)
            assert await worker.tick()
            assert receiver.requests[-1]["live_streams"]["running_count"] == 5
            await probe_done(worker)
    finally:
        await worker.stop()
        await transport.close()


async def test_transient_failure_keeps_negotiated_shape_after_regular_rehandshake() -> None:
    """A 503 honors its backoff without treating reconnect as a shape rejection."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, worker, receiver = await pair(clock, lambda: 5)
    try:
        assert not await worker.tick()
        await probe_done(worker)
        receiver.shape_error = (503, "invalid_fields")
        receiver.retry_after = "2"
        assert not await worker.tick()
        assert not await worker.tick() and receiver.sessions == 1
        advance(clock, 2)
        receiver.shape_error = None
        assert not await worker.tick()
        assert await worker.tick()
        assert receiver.sessions == 2 and receiver.cap_calls == 1
        assert "live_streams" in receiver.requests[-1]
    finally:
        await worker.stop()
        await transport.close()


@pytest.mark.parametrize("code,elapsed", [("invalid_heartbeat", 0), ("invalid_fields", 61)])
async def test_known_old_shape_error_rehandshakes_without_live_and_reprobes_later(code: str, elapsed: int) -> None:
    """Do not replay a possibly consumed nonce or immediately re-enable a stale capability."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, worker, receiver = await pair(clock, lambda: 3)
    try:
        assert not await worker.tick()
        await probe_done(worker)
        receiver.shape_error = (422, code)
        assert not await worker.tick()
        rejected = receiver.requests[-1]
        assert "live_streams" in rejected and worker.status()["last_error"] == code
        advance(clock, elapsed)
        assert not await worker.tick()
        if elapsed:
            await probe_done(worker)  # Fresh support arrived, but one original-shape ACK is still required.
        assert await worker.tick()
        assert receiver.sessions == 2 and receiver.cap_calls == (2 if elapsed else 1)
        assert "live_streams" not in receiver.requests[-1]
        assert receiver.requests[-1]["challenge"] != rejected["challenge"]
        receiver.shape_error = None
        if not elapsed:
            advance(clock, 60)
            assert await worker.tick()
            await probe_done(worker)
        assert await worker.tick()
        assert receiver.requests[-1]["live_streams"]["sampled_at_ms"] > rejected["live_streams"]["sampled_at_ms"]
    finally:
        await worker.stop()
        await transport.close()


@pytest.mark.parametrize("status,code,pause,delay", [
    (401, "invalid_heartbeat", "credentials_rejected", 0),
    (403, "invalid_fields", "credentials_rejected", 0),
    (409, "writer_fenced", "server_fenced", 0),
    (429, "invalid_heartbeat", None, 90),
    (503, "invalid_fields", None, 90),
    (422, "invalid_json", None, 0),
    (422, "unknown_code", None, 0),
])
async def test_other_failures_do_not_trigger_shape_downgrade(
    status: int, code: str, pause: str | None, delay: float,
) -> None:
    """Keep existing security/pacing behavior; only the two structured 422s get shape suppression."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, worker, receiver = await pair(clock, lambda: 3)
    try:
        assert not await worker.tick()
        await probe_done(worker)
        receiver.shape_error = (status, code)
        assert not await worker.tick()
        assert transport.pause_reason == pause and worker._next_allowed == delay
        assert worker._live.probe_at == 30 and worker._live.require_plain is False
        if pause or delay:
            assert not await worker.tick()
            assert receiver.sessions == 1
    finally:
        await worker.stop()
        await transport.close()


@pytest.mark.parametrize("stats,expected", [({"active_streams": 0}, 0), ({"active_streams": 3}, 3),
    (None, None), ({"active_streams": True}, None), ({"active_streams": -1}, None)])
def test_hub_samples_registered_runtime_gauge_not_historical_cache(
    monkeypatch: pytest.MonkeyPatch, stats: Any, expected: int | None,
) -> None:
    """The production Hub callback reads only the registered source and preserves actual zero."""
    from telemetry_exporter import compat

    read = Mock(return_value=stats)
    monkeypatch.setattr(compat, "get_runtime_stats", read)
    assert TelemetryHub._live_running_count() == expected
    read.assert_called_once_with("runtime.stream_loop_manager")
