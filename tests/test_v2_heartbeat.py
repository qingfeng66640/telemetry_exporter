"""Nonce heartbeat isolation, expiry and resource ownership tests with fake HTTP."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from src.kernel.concurrency import get_task_manager
from telemetry_exporter.v2_codec import PROTOCOL
from telemetry_exporter.v2_heartbeat import HeartbeatWorker
from telemetry_exporter.v2_transport import V2Transport

STREAM = "11111111-1111-4111-8111-111111111111"
EPOCH = "22222222-2222-4222-8222-222222222222"
IDENTITY = {"stream_id": STREAM, "source_epoch": EPOCH, "anchor": 1200, "owner_token": "b" * 64}


class FakeHeartbeatServer:
    """Track one session/nonce and count actual alive acknowledgements, not handshakes."""

    def __init__(self, clock: SimpleNamespace) -> None:
        """Keep every response deterministic and all history bounded by the test."""
        self.clock = clock
        self.sessions = 0
        self.alive = 0
        self.challenge = ""
        self.requests: list[dict[str, Any]] = []
        self.error: int | None = None
        self.fenced = False
        self.repeat = False
        self.expired = False
        self.wrong_sequence = False
        self.block = False
        self.drop_reply = False

    def times(self) -> dict[str, int]:
        """Challenge TTL uses server milliseconds rather than local wall-clock comparisons."""
        now = int(self.clock.now * 1000)
        return {"server_time_ms": now, "challenge_expires_at_ms": now + (0 if self.expired else 120000)}

    async def handle(self, request: httpx.Request) -> httpx.Response:
        """Serve registration, nonce handshake or one heartbeat and synthetic failures."""
        body = json.loads(request.content)
        self.requests.append(body)
        if request.url.path.endswith("/streams"):
            reply = {key: body[key] for key in ("protocol", "stream_id", "source_epoch", "anchor", "window_seconds", "writer_id")}
            return httpx.Response(201, json={**reply, "fence_term": 1, "next_expected_seq": 0, "applied_through_seq": -1, "limits": {}})
        if self.block:
            await asyncio.Event().wait()
        if self.error:
            return httpx.Response(self.error, json={"protocol": PROTOCOL, "error": {
                "code": "writer_fenced" if self.fenced else "session_expired",
                "message": "must not appear in diagnostics",
            }})
        if request.url.path.endswith("/session"):
            self.sessions += 1
            self.challenge = f"challenge-{self.sessions}-0000000000000000"
            return httpx.Response(200, json={
                "protocol": PROTOCOL, "stream_id": STREAM, "boot_id": body["boot_id"],
                "session_id": f"session-{self.sessions}", "challenge": self.challenge, **self.times(),
            })
        assert body["challenge"] == self.challenge
        assert "writer_id" not in body
        self.alive += 1
        old = self.challenge
        self.challenge = f"nonce-alive-{self.alive}-0000000000000000"
        if self.drop_reply:
            self.drop_reply = False
            raise httpx.ReadError("secret text and http://private.local are not diagnostics")
        return httpx.Response(200, json={
            "protocol": PROTOCOL, "stream_id": STREAM, "session_id": body["session_id"],
            "heartbeat_seq": (body["heartbeat_seq"] + 1) if self.wrong_sequence else body["heartbeat_seq"],
            "status": "alive", "next_challenge": old if self.repeat else self.challenge, **self.times(),
        })


async def workers(
    clock: SimpleNamespace, *, timeout: float = 5,
) -> tuple[V2Transport, HeartbeatWorker, FakeHeartbeatServer]:
    """Use physically separate clients for registered data and heartbeat channels."""
    server = FakeHeartbeatServer(clock)
    data_client = httpx.AsyncClient(transport=httpx.MockTransport(server.handle))
    transport = V2Transport("http://127.0.0.1/prefix", auth_token="secret-key", client=data_client)
    await transport.register(IDENTITY)
    cache = {
        "health": {"watchdog_alive": None, "loop_running": True, "collector_running": False, "unknown": "secret"},
        "delivery": {"outbox_batches": 2, "outbox_bytes": 500, "oldest_unacked_at_ms": 1000, "last_observed_window_end": 1500, "applied_through_seq": -1, "owner": "secret"},
    }
    heartbeat = HeartbeatWorker(
        transport, lambda: cache, timeout_seconds=timeout,
        client=httpx.AsyncClient(transport=httpx.MockTransport(server.handle)),
        clock=lambda: clock.now, monotonic=lambda: clock.mono,
    )
    return transport, heartbeat, server


async def test_handshake_is_not_alive_and_public_status_has_no_nonce_or_secret() -> None:
    """Only an exact heartbeat response updates local last-alive time."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, heartbeat, server = await workers(clock)
    try:
        assert not await heartbeat.tick()
        assert heartbeat.status()["state"] == "ready"
        assert heartbeat.status()["last_alive_at_ms"] is None
        assert server.sessions == 1 and server.alive == 0
        assert await heartbeat.tick()
        assert heartbeat.status()["state"] == "alive"
        assert heartbeat.status()["last_alive_at_ms"] == 1200000
        sent = server.requests[-1]
        assert set(sent["health"]) == {"watchdog_alive", "loop_running", "collector_running"}
        assert set(sent["delivery"]) == {"outbox_batches", "outbox_bytes", "oldest_unacked_at_ms", "last_observed_window_end", "applied_through_seq"}
        assert sent["health"]["watchdog_alive"] is None
        assert sent["heartbeat_seq"] == 0
        status = json.dumps(heartbeat.status())
        for private in ("secret-key", "challenge", "session-1", IDENTITY["owner_token"]):
            assert private not in status
    finally:
        await heartbeat.stop()
        await transport.close()


@pytest.mark.parametrize("failure", ["repeat", "expired", "wrong_sequence", "drop_reply"])
async def test_bad_or_lost_response_requires_new_session_without_historical_replay(failure: str) -> None:
    """A consumed, expired or mismatched nonce is never resent to refresh alive."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, heartbeat, server = await workers(clock)
    try:
        await heartbeat.tick()
        setattr(server, failure, True)
        assert not await heartbeat.tick()
        assert heartbeat.status()["state"] == "reconnecting"
        assert heartbeat.status()["last_alive_at_ms"] is None
        assert heartbeat._session is None
        setattr(server, failure, False)
        clock.now = 1230
        clock.mono = 30
        await heartbeat.tick()
        assert server.sessions == 2
        assert heartbeat.status()["last_alive_at_ms"] is None
        assert await heartbeat.tick()
        assert server.requests[-1]["generated_at_ms"] == 1230000
        assert server.requests[-1]["heartbeat_seq"] == 0
        assert len(heartbeat.__dict__) < 30  # only one current nonce/session, no history queue
    finally:
        await heartbeat.stop()
        await transport.close()


async def test_locally_expired_challenge_handshakes_without_sending_old_sample() -> None:
    """TTL uses monotonic time even when the client wall clock is skewed."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, heartbeat, server = await workers(clock)
    try:
        await heartbeat.tick()
        clock.mono = 121
        clock.now = 100  # wall-clock rollback must not make the nonce immortal
        await heartbeat.tick()
        assert server.sessions == 2
        assert server.alive == 0
        assert heartbeat.status()["last_alive_at_ms"] is None
    finally:
        await heartbeat.stop()
        await transport.close()


@pytest.mark.parametrize("status,fenced", [(401, False), (403, False), (409, True)])
async def test_auth_and_fence_errors_pause_both_channels(status: int, fenced: bool) -> None:
    """No old writer is resurrected and no sensitive error body is retained."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, heartbeat, server = await workers(clock)
    try:
        await heartbeat.tick()
        server.error, server.fenced = status, fenced
        assert not await heartbeat.tick()
        count = len(server.requests)
        assert not await heartbeat.tick()
        assert len(server.requests) == count
        assert transport.pause_reason == ("server_fenced" if fenced else "credentials_rejected")
        assert heartbeat.status()["state"] == "paused"
        assert heartbeat.status()["last_error"] == transport.pause_reason
        if fenced:
            assert not transport.resume_credentials()
    finally:
        await heartbeat.stop()
        await transport.close()


async def test_session_conflict_reconnects_but_does_not_pause_writer() -> None:
    """An explicit session/nonce 409 is recoverable without claiming a new writer term."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, heartbeat, server = await workers(clock)
    writer = transport.writer_id
    try:
        await heartbeat.tick()
        server.error = 409
        await heartbeat.tick()
        assert transport.pause_reason is None
        assert heartbeat.status()["state"] == "reconnecting"
        server.error = None
        await heartbeat.tick()
        assert server.sessions == 2
        assert transport.writer_id == writer
    finally:
        await heartbeat.stop()
        await transport.close()


async def test_missing_key_pauses_without_any_http() -> None:
    """Missing credentials cannot cause an unauthenticated handshake or hidden alive mark."""
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        """An accidental network request is observable in the test."""
        calls.append(request)
        return httpx.Response(401)

    transport = V2Transport("http://127.0.0.1", client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    heartbeat = HeartbeatWorker(transport, lambda: {})
    try:
        from telemetry_exporter.v2_transport import DeliveryError

        with pytest.raises(DeliveryError, match="credentials_missing"):
            await transport.register(IDENTITY)
        await heartbeat.tick()
        assert calls == []
        assert heartbeat.status()["state"] == "paused"
        assert heartbeat.status()["last_alive_at_ms"] is None
    finally:
        await heartbeat.stop()
        await transport.close()


async def test_heartbeat_does_not_wait_for_data_semaphore() -> None:
    """Holding the data request slot cannot block heartbeat nonce negotiation or alive."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, heartbeat, server = await workers(clock)
    try:
        assert heartbeat._client is not transport._client
        await transport._semaphore.acquire()
        try:
            await asyncio.wait_for(heartbeat.tick(), 0.5)
            assert await asyncio.wait_for(heartbeat.tick(), 0.5)
        finally:
            transport._semaphore.release()
        assert server.alive == 1
    finally:
        await heartbeat.stop()
        await transport.close()


async def test_total_timeout_drops_sample_and_close_releases_clients() -> None:
    """Heartbeat has its own strict deadline and release path on timeout/unload."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, heartbeat, server = await workers(clock, timeout=0.01)
    data_client, heartbeat_client = transport._client, heartbeat._client
    server.block = True
    try:
        assert not await asyncio.wait_for(heartbeat.tick(), 0.5)
        assert heartbeat.status()["last_error"] == "heartbeat_timeout"
        assert heartbeat.status()["last_alive_at_ms"] is None
        assert not data_client.is_closed
    finally:
        await heartbeat.stop()
        await transport.close()
    assert heartbeat_client.is_closed and data_client.is_closed


async def test_stop_cancels_framework_task_and_no_future_heartbeat() -> None:
    """Lifecycle uses the framework manager and awaits cancellation before client close."""
    clock = SimpleNamespace(now=1200.0, mono=0.0)
    transport, heartbeat, server = await workers(clock)
    server.block = True
    heartbeat.start()
    task = heartbeat._task
    try:
        assert task is not None
        assert any(info.task is task for info in get_task_manager().get_all_tasks())
        await asyncio.sleep(0)
        await asyncio.wait_for(heartbeat.stop(), 0.5)
        assert task.done()
        count = len(server.requests)
        assert not await heartbeat.tick()
        assert len(server.requests) == count
    finally:
        await heartbeat.stop()
        await transport.close()
