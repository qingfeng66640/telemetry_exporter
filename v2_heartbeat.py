"""Independent nonce-based liveness channel, never queued behind telemetry data."""

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable
from uuid import uuid4

import httpx

from src.kernel.concurrency import get_task_manager

from .v2_codec import PROTOCOL, canonical_bytes
from .v2_transport import DeliveryError, V2Transport, check_http, response_object, valid_int

HEALTH_FIELDS = ("watchdog_alive", "loop_running", "collector_running")
DELIVERY_FIELDS = (
    "outbox_batches", "outbox_bytes", "oldest_unacked_at_ms",
    "last_observed_window_end", "applied_through_seq",
)

LIVE_STREAMS_FEATURE = "live_running_streams/1"
# The longest configured heartbeat is 60 seconds. Allow one tick plus probe margin.
_LIVE_CAPABILITY_TTL = 90.0
_LIVE_CAPABILITY_REFRESH = 30.0
_LIVE_SHAPE_COOLDOWN = 60.0
_LIVE_SHAPE_REJECTIONS = frozenset({"invalid_heartbeat", "invalid_fields"})


class _LiveStreams:
    """A bounded optional probe and one in-memory gauge; never queue or replay samples."""

    def __init__(self, read_count: Callable[[], int | None]) -> None:
        """Store the stateless in-memory sampling callback."""
        self.read_count = read_count
        self.probe: asyncio.Task[Any] | None = None
        self.probe_at = float("-inf")
        self.support_until = float("-inf")
        self.generation = 0
        self.require_plain = False

    def invalidate(self) -> None:
        """Drop prior support and ignore any reply issued before this transition."""
        self.support_until = float("-inf")
        self.generation += 1

    async def refresh(self, transport: V2Transport, monotonic: Callable[[], float]) -> None:
        """Probe through the transport's auxiliary lane without awaiting it from heartbeat."""
        started, generation = monotonic(), self.generation
        try:
            reply = await transport.heartbeat_capabilities()
        except DeliveryError as error:
            if generation == self.generation:
                self.invalidate()
                self.probe_at = max(self.probe_at, monotonic() + error.retry_after_seconds)
            return
        except Exception:
            if generation == self.generation:
                self.invalidate()
            return
        if generation == self.generation:
            features = reply.get("heartbeat_features")
            supported = (isinstance(features, list) and all(isinstance(item, str) for item in features)
                         and LIVE_STREAMS_FEATURE in features and not transport.pause_reason)
            self.support_until = started + _LIVE_CAPABILITY_TTL if supported else float("-inf")

    def kick(self, transport: V2Transport, monotonic: Callable[[], float]) -> None:
        """Start at most one managed probe per refresh period; never delay heartbeat."""
        now = monotonic()
        if now < self.probe_at or (self.probe is not None and not self.probe.done()):
            return
        self.probe_at = now + _LIVE_CAPABILITY_REFRESH
        self.probe = get_task_manager().create_task(
            self.refresh(transport, monotonic), name="telemetry_v2_heartbeat_capabilities", daemon=True,
        ).task

    def sample(self, clock: Callable[[], float], now: float) -> dict[str, int | None] | None:
        """Read the current gauge only with fresh support; unknown is distinct from zero."""
        if self.require_plain or now >= self.support_until:
            return None
        try:
            count = self.read_count()
        except Exception:
            count = None
        sampled_at_ms = int(clock() * 1000)
        if not valid_int(sampled_at_ms):
            return None
        return {"sampled_at_ms": sampled_at_ms, "running_count": count if valid_int(count) else None}

    async def stop(self) -> None:
        """Retire an in-flight probe before the owning transport can close."""
        self.invalidate()
        self.probe_at = float("-inf")
        self.require_plain = False
        if self.probe is not None:
            self.probe.cancel()
            await asyncio.gather(self.probe, return_exceptions=True)
            self.probe = None


class HeartbeatWorker:
    """One current nonce, independent HTTP pool, and optional fresh in-memory streams gauge."""

    def __init__(
        self, transport: V2Transport, status_cache: Callable[[], dict[str, Any]], *,
        boot_id: str | None = None, interval_seconds: float = 30,
        timeout_seconds: float = 5, client: httpx.AsyncClient | None = None,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
        live_running_count: Callable[[], int | None] | None = None,
    ) -> None:
        """Accept in-memory status and gauge callbacks; transport supplies writer headers."""
        self._transport = transport
        self._status_cache = status_cache
        self._live = None if live_running_count is None else _LiveStreams(live_running_count)
        self.boot_id = boot_id or str(uuid4())
        self._interval = max(0.01, interval_seconds)
        self._timeout = min(5.0, max(0.01, timeout_seconds))
        self._client = client
        self._semaphore = asyncio.Semaphore(1)
        self._clock = clock
        self._monotonic = monotonic
        self._started_at = monotonic()
        self._next_allowed = 0.0
        self._session: dict[str, Any] | None = None
        self._challenge_deadline = 0.0
        self._sequence = 0
        self._task: asyncio.Task[Any] | None = None
        self._stopping = False
        self._state = "not_started"
        self._last_error: str | None = None
        self._last_alive_at_ms: int | None = None

    def status(self) -> dict[str, Any]:
        """Current bounded diagnostics; nonce/session/credentials are never exposed."""
        return {
            "state": self._state, "last_error": self._last_error,
            "last_alive_at_ms": self._last_alive_at_ms,
            "running": self._task is not None and not self._task.done(),
        }

    def _nonce(self, reply: dict[str, Any], key: str) -> tuple[str, float]:
        """Validate server TTL using its clock, then use a local monotonic deadline."""
        challenge = reply.get(key)
        server_ms = reply.get("server_time_ms")
        expiry_ms = reply.get("challenge_expires_at_ms")
        if (
            not isinstance(challenge, str) or not 16 <= len(challenge) <= 512
            or any(ord(c) < 33 or ord(c) > 126 for c in challenge)
            or not valid_int(server_ms) or not valid_int(expiry_ms)
            or not 0 < expiry_ms - server_ms <= 120_000
        ):
            raise DeliveryError("heartbeat_challenge_invalid")
        return challenge, self._monotonic() + (expiry_ms - server_ms) / 1000

    async def _request(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        """Use a dedicated pool and a five-second total deadline, including response reads."""
        try:
            async with asyncio.timeout(self._timeout):
                if self._client is None:
                    self._client = httpx.AsyncClient(
                        timeout=self._timeout, follow_redirects=False, trust_env=False,
                        limits=httpx.Limits(max_connections=1, max_keepalive_connections=1),
                    )
                headers = self._transport.writer_headers()
                headers["Content-Type"] = "application/json"
                async with self._client.stream(
                    "POST", self._transport.base_url + path,
                    headers=headers, content=canonical_bytes(body), follow_redirects=False,
                ) as response:
                    if response.status_code in (401, 403):
                        raise DeliveryError("credentials_rejected", auth=True)
                    raw = bytearray()
                    async for chunk in response.aiter_bytes():
                        raw.extend(chunk)
                        if len(raw) > 16 * 1024:
                            raise DeliveryError("heartbeat_response_invalid")
                    reply = httpx.Response(
                        response.status_code,
                        headers={key: value for key, value in response.headers.items() if key.lower() in ("content-type", "retry-after")},
                        content=bytes(raw),
                    )
                check_http(reply, self._clock())
                return response_object(reply)
        except (TimeoutError, httpx.TimeoutException):
            raise DeliveryError("heartbeat_timeout") from None
        except (httpx.HTTPError, OSError, ValueError):
            raise DeliveryError("heartbeat_network_error") from None

    async def _handshake(self, stream_id: str) -> None:
        """Acquire a fresh challenge, explicitly without changing last-alive time."""
        reply = await self._request("/ingest/v2/heartbeat/session", {
            "protocol": PROTOCOL, "stream_id": stream_id,
            "writer_id": self._transport.writer_id, "boot_id": self.boot_id,
        })
        if (
            reply.get("protocol") != PROTOCOL or reply.get("stream_id") != stream_id
            or reply.get("boot_id") != self.boot_id
            or not isinstance(reply.get("session_id"), str)
            or not 1 <= len(reply["session_id"]) <= 256
            or any(ord(c) < 33 or ord(c) > 126 for c in reply["session_id"])
        ):
            raise DeliveryError("heartbeat_session_mismatch")
        challenge, deadline = self._nonce(reply, "challenge")
        self._session = {"session_id": reply["session_id"], "challenge": challenge}
        self._challenge_deadline = deadline
        self._sequence = 0
        self._state = "ready"
        self._last_error = None

    def _sample(self) -> tuple[dict[str, bool | None], dict[str, int | None]]:
        """Whitelist safe scalars from the current cache; never invoke database methods."""
        cached = self._status_cache()
        health = cached.get("health", {})
        delivery = cached.get("delivery", {})
        return (
            {key: health.get(key) if type(health.get(key)) is bool else None for key in HEALTH_FIELDS},
            {key: delivery.get(key) if valid_int(delivery.get(key), -1 if key == "applied_through_seq" else 0) else None for key in DELIVERY_FIELDS},
        )

    async def tick(self) -> bool:
        """Send one fresh sample, or perform one handshake; never replay old samples."""
        if self._stopping or self._semaphore.locked() or self._monotonic() < self._next_allowed:
            return False
        live = self._live
        if self._transport.pause_reason:
            if live is not None:
                live.invalidate()
            self._state = "paused"
            self._last_error = self._transport.pause_reason
            return False
        if not self._transport.registered:
            if live is not None:
                live.invalidate()
            self._state = "registration_required"
            return False
        async with self._semaphore:
            sent_live = False
            try:
                self._transport.writer_headers()  # Check shared auth/fencing pause first.
                identity = self._transport.identity
                assert identity is not None
                stream_id = identity["stream_id"]
                if live is not None:
                    live.kick(self._transport, self._monotonic)
                if self._session is None or self._monotonic() >= self._challenge_deadline:
                    self._session = None
                    await self._handshake(stream_id)
                    return False
                health, delivery = self._sample()
                session = self._session
                sequence = self._sequence
                sample = live.sample(self._clock, self._monotonic()) if live is not None else None
                body = {
                    "protocol": PROTOCOL, "stream_id": stream_id, "boot_id": self.boot_id,
                    "session_id": session["session_id"], "challenge": session["challenge"],
                    "heartbeat_seq": sequence, "generated_at_ms": int(self._clock() * 1000),
                    "uptime_ms": max(0, int((self._monotonic() - self._started_at) * 1000)),
                    "health": health, "delivery": delivery,
                }
                if sample is not None and sample["sampled_at_ms"] <= body["generated_at_ms"]:
                    body["live_streams"] = sample
                    sent_live = True
                reply = await self._request("/ingest/v2/heartbeat", body)
                if (
                    reply.get("protocol") != PROTOCOL or reply.get("stream_id") != stream_id
                    or reply.get("session_id") != session["session_id"]
                    or type(reply.get("heartbeat_seq")) is not int
                    or reply["heartbeat_seq"] != sequence or reply.get("status") != "alive"
                ):
                    raise DeliveryError("heartbeat_receipt_mismatch")
                challenge, deadline = self._nonce(reply, "next_challenge")
                if challenge == session["challenge"]:
                    raise DeliveryError("heartbeat_challenge_reused")
                self._session = {"session_id": session["session_id"], "challenge": challenge}
                self._challenge_deadline = deadline
                self._sequence += 1
                if live is not None and not sent_live:
                    live.require_plain = False
                self._state = "alive"
                self._last_error = None
                self._last_alive_at_ms = reply["server_time_ms"]
                return True
            except DeliveryError as exc:
                # A lost reply may have consumed the nonce: re-handshake, never replay it.
                self._session = None
                if live is not None:
                    if exc.auth or exc.fenced:
                        live.invalidate()
                    elif sent_live and exc.http_status == 422 and exc.code in _LIVE_SHAPE_REJECTIONS:
                        live.invalidate()
                        live.require_plain = True
                        live.probe_at = max(live.probe_at, self._monotonic() + _LIVE_SHAPE_COOLDOWN)
                self._transport.note_error(exc)
                self._last_error = exc.code
                self._state = "paused" if exc.auth or exc.fenced else "reconnecting"
                self._next_allowed = self._monotonic() + exc.retry_after_seconds
                return False
            except Exception:
                self._session = None
                if live is not None:
                    live.invalidate()
                self._state = "reconnecting"
                self._last_error = "heartbeat_internal_error"
                return False

    async def _run(self) -> None:
        """Monotonic cadence, skipping stale samples rather than building a backlog."""
        deadline = self._monotonic()
        while not self._stopping:
            await self.tick()
            deadline += self._interval
            now = self._monotonic()
            if deadline <= now:
                deadline = now + self._interval
            await asyncio.sleep(max(0, deadline - now))

    def start(self) -> None:
        """Register the worker with the framework task manager."""
        if self._task is not None and not self._task.done():
            return
        self._stopping = False
        self._task = get_task_manager().create_task(
            self._run(), name="telemetry_v2_heartbeat", daemon=True,
        ).task

    async def stop(self) -> None:
        """Cancel its network request and release only the heartbeat HTTP client."""
        self._stopping = True
        try:
            if self._task is not None:
                self._task.cancel()
                await asyncio.gather(self._task, return_exceptions=True)
        finally:
            self._task = None
            if self._live is not None:
                await self._live.stop()
            if self._client is not None:
                await self._client.aclose()
                self._client = None
            self._session = None
            self._state = "stopped"
