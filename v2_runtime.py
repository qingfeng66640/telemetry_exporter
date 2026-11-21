"""Reliable collection, first-send and retry lanes with auxiliary sealing/heartbeat."""

from __future__ import annotations

import asyncio
import math
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, TypeVar
from uuid import uuid4

from src.app.plugin_system.api.log_api import get_logger
from src.kernel.concurrency import get_task_manager

from .v2_heartbeat import HeartbeatWorker
from .v2_recovery import LEGACY_RECOVERY_ERROR_CONTRACT, RECOVERY_LIMIT, recovery_delay_ms
from .v2_source import SourceResetError, SourceUnavailable, V2SourceReader, safe_snapshot
from .v2_spool import DurableSpool
from .v2_transport import MAX_INTEGER, DeliveryError, V2Transport, retry_delay

T = TypeVar("T")
HEALTH_FRESHNESS_SECONDS = 120.0
logger = get_logger("telemetry_exporter.v2_runtime")


@dataclass
class _UploadSettlement:
    """Responsibility for exactly one locally claimed batch, never an arbitrary inflight."""

    batch: dict[str, Any]
    attempted_at_ms: int
    next_retry_at_ms: int
    resend_at_ms: int
    receipt: dict[str, Any] | None = None
    error: DeliveryError | None = None
    committed: bool = False


@dataclass
class _UploadLane:
    """Independent task/lock and settlement ownership for one delivery lane."""

    name: str
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    settlement: _UploadSettlement | None = None
    task: asyncio.Task[Any] | None = None


class SerialSpoolExecutor:
    """One off-loop SQLite owner; cancellation waits for settlement before releasing it."""

    def __init__(self) -> None:
        """Bound both submitted work and worker threads to one at a time."""
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="telemetry_v2_spool")
        self._lock = asyncio.Lock()
        self._closed = False

    async def run(self, operation: Callable[[], T]) -> T:
        """Wait through cancellation until a submitted transaction commits or rolls back."""
        async with self._lock:
            if self._closed:
                raise RuntimeError("spool_executor_closed")
            future = asyncio.get_running_loop().run_in_executor(self._executor, operation)
            cancelled = False
            while not future.done():
                try:
                    await asyncio.shield(future)
                except asyncio.CancelledError:
                    cancelled = True
                except Exception:
                    break
            # Retrieve errors even if the caller was cancelled, preventing orphan work.
            if cancelled:
                try:
                    future.result()
                finally:
                    raise asyncio.CancelledError
            return future.result()

    async def close(self) -> None:
        """Close after the final SQLite close operation has settled."""
        async with self._lock:
            self._closed = True
            self._executor.shutdown(wait=True, cancel_futures=False)


class V2Runtime:
    """Durable fixed 300-second windows; no old exporter or in-memory delta cursor."""

    def __init__(
        self, config: Any, *, source: V2SourceReader | None = None,
        snapshot_collector: Callable[[], Awaitable[dict[str, Any]]] | None = None,
        health_collector: Callable[[], Awaitable[dict[str, Any]]] | None = None,
        live_running_count: Callable[[], int | None] | None = None,
        transport: V2Transport | None = None,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
        spool_factory: Callable[..., DurableSpool] = DurableSpool,
    ) -> None:
        """Configure without opening either the statistics database or spool."""
        self._config = config
        self._delivery = config.delivery
        self._source = source or V2SourceReader()
        self._snapshot_collector = snapshot_collector
        self._health_collector = health_collector
        self._clock = clock
        self._monotonic = monotonic
        self._spool_factory = spool_factory
        self._serial: SerialSpoolExecutor | None = None
        self._spool: DurableSpool | None = None
        self._identity: dict[str, Any] | None = None
        self._delivery_cache: dict[str, Any] = {}
        self._cache_error: str | None = None
        self._identity_stale = False
        self._health: dict[str, Any] = {"watchdog_alive": None, "loop_running": None}
        self._health_observed_at: float | None = None
        self._source_state = "not_started"
        self._source_reset_pending = False
        self._lanes = {name: _UploadLane(name) for name in ("first_send", "retry")}
        self._last_error: str | None = None
        self._tasks: dict[str, asyncio.Task[Any]] = {}
        self._stop_task: asyncio.Task[Any] | None = None
        self._release_task: asyncio.Task[Any] | None = None
        self._releasing_for_restart = False
        self._restart_recovery_required = False
        self._collect_task: asyncio.Task[Any] | None = None
        self._collect_lock = asyncio.Lock()
        self._registration_lock = asyncio.Lock()
        self._recovery_lock = asyncio.Lock()
        self._recovery_task: asyncio.Task[Any] | None = None
        self._stopping = True
        self._registration_held = False
        self._registration_attempts = 0
        self._registration_retry_at_ms = 0
        self._registration_settlement: dict[str, Any] | None = None
        self._resume_registration_auth = False
        self.boot_id = str(uuid4())
        self.transport = transport or V2Transport(
            self._delivery.server_url, auth_header_name=config.delivery.auth_header_name,
            auth_token=config.delivery.auth_token,
            timeout_seconds=self._delivery.upload_timeout_seconds, clock=clock,
        )
        self.heartbeat = HeartbeatWorker(
            self.transport, self.heartbeat_cache, boot_id=self.boot_id,
            interval_seconds=self._delivery.heartbeat_interval_seconds,
            timeout_seconds=self._delivery.heartbeat_timeout_seconds,
            clock=clock, monotonic=monotonic, live_running_count=live_running_count,
        )

    def _now_ms(self) -> int:
        """Convert the floating host wall clock at observation time to wire milliseconds."""
        return int(self._clock() * 1000)

    def _refresh_sync(self) -> None:
        """Publish new cache mappings only after a completed serial spool operation."""
        assert self._spool is not None
        self._identity_stale = True
        self._identity = self._spool.identity()
        self._identity_stale = False
        if self._identity["source_reset_required"]:
            self._source_state = "reset_required"
            self._source_reset_pending = False
            self._delivery_cache = {
                **self._delivery_cache, "ready": False, "source_reset_required": True,
            }
        self._delivery_cache = self._spool.status()
        registration = self._delivery_cache["registration"]
        self._registration_held = registration["state"] in ("held", "fenced")
        self._registration_attempts = registration["attempts"]
        self._registration_retry_at_ms = registration["next_retry_at_ms"]
        self._cache_error = None

    async def _run_spool(self, operation: Callable[[], T]) -> T:
        """Use the sole SQLite worker and refresh cheap status before yielding ownership."""
        assert self._serial is not None

        def execute() -> T:
            """Keep refresh under the same owner even when the mutation reports failure."""
            try:
                result = operation()
            except BaseException:
                try:
                    self._refresh_sync()
                except Exception:
                    self._cache_error = "spool_cache_refresh_failed"
                raise
            try:
                self._refresh_sync()
            except Exception:
                self._cache_error = "spool_cache_refresh_failed"
                raise
            return result

        return await self._serial.run(execute)

    def _cache_snapshot_health(self, snapshot: dict[str, Any]) -> None:
        """Read only normalized available framework stats; unknown is never healthy."""
        runtime = snapshot.get("runtime")
        runtime = runtime if isinstance(runtime, dict) else {}
        for health_key, section, stat_key in (
            ("watchdog_alive", "watchdog", "thread_alive"),
            ("loop_running", "stream_loop_manager", "is_running"),
        ):
            envelope = runtime.get(section)
            value = None
            if isinstance(envelope, dict) and envelope.get("available") is True:
                stats = envelope.get("stats")
                if isinstance(stats, dict) and type(stats.get(stat_key)) is bool:
                    value = stats[stat_key]
            self._health[health_key] = value
        self._health_observed_at = self._monotonic()

    def heartbeat_cache(self) -> dict[str, Any]:
        """No await/DB: framework stats are cached, collector liveness includes its sleep."""
        collector = self._tasks.get("collect")
        fresh = (
            self._health_observed_at is not None
            and 0 <= self._monotonic() - self._health_observed_at < HEALTH_FRESHNESS_SECONDS
        )
        health = {
            **{key: value if fresh else None for key, value in self._health.items()},
            "collector_running": None if collector is None else not collector.done(),
        }
        return {"health": health, "delivery": dict(self._delivery_cache)}

    def status(self) -> dict[str, Any]:
        """Safe operational state; accurate plugin/service attribution is still unsupported."""
        return {
            "mode": "reliable_v2", "running": not self._stopping,
            "window_seconds": 300, "source_state": self._source_state,
            "attribution_status": "unknown", "attribution_complete": False,
            "last_error": self._last_error, "delivery": dict(self._delivery_cache),
            "cache_error": self._cache_error, "identity_stale": self._identity_stale,
            "restart_recovery_required": self._restart_recovery_required,
            "settlement_pending": any(lane.settlement is not None for lane in self._lanes.values()),
            "lanes": {
                name: {
                    "busy": lane.lock.locked(),
                    "settlement_pending": lane.settlement is not None,
                    "ack_pending": lane.settlement is not None and lane.settlement.receipt is not None,
                    "inflight_batches": self._delivery_cache.get(f"{name}_inflight_batches", 0),
                    "pending_batches": self._delivery_cache.get(f"{name}_pending_batches", 0),
                }
                for name, lane in self._lanes.items()
            },
            "transport": self.transport.status(), "heartbeat": self.heartbeat.status(),
            "tasks": {name: not task.done() for name, task in self._tasks.items()},
        }

    async def _baseline(self) -> None:
        """Create a first baseline only from the current source, never a legacy delta cache."""
        assert self._spool is not None
        if self._identity_stale:
            await self._run_spool(lambda: None)
        assert self._identity is not None
        if self._identity["source_reset_required"] or self._source_reset_pending:
            self._source_state = "reset_required"
            return
        if self._identity["source_cursor"] is not None:
            if self._source_state == "not_started":
                self._source_state = "ready"
            return
        try:
            async with asyncio.timeout(self._config.collector.source_timeout_seconds):
                cursor = await self._source.current_cursor()
        except (SourceUnavailable, TimeoutError):
            cursor = None
        except Exception:
            cursor = None
            self._last_error = "source_baseline_failed"
        # None means source unknown, not zero: spool must preserve that distinction.
        await self._run_spool(lambda: self._spool.bootstrap(cursor, self._now_ms()))
        self._source_state = "unavailable" if cursor is None else "ready"

    async def start(self) -> None:
        """Open only on explicit enabled start, then run three lanes plus seal/heartbeat."""
        if not self._stopping:
            return
        if not self._config.delivery.enabled:
            return
        from .lifecycle import recover_pending

        await recover_pending()
        if self._stop_task is not None or self._serial is not None or self._spool is not None:
            await self.stop()
        self._stop_task = None
        self._release_task = None
        self._releasing_for_restart = False
        self._restart_recovery_required = False
        self._serial = SerialSpoolExecutor()
        try:
            def open_spool() -> None:
                """Assign ownership before returning, including when start is cancelled."""
                self._spool = self._spool_factory(
                    Path(self._delivery.spool_path), max_bytes=self._delivery.max_bytes,
                    reserve_bytes=self._delivery.reserve_bytes, now=self._clock,
                )
                self._refresh_sync()

            await self._serial.run(open_spool)
            registration = self._delivery_cache["registration"]
            if registration["state"] in ("auth", "fenced"):
                self.transport.note_error(DeliveryError(
                    registration["error_code"], auth=registration["state"] == "auth",
                    fenced=registration["state"] == "fenced", held=registration["state"] == "fenced",
                    http_status=registration["http_status"],
                ))
            await self._baseline()
            self._stopping = False
            self.heartbeat.start()
            for name, operation, interval in (
                ("collect", self.collect_once, max(0.1, self._config.collector.interval_seconds)),
                ("seal", self.seal_once, 1.0),
                ("first_send", self.first_send_once, 0.5),
                ("retry", self.retry_once, 0.5),
            ):
                if name == "collect" and self._config.collector.interval_seconds <= 0:
                    continue
                self._tasks[name] = get_task_manager().create_task(
                    self._loop(name, operation, interval), name=f"telemetry_v2_{name}", daemon=True,
                ).task
        except BaseException:
            await self.stop()
            raise

    async def _persist_source_reset(self) -> None:
        """Latch source identity loss durably; transient local write failures retain responsibility."""
        assert self._spool is not None
        await self._run_spool(lambda: self._spool.mark_source_reset(self._now_ms()))
        self._source_reset_pending = False
        self._source_state = "reset_required"

    async def _mark_unavailable(self, reason: str) -> None:
        """Record coverage loss without inventing an observation or advancing a baseline."""
        assert self._spool is not None
        await self._run_spool(lambda: self._spool.mark_unavailable(self._now_ms(), reason))

    async def _observe(
        self, records: list[dict[str, Any]], cursor: int,
        snapshot: dict[str, Any], reasons: list[str], source_proof: dict[str, Any] | None = None,
    ) -> int:
        """Re-stamp and commit a capacity-bounded prefix with the exact source proof."""
        assert self._spool is not None

        def commit() -> int:
            """Spool serializes this against sealing and may further normalize its time."""
            observed_ms = self._now_ms()
            rows = [{**record, "observed_at_ms": observed_ms} for record in records]
            return self._spool.observe_prefix(
                rows, cursor, observed_at_ms=observed_ms,
                snapshot_metrics=snapshot, coverage_reasons=reasons, source_proof=source_proof,
            )

        return await self._run_spool(commit)

    async def collect_once(self, *, wait: bool = False) -> None:
        """Commit pages once; public callers can await a running collection without duplicating it."""
        busy = self._collect_lock.locked()
        if self._stopping or (busy and not wait):
            return
        async with self._collect_lock:
            if self._stopping or busy:
                return
            self._collect_task = asyncio.current_task()
            snapshot: dict[str, Any] = {}
            try:
                collector = self._snapshot_collector
                if self._source_state == "reset_required" and self._health_collector is not None:
                    collector = self._health_collector
                if collector is not None:
                    try:
                        async with asyncio.timeout(self._config.collector.source_timeout_seconds):
                            snapshot = safe_snapshot(await collector())
                    except Exception:
                        self._last_error = "snapshot_unavailable"
                self._cache_snapshot_health(snapshot)
                if self._identity_stale:
                    await self._run_spool(lambda: None)
                assert self._identity is not None
                if self._source_reset_pending:
                    await self._persist_source_reset()
                if self._identity["source_reset_required"]:
                    self._source_state = "reset_required"
                    return
                await self._baseline()
                cursor = self._identity["source_cursor"]
                if cursor is None:
                    self._source_state = "unavailable"
                    await self._mark_unavailable("source_unavailable")
                    return
                for _ in range(100):  # bounded work per collection, without losing any pages
                    if isinstance(self._source, V2SourceReader):
                        self._source.set_checkpoint(self._identity["source_proof"])
                    async with asyncio.timeout(self._config.collector.source_timeout_seconds):
                        page = await self._source.read_after(
                            cursor, self._identity["source_epoch"], self._now_ms(),
                            limit=self._delivery.source_page_size,
                        )
                    accepted = await self._observe(
                        page.records, page.next_cursor, snapshot,
                        ["source_gap"] if page.gap else [], page.source_proof,
                    )
                    cursor = self._identity["source_cursor"]
                    if accepted < len(page.records):
                        self._source_state = "partial"
                        self._last_error = "spool_capacity_partial"
                        return
                    self._source_state = "partial" if page.gap else "ready"
                    if page.complete:
                        return
            except SourceResetError:
                self._source_state = "reset_required"
                self._last_error = "source_reset_required"
                self._source_reset_pending = True
                await self._persist_source_reset()
            except (SourceUnavailable, TimeoutError) as exc:
                self._source_state = "unavailable"
                self._last_error = (
                    "source_anchor_unverifiable" if str(exc) == "source_anchor_unverifiable"
                    else "source_unavailable"
                )
                await self._mark_unavailable(self._last_error)
            except Exception:
                self._source_state = "reset_required" if self._source_reset_pending else "partial"
                self._last_error = "collection_failed"
                await self._mark_unavailable("collection_failed")
                raise
            finally:
                self._collect_task = None

    async def seal_once(self) -> None:
        """Seal UTC-aligned windows independently of ongoing source queries/network I/O."""
        if self._stopping:
            return
        assert self._spool is not None
        await self._run_spool(lambda: self._spool.seal_due(self._now_ms()))

    async def upload_once(self) -> None:
        """Compatibility step: settle one owner, else prefer fresh work, else retry.

        This delegates to the real lane locks and never creates a third sender.
        Periodic workers use the explicit lane entrypoints instead.
        """
        for lane in self._lanes.values():
            if lane.settlement is not None and not lane.lock.locked():
                await self._upload_once(lane)
                return
        name = "first_send" if self._delivery_cache.get("first_send_pending_batches", 0) else "retry"
        await self._upload_once(self._lanes[name])

    async def first_send_once(self) -> None:
        """Send at most one never-attempted batch, or settle this lane's prior claim."""
        await self._upload_once(self._lanes["first_send"])

    async def retry_once(self) -> None:
        """Prioritize an eligible historical gap before claiming ordinary retry work."""
        lane = self._lanes["retry"]
        deadline = self._delivery_cache.get("next_automatic_legacy_recovery_at_ms")
        if (lane.settlement is None and not lane.lock.locked()
                and deadline is not None and self._now_ms() >= deadline):
            await self._recover_held(limit=1, legacy=True, head_only=True)
        await self._upload_once(lane)
        await self.recovery_once()

    async def recovery_once(self) -> dict[str, Any]:
        """Recheck confirmed compatibility failures; legacy head recovery runs before retry claims."""
        return await self._recover_held(limit=1, legacy=False)

    async def recover_held(self, limit: int = 20) -> dict[str, Any]:
        """Explicitly inspect eligible legacy http_422 only; scheduling is not stored/applied."""
        if type(limit) is not int or not 1 <= limit <= RECOVERY_LIMIT:
            raise ValueError("recovery_limit")
        return await self._recover_held(limit=limit, legacy=True)

    def _recovery_summary(self, checked: int, scheduled: int, reasons: dict[str, int]) -> dict[str, Any]:
        """Report this pass's work and the cached total HELD count, without payload reads."""
        return {"checked": checked, "scheduled": scheduled,
                "still_held": self._delivery_cache.get("held_batches", 0),
                "reasons": reasons, "next_recovery_at_ms": self._delivery_cache.get("next_recovery_at_ms")}

    async def _recover_held(self, *, limit: int, legacy: bool, head_only: bool = False) -> dict[str, Any]:
        """Serialize recovery with its own lock and the existing sole SQLite executor."""
        if self._stopping or self._spool is None:
            return self._recovery_summary(0, 0, {"not_running": 1})
        if self.transport.pause_reason or self._registration_held:
            return self._recovery_summary(0, 0, {self.transport.pause_reason or "registration_held": 1})
        if head_only and self._delivery_cache.get("registration", {}).get("state") == "auth":
            return self._recovery_summary(0, 0, {"registration_auth": 1})
        if self._recovery_lock.locked():
            return self._recovery_summary(0, 0, {"recovery_busy": 1})
        async with self._recovery_lock:
            self._recovery_task = asyncio.current_task()
            try:
                return await self._recover_reserved(limit=limit, legacy=legacy, head_only=head_only)
            finally:
                self._recovery_task = None

    async def _recover_reserved(self, *, limit: int, legacy: bool, head_only: bool) -> dict[str, Any]:
        """Persist cooldown before network; cancellation leaves the reservation safely waiting."""
        assert self._spool is not None
        tickets = await self._run_spool(lambda: self._spool.reserve_recovery(
            self._now_ms(), limit=limit, legacy=legacy, head_only=head_only,
        ))
        if not tickets:
            return self._recovery_summary(0, 0, {"cooldown_or_ineligible": 1})
        scheduled = 0
        reasons: dict[str, int] = {}
        capability: dict[str, Any] | None = None
        capability_error: DeliveryError | None = None
        for ticket in tickets:
            terminal = compatibility = schedule = False
            try:
                requirements = await self._run_spool(lambda: self._spool.recovery_requirements(ticket))
            except ValueError:
                requirements = None
                terminal = True
                reason = "local_batch_invalid"
            else:
                reason = "state_changed"
            if requirements is not None:
                if capability is None and capability_error is None:
                    try:
                        capability = await self.transport.capabilities(refresh=True)
                    except DeliveryError as exc:
                        self.transport.note_error(exc)
                        capability_error = exc
                        if exc.retry_after_seconds > 0:
                            deadline = min(MAX_INTEGER, self._now_ms() + math.ceil(1000 * exc.retry_after_seconds))
                            await self._run_spool(lambda: self._spool.defer_recovery(tickets, deadline))
                if capability_error is not None:
                    reason = capability_error.code
                else:
                    assert capability is not None
                    if head_only and capability.get("error_contract") != LEGACY_RECOVERY_ERROR_CONTRACT:
                        reason = "receiver_error_contract_required"
                    else:
                        try:
                            self.transport.check_batch_capabilities(requirements, capability)
                        except DeliveryError as exc:
                            # A legacy probe missing a feature must keep its stronger gate on later checks.
                            reason, compatibility = exc.code, exc.compatibility and not head_only
                        else:
                            reason, schedule = "scheduled", True
            if self._stopping or self.transport.pause_reason:
                schedule = False
                reason = self.transport.pause_reason or "not_running"
            changed = await self._run_spool(lambda: self._spool.finish_recovery(
                ticket, self._now_ms(), schedule=schedule, reason=reason,
                compatibility=compatibility, terminal=terminal,
            ))
            if changed and schedule:
                scheduled += 1
            if changed and head_only and (terminal or self.transport.pause_reason):
                logger.warning(f"遥测历史批次恢复阻塞: seq={ticket['seq']}, reason={reason}")
            reasons[reason] = reasons.get(reason, 0) + 1
        return self._recovery_summary(len(tickets), scheduled, reasons)

    async def _settle_registration(self) -> None:
        """Retain the exact control-plane outcome until its serial metadata transaction succeeds."""
        pending = self._registration_settlement
        if pending is not None:
            assert self._spool is not None
            await self._run_spool(lambda: self._spool.finish_registration(**pending))
            self._registration_settlement = None

    async def _ensure_registered(self) -> bool:
        """Serialize registration, persist before HTTP, and recover only confirmed compatibility HELD."""
        async with self._registration_lock:
            await self._settle_registration()
            if (
                self._stopping or self.transport.pause_reason or self._registration_held
                or self._now_ms() < self._registration_retry_at_ms
            ):
                return False
            if self.transport.registered:
                return True
            assert self._spool is not None
            attempt = await self._run_spool(lambda: self._spool.reserve_registration(
                self._now_ms(), resume_auth=self._resume_registration_auth,
            ))
            if attempt is None:
                return False
            self._resume_registration_auth = False
            assert self._identity is not None
            try:
                await self.transport.register(self._identity)
            except DeliveryError as exc:
                self.transport.note_error(exc)
                self._last_error = exc.code
                self._registration_held = exc.held and not exc.compatibility
                delay_ms = recovery_delay_ms(attempt) if exc.compatibility else math.ceil(1000 * retry_delay(
                    attempt, base=self._delivery.retry_base_seconds, maximum=self._delivery.retry_max_seconds,
                ))
                deadline = min(MAX_INTEGER, self._now_ms() + max(delay_ms, math.ceil(1000 * exc.retry_after_seconds)))
                outcome = ("fenced" if exc.fenced else "auth" if exc.auth else
                           "compatibility" if exc.compatibility else "held" if exc.held else "retry")
                self._registration_settlement = {
                    "attempt": attempt, "outcome": outcome, "next_retry_at_ms": deadline,
                    "error_code": exc.code, "error_category": exc.category, "http_status": exc.http_status,
                }
                await self._settle_registration()
                return False
            self._registration_settlement = {"attempt": attempt, "outcome": "ready", "next_retry_at_ms": 0}
            await self._settle_registration()
            return True

    async def _upload_once(self, lane: _UploadLane) -> None:
        """Own one lane through claim, HTTP and settlement; never adopt another inflight."""
        if self._stopping or lane.lock.locked():
            return
        async with lane.lock:
            if self._stopping:
                return
            lane.task = asyncio.current_task()
            try:
                await self._advance_upload(lane)
            finally:
                lane.task = None

    async def _advance_upload(self, lane: _UploadLane) -> None:
        """Settle local responsibility before claiming a new batch in this lane."""
        assert self._spool is not None
        pending = lane.settlement
        if pending is not None:
            if not await self._settle_upload(lane):
                # First-send never retransmits. A verified ACK is only retried
                # locally, so subsequent network failures cannot downgrade it.
                if (
                    lane.name == "retry" and not pending.committed and pending.receipt is None
                    and pending.error is not None and not pending.error.held
                    and self._now_ms() >= pending.resend_at_ms
                    and await self._ensure_registered()
                ):
                    await self._send_owned(lane, pending)
            return
        if not await self._ensure_registered():
            return

        def claim() -> _UploadSettlement | None:
            """Retain responsibility inside the executor before cancellation is delivered."""
            now = self._now_ms()
            batch = self._spool.get_due(now, lane=lane.name)
            if batch is None:
                return None
            lane.settlement = _UploadSettlement(
                batch, now, now, now, error=DeliveryError("upload_interrupted"),
            )
            return lane.settlement

        pending = await self._run_spool(claim)
        if pending is not None:
            await self._send_owned(lane, pending)

    def _queue_attempt(self, pending: _UploadSettlement, error: DeliveryError) -> None:
        """Keep an exact retry decision in memory until SQLite accepts it."""
        now = self._now_ms()
        delay_ms = int(1000 * retry_delay(
            pending.batch["attempts"], error.retry_after_seconds,
            base=self._delivery.retry_base_seconds, maximum=self._delivery.retry_max_seconds,
        ))
        pending.resend_at_ms = now + max(1, delay_ms)
        # A failed retransmission cannot downgrade an already verified durable ACK.
        if pending.receipt is None:
            pending.attempted_at_ms = now
            pending.next_retry_at_ms = now + delay_ms
            pending.error = error
        self._last_error = error.code

    async def _send_owned(self, lane: _UploadLane, pending: _UploadSettlement) -> None:
        """Send only this claim's frozen bytes and retain its outcome before local writes."""
        try:
            receipt = await self.transport.upload(pending.batch)
        except asyncio.CancelledError:
            if not self._releasing_for_restart:
                self._queue_attempt(pending, DeliveryError("upload_cancelled"))
                await self._settle_upload(lane)
            raise
        except DeliveryError as exc:
            self.transport.note_error(exc)
            self._queue_attempt(pending, exc)
        except Exception:
            self._queue_attempt(pending, DeliveryError("upload_internal_error"))
        else:
            pending.receipt = receipt
            pending.error = None
            pending.resend_at_ms = self._now_ms() + int(1000 * self._delivery.upload_timeout_seconds)
        await self._settle_upload(lane)

    async def _settle_upload(self, lane: _UploadLane) -> bool:
        """Retry the same local ACK/attempt atomically, even while credentials are paused."""
        assert self._spool is not None
        pending = lane.settlement
        if pending is None:
            return True
        if self._releasing_for_restart:
            return False
        def commit() -> bool:
            """Record commit independently of later cache errors/caller cancellation."""
            if pending.receipt is not None:
                if not self._spool.acknowledge(pending.receipt):
                    return False
            else:
                assert pending.error is not None
                self._spool.record_attempt(
                    pending.batch["batch_id"], now_ms=pending.attempted_at_ms,
                    next_retry_at_ms=pending.next_retry_at_ms,
                    error_code=pending.error.code, held=pending.error.held,
                    expected_attempt=pending.batch["attempts"],
                    error_category=pending.error.category, http_status=pending.error.http_status,
                )
            pending.committed = True
            return True

        try:
            if not pending.committed and not await self._run_spool(commit):
                self._last_error = "local_receipt_rejected"
                return False
        except Exception:
            self._last_error = "local_settlement_failed"
            return False
        self._last_error = pending.error.code if pending.error else None
        lane.settlement = None
        error = pending.error
        if pending.batch.get("recovery_kind") == "legacy" and error is not None and (
            error.auth or error.fenced or (error.held and not error.compatibility)
        ):
            logger.warning(f"遥测历史批次重投停止: seq={pending.batch['seq']}, reason={error.code}")
        return True

    async def _loop(
        self, name: str, operation: Callable[[], Awaitable[None]], interval: float,
    ) -> None:
        """Run one bounded iteration at a time with monotonic scheduling and safe errors."""
        deadline = self._monotonic()
        while not self._stopping:
            try:
                await operation()
            except Exception:
                self._last_error = f"{name}_failed"
            deadline += interval
            now = self._monotonic()
            if deadline <= now:
                deadline = now + interval
            await asyncio.sleep(max(0, deadline - now))

    def resume_credentials(self) -> bool:
        """Explicit retry of configured credentials, never an automatic writer takeover."""
        if self._delivery_cache.get("registration", {}).get("state") == "fenced":
            return False
        resumed = self.transport.resume_credentials()
        if resumed:
            self._resume_registration_auth = True
        return resumed

    async def stop(self) -> None:
        """Settle cleanup despite caller/manager cancellation; a cancelled stop is re-entrant."""
        if self._releasing_for_restart:
            await self.release_for_restart()
            return
        self._stopping = True
        self._health = {"watchdog_alive": None, "loop_running": None}
        self._health_observed_at = None
        if self._stop_task is not None and self._stop_task.done():
            if self._stop_task.cancelled() or self._stop_task.exception() is not None:
                self._stop_task = None
        cancelled = False
        while True:
            if self._stop_task is None:
                self._stop_task = get_task_manager().create_task(
                    self._stop_resources(), name="telemetry_v2_stop", daemon=True,
                ).task
            assert self._stop_task is not None
            try:
                await asyncio.shield(self._stop_task)
                break
            except asyncio.CancelledError:
                if self._stop_task.cancelled():
                    # The manager may cancel before the cleanup coroutine even starts.
                    self._stop_task = None
                else:
                    cancelled = True
        if cancelled:
            raise asyncio.CancelledError

    async def release_for_restart(self) -> None:
        """Release resources without claiming memory-only outcomes were committed.

        Normal stop retains failed receipts. This explicit process-shutdown path
        instead leaves frozen batches in the original spool for idempotent replay.
        A running SQLite transaction must settle before its connection can close.
        """
        self._stopping = True
        self._releasing_for_restart = True
        self._health = {"watchdog_alive": None, "loop_running": None}
        self._health_observed_at = None
        task = self._release_task
        if task is None or (task.done() and (task.cancelled() or task.exception() is not None)):
            task = get_task_manager().create_task(
                self._release_resources(), name="telemetry_v2_release_for_restart", daemon=False,
            ).task
            assert task is not None
            self._release_task = task
        await self._await_cleanup(task)

    async def _release_resources(self) -> None:
        """Drain the previous stop before retiring uploads and persisting known registration decisions."""
        stop = self._stop_task
        if stop is not None and not stop.done():
            # Do not abandon a worker transaction or race a normal close already
            # submitted by stop; no new settlement starts after the release flag.
            try:
                await self._await_cleanup(stop)
            except BaseException:
                # An aggregated cancellation is also a completed stop attempt.
                pass
        await self._stop_resources(for_restart=True)
        self._restart_recovery_required = self._source_reset_pending or any(
            lane.settlement is not None and not lane.settlement.committed
            for lane in self._lanes.values()
        )
        # Only after confirmed close may live responsibility transfer to the
        # durable spool. No ACK, cursor, retry schedule or HELD state is rewritten.
        for lane in self._lanes.values():
            lane.settlement = None
        self._source_reset_pending = False
        if self._restart_recovery_required:
            self._last_error = "restart_recovery_required"

    @staticmethod
    async def _await_cleanup(future: asyncio.Future[T]) -> T:
        """Defer repeated cancellation of the cleanup coordinator until its step settles."""
        while not future.done():
            try:
                await asyncio.shield(future)
            except asyncio.CancelledError:
                if future.cancelled():
                    raise
            except Exception:
                break
        return future.result()

    async def _cleanup_step(self, operation: Callable[[], Awaitable[T]], name: str) -> T:
        """Give each asynchronous close step managed ownership independent of the coordinator."""
        async def execute() -> T:
            """Keep the awaited operation alive if telemetry_v2_stop is directly cancelled."""
            return await operation()

        task = get_task_manager().create_task(execute(), name=f"telemetry_v2_close_{name}", daemon=True).task
        assert task is not None
        return await self._await_cleanup(task)

    async def _settle_all_uploads(self) -> None:
        """Try both owners even when an independent lane fails or is cancelled."""
        errors: list[BaseException] = []
        for lane in self._lanes.values():
            if lane.settlement is not None:
                async def settle(owner: _UploadLane = lane) -> bool:
                    """Bind this lane before scheduling its managed cleanup step."""
                    return await self._settle_upload(owner)

                try:
                    if not await self._cleanup_step(settle, lane.name + "_settlement"):
                        errors.append(RuntimeError("local_settlement_failed"))
                except BaseException as exc:
                    errors.append(exc)
        self._raise_cleanup_errors(errors)

    @staticmethod
    def _raise_cleanup_errors(errors: list[BaseException]) -> None:
        """Preserve a single original error, aggregating only independent failures."""
        if len(errors) == 1:
            raise errors[0]
        if errors:
            raise BaseExceptionGroup("telemetry_cleanup_failed", errors)

    async def _stop_resources(self, *, for_restart: bool = False) -> None:
        """Attempt independent shutdown stages and retain every unclosed handle."""
        errors: list[BaseException] = []

        async def attempt(operation: Callable[[], Awaitable[Any]], name: str) -> bool:
            """Do not let unrelated cleanup errors skip delivery responsibility."""
            try:
                await self._cleanup_step(operation, name)
                return True
            except BaseException as exc:
                errors.append(exc)
                return False

        tasks = set(self._tasks.values())
        tasks.update(lane.task for lane in self._lanes.values() if lane.task is not None)
        if self._collect_task is not None:
            tasks.add(self._collect_task)
        if self._recovery_task is not None:
            tasks.add(self._recovery_task)
        tasks.discard(asyncio.current_task())
        for task in tasks:
            task.cancel()
        await attempt(self.heartbeat.stop, "heartbeat")
        if tasks:
            await self._await_cleanup(asyncio.gather(*tasks, return_exceptions=True))
        self._tasks.clear()
        if self._registration_settlement is not None:
            # A known rejection/deadline cannot be reconstructed from a checking reservation.
            # Settle even on explicit retirement; keep spool ownership if the write still fails.
            await attempt(self._settle_registration, "registration_settlement")
        if not for_restart and not self._releasing_for_restart:
            if self._source_reset_pending:
                await attempt(self._persist_source_reset, "source_reset")
            await attempt(self._settle_all_uploads, "settlements")
        await attempt(self.transport.close, "transport")
        # Retain SQLite for unresolved delivery/reset responsibility, not for an
        # unrelated heartbeat or HTTP close error.
        unresolved = self._registration_settlement is not None or self._source_reset_pending or any(
            lane.settlement is not None for lane in self._lanes.values()
        )
        serial, spool = self._serial, self._spool
        if serial is not None and self._registration_settlement is None and (for_restart or not unresolved):
            if spool is not None and await attempt(lambda: serial.run(spool.close), "spool"):
                self._spool = None
            if self._spool is None and await attempt(serial.close, "executor"):
                self._serial = None
        self._raise_cleanup_errors(errors)
