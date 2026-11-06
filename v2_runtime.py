"""Local reliable delivery runtime with separate collect/seal/upload/heartbeat tasks."""

from __future__ import annotations

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, TypeVar
from uuid import uuid4

from src.kernel.concurrency import get_task_manager

from .v2_heartbeat import HeartbeatWorker
from .v2_source import SourceResetError, SourceUnavailable, V2SourceReader, safe_snapshot
from .v2_spool import DurableSpool
from .v2_transport import DeliveryError, V2Transport, retry_delay

T = TypeVar("T")
HEALTH_FRESHNESS_SECONDS = 120.0


@dataclass
class _UploadSettlement:
    """Responsibility for exactly one locally claimed batch, never an arbitrary inflight."""

    batch: dict[str, Any]
    attempted_at_ms: int
    next_retry_at_ms: int
    resend_at_ms: int
    receipt: dict[str, Any] | None = None
    error: DeliveryError | None = None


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
        self._health: dict[str, Any] = {"watchdog_alive": None, "loop_running": None}
        self._health_observed_at: float | None = None
        self._source_state = "not_started"
        self._source_reset_pending = False
        self._upload_settlement: _UploadSettlement | None = None
        self._last_error: str | None = None
        self._tasks: dict[str, asyncio.Task[Any]] = {}
        self._stop_task: asyncio.Task[Any] | None = None
        self._collect_lock = asyncio.Lock()
        self._upload_lock = asyncio.Lock()
        self._stopping = True
        self._registration_held = False
        self._registration_attempts = 0
        self._registration_retry_at_ms = 0
        self.boot_id = str(uuid4())
        self.transport = transport or V2Transport(
            self._delivery.server_url, auth_header_name=config.exporter.auth_header_name,
            auth_token=config.exporter.auth_token,
            timeout_seconds=self._delivery.upload_timeout_seconds, clock=clock,
        )
        self.heartbeat = HeartbeatWorker(
            self.transport, self.heartbeat_cache, boot_id=self.boot_id,
            interval_seconds=self._delivery.heartbeat_interval_seconds,
            timeout_seconds=self._delivery.heartbeat_timeout_seconds,
            clock=clock, monotonic=monotonic,
        )

    def _now_ms(self) -> int:
        """Convert the floating host wall clock at observation time to wire milliseconds."""
        return int(self._clock() * 1000)

    def _refresh_sync(self) -> None:
        """Publish new cache mappings only after a completed serial spool operation."""
        assert self._spool is not None
        self._identity = self._spool.identity()
        self._delivery_cache = self._spool.status()
        if self._identity["source_reset_required"]:
            self._source_state = "reset_required"
            self._source_reset_pending = False

    async def _run_spool(self, operation: Callable[[], T]) -> T:
        """Use the sole SQLite worker and refresh cheap status before yielding ownership."""
        assert self._serial is not None

        def execute() -> T:
            """Keep refresh under the same owner even when the mutation reports failure."""
            try:
                return operation()
            finally:
                if self._spool is not None:
                    self._refresh_sync()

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
            "settlement_pending": self._upload_settlement is not None,
            "transport": self.transport.status(), "heartbeat": self.heartbeat.status(),
            "tasks": {name: not task.done() for name, task in self._tasks.items()},
        }

    async def _baseline(self) -> None:
        """Create a first baseline only from the current source, never a legacy delta cache."""
        assert self._spool is not None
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
        """Open the spool only on explicit enabled start, then start four independent workers."""
        if not self._stopping:
            return
        if not self._config.exporter.enabled:
            return
        if self._stop_task is not None:
            await self.stop()
        self._stop_task = None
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
            await self._baseline()
            self._stopping = False
            self.heartbeat.start()
            for name, operation, interval in (
                ("collect", self.collect_once, max(0.1, self._config.collector.interval_seconds)),
                ("seal", self.seal_once, 1.0),
                ("upload", self.upload_once, 0.5),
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
        snapshot: dict[str, Any], reasons: list[str],
    ) -> None:
        """Re-stamp each newly read page immediately before its serial observation commit."""
        assert self._spool is not None

        def commit() -> None:
            """Spool serializes this against sealing and may further normalize its time."""
            observed_ms = self._now_ms()
            rows = [{**record, "observed_at_ms": observed_ms} for record in records]
            self._spool.observe(
                rows, cursor, observed_at_ms=observed_ms,
                snapshot_metrics=snapshot, coverage_reasons=reasons,
            )

        await self._run_spool(commit)

    async def collect_once(self, *, wait: bool = False) -> None:
        """Commit pages once; public callers can await a running collection without duplicating it."""
        busy = self._collect_lock.locked()
        if self._stopping or (busy and not wait):
            return
        async with self._collect_lock:
            if self._stopping or busy:
                return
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
                    async with asyncio.timeout(self._config.collector.source_timeout_seconds):
                        page = await self._source.read_after(
                            cursor, self._identity["source_epoch"], self._now_ms(),
                            limit=self._delivery.source_page_size,
                        )
                    await self._observe(page.records, page.next_cursor, snapshot, ["source_gap"] if page.gap else [])
                    cursor = page.next_cursor
                    self._source_state = "partial" if page.gap else "ready"
                    if page.complete:
                        return
            except SourceResetError:
                self._source_state = "reset_required"
                self._last_error = "source_reset_required"
                self._source_reset_pending = True
                await self._persist_source_reset()
            except (SourceUnavailable, TimeoutError):
                self._source_state = "unavailable"
                self._last_error = "source_unavailable"
                await self._mark_unavailable("source_unavailable")
            except Exception:
                self._source_state = "reset_required" if self._source_reset_pending else "partial"
                self._last_error = "collection_failed"
                await self._mark_unavailable("collection_failed")
                raise

    async def seal_once(self) -> None:
        """Seal UTC-aligned windows independently of ongoing source queries/network I/O."""
        if self._stopping:
            return
        assert self._spool is not None
        await self._run_spool(lambda: self._spool.seal_due(self._now_ms()))

    async def upload_once(self) -> None:
        """Settle our prior claim first; local write errors never orphan an inflight batch."""
        if self._stopping or self._upload_lock.locked():
            return
        async with self._upload_lock:
            assert self._spool is not None
            assert self._identity is not None
            if self._upload_settlement is not None:
                pending = self._upload_settlement
                if not await self._settle_upload():
                    # Only our own completed HTTP attempt can be resent; never reap
                    # another inflight or overlap a normal request behind this lock.
                    if (
                        not self.transport.pause_reason and not self._registration_held
                        and self._now_ms() >= pending.resend_at_ms
                        and (pending.error is None or not pending.error.held)
                    ):
                        await self._send_owned(pending)
                    return
            if (
                self.transport.pause_reason or self._registration_held
                or self._now_ms() < self._registration_retry_at_ms
            ):
                return
            if not self.transport.registered:
                try:
                    await self.transport.register(self._identity)
                    self._registration_attempts = 0
                except DeliveryError as exc:
                    self.transport.note_error(exc)
                    self._last_error = exc.code
                    self._registration_held = exc.held
                    self._registration_attempts += 1
                    self._registration_retry_at_ms = self._now_ms() + int(1000 * retry_delay(
                        self._registration_attempts, exc.retry_after_seconds,
                        base=self._delivery.retry_base_seconds, maximum=self._delivery.retry_max_seconds,
                    ))
                    return

            def claim() -> _UploadSettlement | None:
                """Retain ownership before the executor can deliver caller cancellation."""
                now = self._now_ms()
                batch = self._spool.get_due(now)
                if batch is None:
                    return None
                self._upload_settlement = _UploadSettlement(
                    batch, now, now, now, error=DeliveryError("upload_interrupted"),
                )
                return self._upload_settlement

            pending = await self._run_spool(claim)
            if pending is not None:
                await self._send_owned(pending)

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

    async def _send_owned(self, pending: _UploadSettlement) -> None:
        """Send only this claim's frozen bytes and retain its outcome before local writes."""
        try:
            receipt = await self.transport.upload(pending.batch)
        except asyncio.CancelledError:
            self._queue_attempt(pending, DeliveryError("upload_cancelled"))
            await self._settle_upload()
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
        await self._settle_upload()

    async def _settle_upload(self) -> bool:
        """Retry the same local ACK/attempt atomically, even while credentials are paused."""
        assert self._spool is not None
        pending = self._upload_settlement
        if pending is None:
            return True
        try:
            if pending.receipt is not None:
                acknowledged = await self._run_spool(lambda: self._spool.acknowledge(pending.receipt))
                if not acknowledged:
                    pending.receipt = None
                    self._queue_attempt(pending, DeliveryError("local_receipt_rejected", held=True))
                    return False
            else:
                assert pending.error is not None
                await self._run_spool(lambda: self._spool.record_attempt(
                    pending.batch["batch_id"], now_ms=pending.attempted_at_ms,
                    next_retry_at_ms=pending.next_retry_at_ms,
                    error_code=pending.error.code, held=pending.error.held,
                ))
        except Exception:
            self._last_error = "local_settlement_failed"
            return False
        self._last_error = pending.error.code if pending.error else None
        self._upload_settlement = None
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
        return self.transport.resume_credentials()

    async def stop(self) -> None:
        """Settle cleanup despite caller/manager cancellation; a cancelled stop is re-entrant."""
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

    async def _stop_resources(self) -> None:
        """Always settle writer work, close SQLite, then shut down its actual thread worker."""
        for task in self._tasks.values():
            task.cancel()
        try:
            try:
                await self._cleanup_step(self.heartbeat.stop, "heartbeat")
            finally:
                if self._tasks:
                    await self._await_cleanup(asyncio.gather(*self._tasks.values(), return_exceptions=True))
                self._tasks.clear()
            if self._source_reset_pending:
                await self._cleanup_step(self._persist_source_reset, "source_reset")
            if self._upload_settlement is not None:
                await self._cleanup_step(self._settle_upload, "settlement")
        finally:
            try:
                await self._cleanup_step(self.transport.close, "transport")
            finally:
                serial, spool = self._serial, self._spool
                if serial is not None:
                    try:
                        if spool is not None:
                            await self._cleanup_step(lambda: serial.run(spool.close), "spool")
                    finally:
                        self._spool = None
                        self._upload_settlement = None
                        try:
                            await self._cleanup_step(serial.close, "executor")
                        finally:
                            self._serial = None
