"""Read-only LLM event observation and independent durable, non-billing delivery."""
from __future__ import annotations

import asyncio
import math
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Awaitable, Callable, TypeVar
from uuid import uuid4

from src.kernel.concurrency import get_task_manager

from .observation_codec import make_observation, milliseconds, validate_receipt
from .observation_store import ObservationStore, ObservationStoreError, safe_code
from .v2_codec import MAX_INTEGER, ProtocolError, parse_json
from .v2_transport import DeliveryError, retry_delay

T = TypeVar("T")
Sender = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]
EVENT_KINDS = {
    "before_llm_request": "llm_before", "after_llm_request": "llm_after",
    "on_llm_request_failed": "llm_failed",
}


class _Serial:
    """One submitted SQLite operation, one worker thread, cancellation-safe draining."""

    def __init__(self) -> None:
        """Avoid an unbounded executor submission queue."""
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="telemetry_observations")
        self._lock = asyncio.Lock()
        self._closed = False

    async def run(self, operation: Callable[[], T]) -> T:
        """Keep ownership until the underlying transaction finishes, even on cancel."""
        async with self._lock:
            if self._closed:
                raise ObservationStoreError("observation_worker_closed")
            future = asyncio.get_running_loop().run_in_executor(self._executor, operation)
            cancelled = False
            while not future.done():
                try:
                    await asyncio.shield(future)
                except asyncio.CancelledError:
                    cancelled = True
                except Exception:
                    break
            if cancelled:
                # Retrieve exceptions but never replace caller cancellation with raw I/O errors.
                if not future.cancelled():
                    future.exception()
                raise asyncio.CancelledError
            return future.result()

    async def close(self) -> None:
        """Shutdown only after all submitted work is drained."""
        async with self._lock:
            self._closed = True
            self._executor.shutdown(wait=True)


async def _settle(task: asyncio.Task[T]) -> tuple[T, bool]:
    """Shield a managed lifecycle task from repeated caller cancellation."""
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.cancelled():
                raise
            cancelled = True
        except Exception:
            break
    return task.result(), cancelled


class ObservationRuntime:
    """Own observation subscriptions, a private outbox and an independent sender.

    sender receives the frozen envelope and returns an exact receipt, only after
    validating HTTP 200/201. It enforces shared auth pause and capabilities; can_send
    is checked before each send and defaults to false. No fact-lane locks are used.
    Event observations cannot establish billing attribution or stream completion.
    """

    def __init__(
        self, path: str | Path, maxbytes: int, *, now: Callable[[], float] = time.time,
        sender: Sender | None = None, can_send: Callable[[], bool] | None = None,
        event_api: Any = None, task_manager: Any = None, interval_seconds: float = 1,
    ) -> None:
        """Configure dependencies without opening files or touching the live event bus."""
        if type(interval_seconds) not in (int, float) or not math.isfinite(interval_seconds) or interval_seconds <= 0:
            raise ValueError("invalid_observation_interval")
        self._path, self._maxbytes = Path(path), maxbytes
        self._now, self._sender = now, sender
        self._can_send = can_send or (lambda: False)
        self._api, self._manager = event_api, task_manager
        self._interval = interval_seconds
        self._serial: _Serial | None = None
        self._store: ObservationStore | None = None
        self._lifecycle = asyncio.Lock()
        self._subscription_lock = asyncio.Lock()
        self._delivery_lock = asyncio.Lock()
        self._temporary_id: str | None = None
        self._generation = 0
        self._probe_event = "telemetry_exporter:observation_probe:" + str(uuid4())
        self._probe_seen = 0
        self._healthy = False
        self._accepting = False
        self._stopping = False
        self._active_captures = 0
        self._idle = asyncio.Event()
        self._idle.set()
        self._loop_task: asyncio.Task[Any] | None = None
        self._error: str | None = None
        self._cache: dict[str, Any] = {}
        self._cache_available = False
        self._rejected = {"invalid": 0, "busy": 0, "not_running": 0, "write_failed": 0}

    def _task(self, operation: Awaitable[T], name: str) -> asyncio.Task[T]:
        """Create every background/lifecycle task through the framework TaskManager."""
        manager = self._manager or get_task_manager()
        try:
            return manager.create_task(operation, name="telemetry_observations_" + name, daemon=True).task
        except BaseException:
            if hasattr(operation, "close"):
                operation.close()
            raise

    def _events(self) -> Any:
        """Resolve the public plugin event API lazily, allowing isolated tests."""
        if self._api is None:
            from src.app.plugin_system.api import event_api
            self._api = event_api
        return self._api

    async def _db(self, operation: Callable[[ObservationStore], T]) -> T:
        """Run and refresh cheap metadata on the sole off-loop SQLite worker."""
        if self._serial is None:
            raise ObservationStoreError("observation_not_started")

        def execute() -> T:
            """Keep status refresh serialized with the transaction it describes."""
            if self._store is None:
                raise ObservationStoreError("observation_not_started")
            try:
                return operation(self._store)
            finally:
                try:
                    self._cache = self._store.status()
                    self._cache_available = True
                except Exception:
                    # A status read failure cannot turn a committed row into not-admitted.
                    self._cache_available = False

        return await self._serial.run(execute)

    async def start(self) -> bool:
        """Open/recover, subscribe idempotently and start the independent managed lane."""
        async with self._lifecycle:
            task = self._task(self._start(), "start")
            result, cancelled = await _settle(task)
            if cancelled:
                await _settle(self._task(self._stop(), "cancelled_start"))
                raise asyncio.CancelledError
            return result

    async def _start(self) -> bool:
        """Initialize resources in dependency order; expose degraded subscription state."""
        if self._store is None:
            self._serial = _Serial()

            def open_store() -> None:
                """Publish ownership only after successful SQLite recovery."""
                self._store = ObservationStore(self._path, self._maxbytes)
                try:
                    self._cache = self._store.status()
                    self._cache_available = True
                except Exception:
                    self._cache_available = False

            try:
                await self._serial.run(open_store)
            except Exception:
                self._error = "local_store_error"
                await self._serial.close()
                self._serial = None
                return False
        self._accepting, self._stopping = True, False
        await self.ensure_active()
        if self._loop_task is None or self._loop_task.done():
            self._loop_task = self._task(self._loop(), "delivery")
        return self._healthy

    async def ensure_active(self) -> bool:
        """Probe only our private event; never fabricate an LLM request or metadata."""
        async with self._subscription_lock:
            if not self._accepting or self._stopping:
                return False
            api = self._events()
            if self._temporary_id is not None:
                before = self._probe_seen
                try:
                    await api.publish_event(self._probe_event, {})
                    self._healthy = self._probe_seen > before
                except Exception:
                    self._healthy = False
                if self._healthy:
                    return True
                try:
                    await api.unregister_temporary_handler(self._temporary_id)
                except Exception:
                    # Retain the ID for retry instead of leaking another registration.
                    self._generation += 1
                    self._error = "subscription_unavailable"
                    return False
                self._temporary_id = None
            self._generation += 1
            generation = self._generation

            async def callback(event_name: str, params: dict[str, Any]) -> tuple[Any, dict[str, Any]]:
                """Project without mutating params; stale subscriptions are harmless."""
                if generation == self._generation and self._accepting:
                    if event_name == self._probe_event:
                        self._probe_seen += 1
                    elif event_name in EVENT_KINDS:
                        await self.capture_event(EVENT_KINDS[event_name], params)
                return api.EventDecision.PASS, params

            try:
                self._temporary_id = await api.create_temporary_handler(
                    [*EVENT_KINDS, self._probe_event], callback, priority=-200,
                )
                before = self._probe_seen
                await api.publish_event(self._probe_event, {})
                self._healthy = self._probe_seen > before
            except Exception:
                self._healthy = False
            if not self._healthy:
                self._error = "subscription_unavailable"
            return self._healthy

    async def capture_event(self, kind: str, params: dict[str, Any]) -> dict[str, Any]:
        """Durably capture one event; return explicit admission, never a guessed match."""
        if kind not in ("llm_before", "llm_after", "llm_failed"):
            self._rejected["invalid"] += 1
            return {"admitted": False, "durable": False, "reason": "invalid_observation"}
        return await self._capture(kind, params)

    async def capture_log_snapshot(self, snapshot: dict[str, Any]) -> dict[str, Any]:
        """Persist only an already-received counter snapshot, including its epoch."""
        return await self._capture("log_counts", snapshot)

    async def _capture(self, kind: str, source: Any) -> dict[str, Any]:
        """Bound concurrent admissions before projection; wait for local commit only."""
        if not self._accepting:
            self._rejected["not_running"] += 1
            return {"admitted": False, "durable": False, "reason": "observation_not_started"}
        if self._active_captures >= 16:
            self._rejected["busy"] += 1
            return {"admitted": False, "durable": False, "reason": "observation_busy"}
        self._active_captures += 1
        self._idle.clear()
        try:
            stamp = milliseconds(self._now())
            if stamp is None:
                raise ProtocolError("invalid_observation_clock")
            record = make_observation(kind, source, stamp)
            result = await self._db(lambda store: store.admit(record))
            if not result["admitted"]:
                self._error = result["reason"]
            return result
        except ProtocolError:
            self._rejected["invalid"] += 1
            self._error = "invalid_observation"
        except Exception:
            self._rejected["write_failed"] += 1
            self._error = "local_store_error"
        finally:
            self._active_captures -= 1
            if not self._active_captures:
                self._idle.set()
        return {"admitted": False, "durable": False, "reason": self._error}

    def status(self) -> dict[str, Any]:
        """Return bounded cached status without synchronous SQLite work on the loop."""
        return {
            **self._cache, "running": self._accepting, "store_available": self._store is not None,
            "subscription_healthy": self._healthy, "status_current": self._cache_available,
            "last_error": self._error, "capture_not_admitted": dict(self._rejected),
            "capture_not_admitted_scope": "runtime_instance", "billing": False,
            "association": "unlinked_event_observations",
            "coverage": "received_events_and_persisted_snapshots_only",
        }

    async def list_observations(
        self, limit: int = 20, cursor: str | None = None, kind: str | None = None,
    ) -> dict[str, Any]:
        """Expose a bounded local-admin page, never arbitrary source objects."""
        return await self._db(lambda store: store.list_observations(limit, cursor, kind))

    async def retry(self, observation_id: str | None = None) -> dict[str, Any]:
        """Explicitly release held items; sender still controls global pause/capability."""
        count = await self._db(lambda store: store.retry(observation_id))
        return {"retried": count, "billing": False}

    async def _settle_failure(
        self, observation_id: str, code: str, due: float, *, held: bool = False,
    ) -> None:
        """Persist a received failure/Retry-After even if cancellation hits queue admission."""
        operation = self._task(self._db(
            lambda store: store.failed(observation_id, code, due, held=held),
        ), "retry_settlement")
        _, cancelled = await _settle(operation)
        if cancelled:
            raise asyncio.CancelledError

    async def deliver_once(self) -> bool:
        """Send at most one due observation on a lane independent of fact delivery."""
        if self._sender is None or not self._accepting or self._stopping:
            return False
        async with self._delivery_lock:
            try:
                if self._can_send() is not True:
                    return False
                now = self._now()
                item = await self._db(lambda store: store.next_due(now))
                if item is None or self._can_send() is not True:
                    return False
                try:
                    receipt = await self._sender(parse_json(item["body"]))
                    # The transport has already restricted HTTP status to 200/201.
                    if not validate_receipt(200, receipt, item["observation_id"], item["payload_sha256"]):
                        raise DeliveryError("receipt_mismatch")
                except DeliveryError as exc:
                    code = safe_code(exc.code)
                    delay = exc.retry_after_seconds
                    if type(delay) not in (int, float) or not math.isfinite(delay) or delay < 0:
                        delay = 0
                    due = min(MAX_INTEGER, self._now() + retry_delay(item["attempts"] + 1, delay))
                    held = exc.held or exc.fenced
                    await self._settle_failure(item["observation_id"], code, due, held=held)
                    self._error = code
                    return False
                except Exception:
                    due = min(MAX_INTEGER, self._now() + retry_delay(item["attempts"] + 1))
                    await self._settle_failure(item["observation_id"], "network_error", due)
                    self._error = "network_error"
                    return False
                acknowledged = await self._db(lambda store: store.acknowledge(
                    item["observation_id"], item["payload_sha256"], 200, receipt,
                ))
                self._error = None if acknowledged else "receipt_mismatch"
                return acknowledged
            except Exception:
                self._error = "local_store_error"
                return False

    async def _loop(self) -> None:
        """Retry locally and maintain subscription health; never block the facts lane."""
        while not self._stopping:
            try:
                await self.ensure_active()
                await self.deliver_once()
            except Exception:
                self._error = "observation_worker_error"
            await asyncio.sleep(self._interval)

    async def stop(self) -> None:
        """Unsubscribe, settle captures/transactions and release ownership on cancellation."""
        async with self._lifecycle:
            _, cancelled = await _settle(self._task(self._stop(), "stop"))
            if cancelled:
                raise asyncio.CancelledError

    async def _stop(self) -> None:
        """Keep the store alive until all already-accepted samples have settled."""
        self._stopping = True
        task, self._loop_task = self._loop_task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        unsubscribe_failed = False
        async with self._subscription_lock:
            temporary_id = self._temporary_id
            if temporary_id is not None:
                try:
                    await self._events().unregister_temporary_handler(temporary_id)
                except Exception:
                    self._error = "subscription_unavailable"
                    unsubscribe_failed = True
                else:
                    self._temporary_id = None
            self._generation += 1
            self._accepting, self._healthy = False, False
        await self._idle.wait()
        if unsubscribe_failed:
            raise ObservationStoreError("observation_unsubscribe_failed")
        async with self._delivery_lock:
            if self._serial is not None:
                if self._store is not None:
                    # Refresh failure must not block retrying an earlier failed close.
                    await self._db(lambda store: None)
                    await self._serial.run(self._store.close)
                    self._store = None
                await self._serial.close()
                self._serial = None
