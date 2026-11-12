"""Plugin-owned cleanup anchors surviving task cleanup and package purge.

TaskManager owns execution, not the lifetime of failed resource owners. A
separately named, data-only module in sys.modules retains unresolved Hubs. The
framework purges only the telemetry_exporter package prefix; this private
anchor is intentionally outside it and is removed after the last owner retires.
No core objects are modified and the anchor runs no tasks or retry loops.
"""

from __future__ import annotations

import asyncio
import sys
from types import ModuleType
from typing import Any

from src.kernel.concurrency import get_task_manager

OWNER_TASK_NAME = "telemetry_exporter_pending_cleanup"
_OWNER_KEY = "telemetry_exporter_cleanup_owner_v1"
_RETRY_INTERVAL_SECONDS = 1.0
_REGISTRY_MODULE = "_neo_mofox_telemetry_exporter_cleanup_registry_v1"


def _registry(*, create: bool = False) -> dict[int, Any] | None:
    """Locate the plugin-owned process anchor without retaining the plugin package."""
    anchor = sys.modules.get(_REGISTRY_MODULE)
    if anchor is None:
        if not create:
            return None
        anchor = ModuleType(_REGISTRY_MODULE, "Pending telemetry cleanup owners; no executable code.")
        vars(anchor)["owners"] = {}
        sys.modules[_REGISTRY_MODULE] = anchor
    owners = vars(anchor).get("owners")
    if not isinstance(owners, dict):
        raise RuntimeError("telemetry_cleanup_registry_conflict")
    return owners


class _CleanupOwner:
    """Strong owner anchored independently of task metadata and plugin globals."""

    def __init__(self, hub: Any) -> None:
        """Capture one stopped Hub and serialize manual/background recovery."""
        self.hub = hub
        self.retired = False
        self.lock = asyncio.Lock()
        self._started = False
        self._releasing = False
        self._release_task: asyncio.Task[Any] | None = None

    async def retry(self) -> None:
        """Retire only after every required stop stage confirms success."""
        async with self.lock:
            if not self.retired:
                if self._releasing and self._release_task is not None and not self._release_task.done():
                    raise RuntimeError("telemetry_restart_release_pending")
                await self.hub.stop()
                self._retire()

    async def run(self) -> None:
        """Retry only while the host has not cancelled this owner."""
        self._started = True
        try:
            while not self.retired:
                try:
                    await self.retry()
                except BaseException as exc:
                    current = asyncio.current_task()
                    if current is not None and current.cancelling():
                        # A cancellation-safe stop may finish its SQLite worker
                        # and then raise the write error instead of CancelledError.
                        raise asyncio.CancelledError
                    if not isinstance(exc, Exception):
                        raise
                    await asyncio.sleep(_RETRY_INTERVAL_SECONDS)
        except asyncio.CancelledError:
            task = self._start_release()
            # Repeated cancellation must not detach a live release/SQLite worker.
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    if task.cancelled():
                        raise
            task.result()

    async def _release_once(self) -> None:
        """Try normal stop once, then transfer only durable data to the next boot."""
        async with self.lock:
            if self.retired:
                return
            try:
                await self.hub.stop()
            except BaseException:
                # Hub may aggregate independent close errors with cancellation.
                await self.hub.release_for_restart()
            self._retire()

    async def release_for_restart(self) -> None:
        """Explicitly retry a failed/cancelled terminal release without a new loop."""
        self._releasing = True
        await self._release_once()

    def _retire(self) -> None:
        """Drop the strong registry anchor only after a confirmed successful close."""
        self.retired = True
        owners = _registry()
        if owners is not None and owners.get(id(self.hub)) is self:
            del owners[id(self.hub)]
            if not owners:
                del sys.modules[_REGISTRY_MODULE]

    @staticmethod
    def _consume_result(task: asyncio.Task[Any]) -> None:
        """Retrieve terminal errors without restarting work or retiring its anchor."""
        if not task.cancelled():
            task.exception()

    def _start_release(self) -> asyncio.Task[Any]:
        """Create at most one terminal, non-daemon release; never restart retrying."""
        self._releasing = True
        if self._release_task is None:
            task = get_task_manager().create_task(
                self._release_once(), name=OWNER_TASK_NAME + "_release", daemon=False,
                metadata={_OWNER_KEY: self},
            ).task
            assert task is not None
            self._release_task = task
            task.add_done_callback(self._consume_result)
        return self._release_task

    def start(self) -> None:
        """Host shutdown must await this owner instead of abandoning daemon cleanup."""
        task = get_task_manager().create_task(
            self.run(), name=OWNER_TASK_NAME, daemon=False,
            metadata={_OWNER_KEY: self},
        ).task
        assert task is not None
        task.add_done_callback(self._completed)

    def _completed(self, task: asyncio.Task[Any]) -> None:
        """A cancel before first execution gets one release, not a new retry loop."""
        if task.cancelled() and not self._started and not self.retired:
            self._start_release()
        else:
            self._consume_result(task)


def pending_owners() -> list[Any]:
    """Discover exactly one strong owner per Hub, even after task metadata is gone."""
    owners = _registry()
    return [] if owners is None else [owner for owner in owners.values() if not owner.retired]


def retain_cleanup(hub: Any) -> None:
    """Publish a recovery entry before globals disappear during framework unload."""
    owners = _registry(create=True)
    assert owners is not None
    if id(hub) not in owners:
        owner = _CleanupOwner(hub)
        # Publish before scheduling: even cancellation before the first coroutine
        # step, or failure to create a task, cannot discard the resource owner.
        owners[id(hub)] = owner
        owner.start()


async def recover_pending(*, for_restart: bool = False) -> None:
    """Retry owners explicitly; startup never opts into abandoning memory outcomes.

    for_restart=True is the manual retry for a failed terminal release. It runs
    one bounded close attempt per owner, not a replacement background worker.
    """
    errors: list[Exception] = []
    for owner in pending_owners():
        try:
            if for_restart:
                await owner.release_for_restart()
            else:
                await owner.retry()
        except Exception as exc:
            errors.append(exc)
    if errors:
        raise RuntimeError("telemetry_cleanup_pending") from errors[0]
