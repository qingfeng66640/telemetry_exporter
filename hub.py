"""组件间共享状态中心（Hub）。

Router、Service、调度器与外发器都需要访问同一份采集器与注册表。
`Service` **不是单例**（每次 ``service_api.get_service()`` 返回新实例），
因此不能用 Service 实例承载共享状态——这里改用模块级单例 :class:`TelemetryHub`。

单例通过 :func:`configure` 在插件加载时初始化，:func:`reset` 在卸载时清理，
避免热重载后残留上一轮的配置与快照。
"""

from __future__ import annotations

import asyncio
from typing import Any

from src.app.plugin_system.api.log_api import get_logger

from .collector import TelemetryCollector
from .config import TelemetryExporterConfig
from .delta_collector import DeltaCollector
from .log_counter import LogCounterSubscriber
from .observation_paths import validate_observation_path
from .observation_store import PAGE_BYTES
from .observations import ObservationRuntime
from .projector import TelemetryProjector
from .v2_codec import canonical_bytes
from .registry import (
    NON_SCHEDULING_COMPLIANCE_NOTE,
    CollectorScheduler,
    SnapshotRegistry,
)

logger = get_logger("telemetry_exporter.hub")


class TelemetryHub:
    """共享状态容器。"""

    def __init__(self, config: TelemetryExporterConfig) -> None:
        """按配置构建采集器、注册表、调度器与外发器。

        Args:
            config: 插件配置
        """

        self._config = config
        self._v2_runtime: Any = None
        self._observation_runtime: ObservationRuntime | None = None
        self._log_tail_pending: dict[str, Any] | None = None
        self._log_tail_saved = False
        self._stop_lock = asyncio.Lock()
        projector = TelemetryProjector()
        # 日志计数订阅器：仅在配置开启时创建并注入采集器。
        # 订阅本身是 async（create_temporary_handler 是协程），故真正的
        # 订阅动作在 hub.start() 里完成——Hub 的构造是同步的，不能 await。
        self._log_subscriber = (
            LogCounterSubscriber() if config.collector.collect_log_counts else None
        )
        # 区间增量采集器：维护"上次采集时刻"，每次对 (last, now) 区间做聚合。
        # 与滑动窗口的 llm.summary 互不干扰。
        self._delta_collector = (
            DeltaCollector(projector=projector)
            if config.collector.collect_llm_delta
            else None
        )
        self._collector = TelemetryCollector(
            projector=projector,
            source_timeout=config.collector.source_timeout_seconds,
            recent_limit=config.collector.recent_limit,
            log_subscriber=self._log_subscriber,
            delta_collector=self._delta_collector,
        )
        self._registry = SnapshotRegistry(history_size=config.collector.history_size)
        self._scheduler = CollectorScheduler(
            interval=config.collector.interval_seconds, registry=self._registry
        )
        self._http_enabled = config.http_server.enabled
        self._http_prefix = self._normalize_prefix(config.http_server.prefix)
        self._allow_on_demand = config.http_server.allow_on_demand
        self._require_auth = config.http_server.require_auth
        self._scheduling_note = NON_SCHEDULING_COMPLIANCE_NOTE
        self._inflight: asyncio.Future[dict[str, Any]] | None = None
        self._v2_inflight: asyncio.Future[dict[str, Any]] | None = None
        self._inflight_tasks: set[asyncio.Future[dict[str, Any]]] = set()
        self._stopped = False
        self._warn_if_memory_risky(config)

    @staticmethod
    def _warn_if_memory_risky(config: TelemetryExporterConfig) -> None:
        """对高内存组合发出告警。

        ``history_size`` 与 ``recent_limit`` 相互独立地把内存上限放大：
        历史缓存约占 ``history_size x 单快照体积``，而单快照体积随
        ``recent_limit`` 线性增长。两者同时拉满时（1000 x 200）历史缓存
        可达数十 MB。这里不静默改写用户配置（那会造成「配了却没生效」），
        只告警并记录实际组合，由使用者自行决定。

        Args:
            config: 插件配置
        """

        history = config.collector.history_size
        recent = config.collector.recent_limit
        if history >= 500 and recent >= 100:
            logger.warning(
                f"遥测内存占用可能偏高：history_size={history} 且 recent_limit={recent}，"
                "历史快照缓存可达数十 MB。如无长期趋势需求，建议下调 history_size。"
            )

    @staticmethod
    def _normalize_prefix(prefix: str) -> str:
        """规范化路由前缀。

        Args:
            prefix: 用户配置的原始前缀

        Returns:
            规范化前缀，形如 ``/telemetry``
        """

        cleaned = (prefix or "").strip()
        if not cleaned:
            return "/telemetry"
        if not cleaned.startswith("/"):
            cleaned = "/" + cleaned
        return cleaned.rstrip("/") or "/telemetry"

    @property
    def collector(self) -> TelemetryCollector:
        """采集器实例。"""

        return self._collector

    @property
    def registry(self) -> SnapshotRegistry:
        """快照注册表。"""

        return self._registry

    @property
    def scheduler(self) -> CollectorScheduler:
        """采集调度器。"""

        return self._scheduler

    def delivery_status(self) -> dict[str, Any]:
        """只返回安全缓存，不在 HTTP/heartbeat 状态请求里访问 SQLite。"""
        if self._v2_runtime is None:
            return {
                "mode": "reliable_v2", "running": False, "state": "not_configured",
                "attribution_status": "unknown", "attribution_complete": False,
            }
        return self._v2_runtime.status()

    def observation_status(self) -> dict[str, Any]:
        """只发布非计费观测的安全缓存，不读取SQLite或源正文。"""
        if self._observation_runtime is None:
            return {"running": False, "billing": False, "state": "not_configured"}
        status = dict(self._observation_runtime.status())
        status["log_tail_not_admitted"] = self._log_tail_pending is not None
        return status

    async def read_observations(
        self, *, limit: int = 20, cursor: str | None = None, kind: str | None = None,
    ) -> dict[str, Any]:
        """统一管理员查询信封，配置未启用时不打开数据库。"""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("invalid_observation_limit")
        if self._observation_runtime is None:
            return {"data": [], "meta": {"billing": False, "state": "not_configured",
                    "next_cursor": None}}
        try:
            page = await self._observation_runtime.list_observations(limit, cursor, kind)
        except RuntimeError as exc:
            raise ValueError("invalid_observation_query") from exc
        response = {"data": list(page["items"]), "meta": {"billing": False,
                    "next_cursor": page["next_cursor"], "source": "local_observation_outbox"}}
        # Store内部信封与HTTP的data/meta不同，按最终compact UTF-8字节预算裁页。
        while len(canonical_bytes(response)) > PAGE_BYTES:
            response["data"].pop()
            if not response["data"]:
                raise ValueError("observation_page_capacity")
            response["meta"]["next_cursor"] = response["data"][-1]["cursor"]
        return response

    async def recover_v2_held(self, limit: int = 20) -> dict[str, Any]:
        """Explicit legacy-422 inspection; never resume credentials or acknowledge a batch."""
        from .v2_recovery import RECOVERY_LIMIT

        if type(limit) is not int or not 1 <= limit <= RECOVERY_LIMIT:
            raise ValueError("recovery_limit")
        if self._v2_runtime is None:
            return {"checked": 0, "scheduled": 0, "still_held": 0,
                    "reasons": {"not_running": 1}, "next_recovery_at_ms": None}
        return await self._v2_runtime.recover_held(limit)

    def resume_v2_credentials(self) -> bool:
        """只可人工重试当前鉴权；绝不换 writer 抢回 fenced 流。"""
        return bool(self._v2_runtime is not None and self._v2_runtime.resume_credentials())

    @property
    def http_enabled(self) -> bool:
        """本地只读 HTTP 端点是否启用。"""

        return self._http_enabled

    @property
    def http_prefix(self) -> str:
        """路由挂载前缀。"""

        return self._http_prefix

    @property
    def allow_on_demand(self) -> bool:
        """是否允许按需触发采集。"""

        return self._allow_on_demand

    @property
    def require_auth(self) -> bool:
        """是否强制要求 API 密钥鉴权。"""

        return self._require_auth

    @property
    def scheduling_note(self) -> str:
        """调度用法的合规性说明。"""

        return self._scheduling_note

    @property
    def compliance_notes(self) -> list[str]:
        """全部需登记的不合规引用说明。"""

        return [self._scheduling_note]

    async def collect_once(self) -> dict[str, Any]:
        """公开按需入口：v2 同时观察明细；内部快照回调不反向调用此入口。"""
        if self._stopped:
            raise RuntimeError("telemetry_exporter 正在卸载，已拒绝新的采集请求")
        if self._v2_runtime is None:
            return await self._collect_snapshot_once()
        task = self._v2_inflight
        if task is None or task.done():
            from src.kernel.concurrency import get_task_manager

            task = get_task_manager().create_task(
                self._collect_v2_once(), name="telemetry_v2_on_demand", daemon=True,
            ).task
            assert task is not None
            self._v2_inflight = task
            self._track_inflight(task)
        try:
            return await asyncio.shield(task)
        finally:
            if self._v2_inflight is task and task.done():
                self._v2_inflight = None

    async def _collect_v2_once(self) -> dict[str, Any]:
        """等本次可靠采集落盘，再返回由独立快照回调保存的原有快照结构。"""
        await self._v2_runtime.collect_once(wait=True)
        snapshot = self._registry.latest()
        if snapshot is None:
            raise RuntimeError("telemetry_snapshot_unavailable")
        return snapshot

    @staticmethod
    def _live_running_count() -> int | None:
        """Read the existing stream-loop gauge without acquiring the history collector."""
        from . import compat

        stats = compat.get_runtime_stats("runtime.stream_loop_manager")
        count = stats.get("active_streams") if isinstance(stats, dict) else None
        return count if type(count) is int and count >= 0 else None

    async def _collect_health_snapshot(self) -> dict[str, Any]:
        """源 reset 后仅读框架内存健康，不再查询统计明细或窗口汇总。"""
        from .compliance import CompatRegistry

        if self._stopped:
            raise RuntimeError("telemetry_exporter 正在卸载，已拒绝新的采集请求")
        snapshot = {
            "runtime": await self._collector.collect_runtime(CompatRegistry()),
            "llm": {"summary": {"available": False, "reason": "source_reset"}},
        }
        self._registry.store(snapshot)
        return snapshot

    async def _collect_snapshot_once(self) -> dict[str, Any]:
        """执行一次本地快照采集并入库（single-flight）。

        并发的采集请求被合并：定时任务、``GET /collect``、``/telemetry collect``
        与 ``Service.collect()`` 共享同一次进行中的采集。端点默认无鉴权，
        若不做合并，N 个并发请求会放大成 N 倍聚合 SQL 扇出。

        实现用共享 ``_inflight`` Future 而非「看锁是否被占用」：
        后一种写法在首次采集（``latest`` 仍为 None）时会让第二个协程
        穿透并真的再跑一遍采集，等于没合并。

        关键细节：``finally`` 中**只在任务真正结束**（``done()``）才清
        ``_inflight``。若调用方被取消而内层采集仍在跑，提前清空会让下一个
        调用方另起一次采集——取消期间的并发请求就不再被合并。

        Returns:
            遥测快照
        """

        if self._stopped:
            # 已进入卸载流程：不再采集。
            # 之前 stop() 后仍可被 collect_once() 驱动——Service.collect() 是
            # 动态查全局 Hub 的，其他插件的 in-flight 调用会命中这个窗口，
            # 白白扇出一轮聚合 SQL 并污染 collect_count / history。
            raise RuntimeError("telemetry_exporter 正在卸载，已拒绝新的采集请求")

        task = self._inflight
        if task is not None and not task.done():
            # 已有采集在途：等它完成，直接复用其结果。
            return await asyncio.shield(task)

        # TaskManager owns the collection task; this reference supports Hub shutdown.
        from src.kernel.concurrency import get_task_manager

        task = get_task_manager().create_task(
            self._collect_and_store(), name="telemetry_snapshot", daemon=True,
        ).task
        assert task is not None
        self._inflight = task
        self._track_inflight(task)
        try:
            return await asyncio.shield(task)
        finally:
            # 仅当任务确已结束才清理，避免取消期间误清除在途采集的合并标记。
            if self._inflight is task and task.done():
                self._inflight = None

    def _track_inflight(self, task: "asyncio.Future[dict[str, Any]]") -> None:
        """保留已由 task_manager 托管的采集任务引用，供插件卸载时取消。

        Args:
            task: 在途采集任务
        """

        self._inflight_tasks.add(task)
        task.add_done_callback(self._inflight_tasks.discard)

    async def _collect_and_store(self) -> dict[str, Any]:
        """执行一次真实采集并入库。

        Returns:
            遥测快照
        """

        try:
            snapshot = await self._collector.collect()
        except Exception as exc:
            # 原文仅进日志；对外只暴露异常类型名（stats 会出现在 /snapshot、/status）
            self._registry.record_error(
                f"{type(exc).__name__}: {exc}", public=type(exc).__name__
            )
            raise
        self._registry.store(snapshot)
        if self._observation_runtime is not None:
            logs = snapshot.get("logs")
            if isinstance(logs, dict) and logs.get("available") is True and isinstance(logs.get("data"), dict):
                await self._observation_runtime.capture_log_snapshot(logs["data"])
        return snapshot

    async def _start_observations(self) -> None:
        """显式启用后才打开插件自有库；源和事实Spool路径始终排除。"""
        settings = getattr(self._config, "observations", None)
        if settings is None or not settings.enabled:
            return
        from .v2_source import _get_collector

        collector = _get_collector()
        database = getattr(collector, "_db", None)
        source_config = getattr(database, "_config", None)
        source_path = getattr(source_config, "db_path", None)
        if source_path is None:
            # 只读取框架默认路径元数据，绝不打开/更改源文件。
            from src.kernel.llm.stats.config import LLMStatsConfig

            source_path = LLMStatsConfig().db_path
        path = validate_observation_path(
            settings.store_path, spool_path=self._config.delivery.spool_path,
            source_path=source_path,
        )
        if self._observation_runtime is None:
            transport = self._v2_runtime.transport if self._v2_runtime is not None else None
            self._observation_runtime = ObservationRuntime(
                path, settings.max_bytes,
                sender=transport.send_observation if transport is not None else None,
                can_send=lambda: bool(not self._stopped and self._v2_runtime is not None
                    and self._v2_runtime.status().get("running")
                    and self._v2_runtime.transport.pause_reason is None),
                interval_seconds=settings.upload_interval_seconds,
            )
        await self._observation_runtime.start()
        if not self._observation_runtime.status().get("store_available"):
            raise RuntimeError("observation_store_unavailable")

    async def start(self) -> None:
        """Start only after prior host-owned cleanup has retired successfully."""
        from .lifecycle import recover_pending

        await recover_pending()
        self._stopped = False
        self._log_tail_saved = False
        subscriber = self._log_subscriber
        if subscriber is not None:
            await subscriber.start()
        delivery = self._config.delivery
        if delivery.enabled and delivery.server_url.strip():
            try:
                from .v2_runtime import V2Runtime

                if self._v2_runtime is None:
                    self._v2_runtime = V2Runtime(
                        self._config, snapshot_collector=self._collect_snapshot_once,
                        health_collector=self._collect_health_snapshot,
                        live_running_count=self._live_running_count,
                    )
                await self._v2_runtime.start()
                await self._start_observations()
            except BaseException:
                self._stopped = True
                try:
                    await self.stop()
                except BaseException:
                    from .lifecycle import retain_cleanup

                    retain_cleanup(self)
                raise
            return
        try:
            await self._start_observations()
        except BaseException:
            self._stopped = True
            try:
                await self.stop()
            except BaseException:
                from .lifecycle import retain_cleanup

                retain_cleanup(self)
            raise
        self._scheduler.start(self.collect_once)

    async def release_for_restart(self) -> None:
        """宿主取消时只退休资源；未接管内存样本不冒充持久成功。

        与正常 stop 不同，尾部拒收不阻止关闭观测库。原冻结事实批次
        留给重启后的幂等重放；未接管日志尾部仅在旧 Hub 中明确保留。
        """
        async with self._stop_lock:
            self._stopped = True
            errors: list[BaseException] = []
            try:
                await self._scheduler.stop()
            except BaseException as exc:
                errors.append(exc)
            pending = {task for task in self._inflight_tasks if not task.done()}
            if self._v2_inflight is not None and not self._v2_inflight.done():
                pending.add(self._v2_inflight)
            for task in pending:
                task.cancel()
            if pending:
                try:
                    await asyncio.gather(*pending, return_exceptions=True)
                except BaseException as exc:
                    errors.append(exc)
            self._inflight_tasks.clear()
            self._inflight = self._v2_inflight = None
            if self._log_subscriber is not None:
                try:
                    final = await self._log_subscriber.stop()
                    if not self._log_tail_saved and self._log_tail_pending is None and isinstance(final, dict):
                        self._log_tail_pending = final
                except BaseException as exc:
                    errors.append(exc)
                    if self._log_tail_pending is None:
                        self._log_tail_pending = self._log_subscriber.last_stop_snapshot()
            observations = self._observation_runtime
            if observations is not None:
                # 终端退休不再启动接管写入；正常stop已尝试过的内存尾部仍明确保留。
                try:
                    await observations.stop()
                except BaseException as exc:
                    errors.append(exc)
            if self._v2_runtime is not None:
                try:
                    await self._v2_runtime.release_for_restart()
                except BaseException as exc:
                    errors.append(exc)
            if self._log_tail_pending is not None:
                logger.warning("宿主退出时日志尾部未被持久接管；重启不能保证恢复此内存样本")
            if errors:
                raise errors[0]

    async def stop(self) -> None:
        """停止后台工作：定时采集 + 在途采集 + 日志计数订阅。

        先置 ``_stopped`` 拒绝新的采集请求，再结算按需 v2 任务并停止
        可靠投递运行时与本地调度器，最后取消仍在跑的本地采集。

        取消在途任务的部分用 ``try/finally`` 包裹：``_scheduler.stop()``
        若抛错，不能顺带跳过取消，否则会遗留不受追踪的孤儿任务。
        """

        async with self._stop_lock:
            self._stopped = True
            errors: list[BaseException] = []
            try:
                await self._scheduler.stop()
            except BaseException as exc:
                errors.append(exc)
            pending = {task for task in self._inflight_tasks if not task.done()}
            if self._v2_inflight is not None and not self._v2_inflight.done():
                pending.add(self._v2_inflight)
            for task in pending:
                task.cancel()
            if pending:
                try:
                    await asyncio.gather(*pending, return_exceptions=True)
                except BaseException as exc:
                    errors.append(exc)
            self._inflight_tasks.clear()
            self._inflight = self._v2_inflight = None
            # 观测库仍开启时先保存已收到的日志尾部；重入失败保留同一快照。
            if self._log_subscriber is not None:
                try:
                    final = await self._log_subscriber.stop()
                    if not self._log_tail_saved and self._log_tail_pending is None and isinstance(final, dict):
                        self._log_tail_pending = final
                except BaseException as exc:
                    errors.append(exc)
                    if self._log_tail_pending is None:
                        self._log_tail_pending = self._log_subscriber.last_stop_snapshot()
            observations = self._observation_runtime
            tail_saved = self._log_tail_pending is None or observations is None
            if observations is not None and self._log_tail_pending is not None:
                try:
                    result = await observations.capture_log_snapshot(self._log_tail_pending)
                    if not result.get("durable"):
                        raise RuntimeError("log_tail_not_admitted")
                    self._log_tail_pending = None
                    self._log_tail_saved = True
                    tail_saved = True
                except BaseException as exc:
                    errors.append(exc)
            if observations is not None and tail_saved:
                try:
                    await observations.stop()
                except BaseException as exc:
                    errors.append(exc)
            # 即使观测或日志关闭失败，仍尝试事实lane的本地结算，不再发网。
            if self._v2_runtime is not None:
                try:
                    await self._v2_runtime.stop()
                except BaseException as exc:
                    errors.append(exc)
            if errors:
                raise errors[0]


#: 全局单例。未配置时为 None，由各组件在访问时给出明确错误而不是直接崩。
_hub: TelemetryHub | None = None


def configure(config: TelemetryExporterConfig) -> TelemetryHub:
    """初始化全局 Hub。

    Args:
        config: 插件配置

    Returns:
        新建的 Hub 实例
    """

    global _hub
    _hub = TelemetryHub(config)
    return _hub


def get_hub() -> TelemetryHub:
    """获取全局 Hub。

    Returns:
        Hub 实例

    Raises:
        RuntimeError: 插件尚未完成配置时调用
    """

    if _hub is None:
        raise RuntimeError(
            "TelemetryHub 尚未初始化：插件配置未加载成功，请检查 "
            "config/plugins/telemetry_exporter/config.toml"
        )
    return _hub


def is_configured() -> bool:
    """是否已完成配置。"""

    return _hub is not None


def reset() -> None:
    """清空全局 Hub（插件卸载时调用）。"""

    global _hub
    _hub = None
