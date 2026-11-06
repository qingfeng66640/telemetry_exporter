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
from .delta_collector import DeltaCollector
from .config import TelemetryExporterConfig
from .exporter import TelemetryExporter
from .log_counter import LogCounterSubscriber
from .masker import IdentifierMasker
from .registry import (
    NON_INFLIGHT_COMPLIANCE_NOTE,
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
        delivery = getattr(config, "delivery", None)
        self._v2_mode = getattr(delivery, "mode", "legacy") == "reliable_v2"
        self._v2_runtime: Any = None
        privacy = config.privacy
        masker = IdentifierMasker(
            hash_enabled=privacy.hash_identifiers,
            salt=privacy.hash_salt,
            expose_model=privacy.expose_model_identity,
        )
        # 日志计数订阅器：仅在配置开启时创建并注入采集器。
        # 订阅本身是 async（create_temporary_handler 是协程），故真正的
        # 订阅动作在 hub.start() 里完成——Hub 的构造是同步的，不能 await。
        self._log_subscriber = (
            LogCounterSubscriber() if config.collector.collect_log_counts else None
        )
        # 区间增量采集器：维护"上次采集时刻"，每次对 (last, now) 区间做聚合。
        # 与滑动窗口的 llm.summary 互不干扰。
        self._delta_collector = (
            DeltaCollector(masker=masker)
            if config.collector.collect_llm_delta and not self._v2_mode
            else None
        )
        self._collector = TelemetryCollector(
            masker=masker,
            source_timeout=config.collector.source_timeout_seconds,
            recent_limit=0 if self._v2_mode else config.collector.recent_limit,
            log_subscriber=self._log_subscriber,
            delta_collector=self._delta_collector,
        )
        self._registry = SnapshotRegistry(history_size=config.collector.history_size)
        self._scheduler = CollectorScheduler(
            interval=config.collector.interval_seconds, registry=self._registry
        )
        self._exporter = TelemetryExporter(
            config.exporter,
            instance_id=config.exporter.instance_id,
            agent_name=config.exporter.agent_name,
        )
        self._http_enabled = config.http_server.enabled
        self._http_prefix = self._normalize_prefix(config.http_server.prefix)
        self._allow_on_demand = config.http_server.allow_on_demand
        self._require_auth = config.http_server.require_auth
        self._scheduling_note = NON_SCHEDULING_COMPLIANCE_NOTE
        self._inflight_note = NON_INFLIGHT_COMPLIANCE_NOTE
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

    @property
    def exporter(self) -> TelemetryExporter:
        """HTTP 外发器。"""

        return self._exporter

    @property
    def v2_mode(self) -> bool:
        """可靠模式和旧外发器互斥；缺失新增配置段时保持 legacy。"""
        return self._v2_mode

    def delivery_status(self) -> dict[str, Any]:
        """只返回安全缓存，不在 HTTP/heartbeat 状态请求里访问 SQLite。"""
        if not self._v2_mode:
            return {"mode": "legacy"}
        if self._v2_runtime is None:
            return {
                "mode": "reliable_v2", "running": False, "state": "not_configured",
                "attribution_status": "unknown", "attribution_complete": False,
            }
        return self._v2_runtime.status()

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
    def inflight_note(self) -> str:
        """在途采集任务（single-flight）的合规性说明。"""

        return self._inflight_note

    @property
    def compliance_notes(self) -> list[str]:
        """全部需登记的不合规引用说明。"""

        return [self._scheduling_note, self._inflight_note]

    async def collect_once(self) -> dict[str, Any]:
        """公开按需入口：v2 同时观察明细；内部快照回调不反向调用此入口。"""
        if self._stopped:
            raise RuntimeError("telemetry_exporter 正在卸载，已拒绝新的采集请求")
        if not self._v2_mode or self._v2_runtime is None:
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
        """执行一次快照采集、入库并尝试旧模式外发（single-flight）。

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

        # 不合规引用：裸 asyncio.ensure_future 违反「后台任务走 task_manager」的规约，
        # 见 NON_INFLIGHT_COMPLIANCE_NOTE。框架未提供受治理的「一次性任务」出口。
        if self._v2_mode:
            from src.kernel.concurrency import get_task_manager

            task = get_task_manager().create_task(
                self._collect_and_store(), name="telemetry_v2_snapshot", daemon=True,
            ).task
            assert task is not None
        else:
            task = asyncio.ensure_future(self._collect_and_store())
        self._inflight = task
        self._track_inflight(task)
        try:
            return await asyncio.shield(task)
        finally:
            # 仅当任务确已结束才清理，避免取消期间误清除在途采集的合并标记。
            if self._inflight is task and task.done():
                self._inflight = None

    def _track_inflight(self, task: "asyncio.Future[dict[str, Any]]") -> None:
        """把在途采集登记到 task_manager，使其在插件卸载时可被追踪。

        ``task_manager`` 只接受协程，无法接管已创建的 Future；
        因此这里仅**登记**引用用于卸载时取消，不改变任务的执行主体。
        登记本身失败不影响采集。

        Args:
            task: 在途采集任务
        """

        self._inflight_tasks.add(task)
        task.add_done_callback(self._inflight_tasks.discard)

    async def _collect_and_store(self) -> dict[str, Any]:
        """执行一次真实采集、入库并尝试外发。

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
        await self._try_export(snapshot)
        return snapshot

    async def _try_export(self, snapshot: dict[str, Any]) -> None:
        """尝试外发，失败不向上抛出。

        ``_stopped`` 的检查放在**紧邻 await 之前**：若放在调用方
        （``_collect_and_store``）里，检查与实际发包之间存在时间窗，
        ``stop()`` 恰好落入该窗口时快照仍会出境——而插件账本毫不知情
        （``_last_sent_at`` 未更新、失败计数为 0），运维无从察觉。

        Args:
            snapshot: 遥测快照
        """

        if self._v2_mode or not self._exporter.active:
            return
        if self._stopped:
            # 插件已进入卸载流程：快照已入库，但绝不再发往外部端点，
            # 否则重载时可能用旧配置发出一条。
            logger.debug("插件正在卸载，跳过本次外发")
            return
        try:
            await self._exporter.send(snapshot)
        except Exception as exc:  # pragma: no cover - exporter 内部已兜底
            logger.warning(f"外发异常已忽略: {type(exc).__name__}: {exc}")

    async def start(self) -> None:
        """启动定时采集并建立日志计数订阅。

        复位 ``_stopped``：该标志是单向闩锁，若复用同一 Hub 做 restart
        而不复位，之后所有外发都会被永久静默跳过。

        日志计数订阅需要 await（``create_temporary_handler`` 是协程），
        故本方法为 async。订阅失败**不阻断启动**——降级为「日志计数不可用」，
        其余采集与外发照常工作。
        """

        self._stopped = False
        subscriber = self._log_subscriber
        if subscriber is not None:
            await subscriber.start()
        if self._v2_mode:
            delivery = self._config.delivery
            try:
                if self._config.exporter.enabled and delivery.server_url.strip():
                    # 延迟导入/构造：只有明确启用后才允许打开运行数据目录。
                    from .v2_runtime import V2Runtime

                    if self._v2_runtime is None:
                        self._v2_runtime = V2Runtime(
                            self._config, snapshot_collector=self._collect_snapshot_once,
                            health_collector=self._collect_health_snapshot,
                        )
                    await self._v2_runtime.start()
            except BaseException:
                self._stopped = True
                if subscriber is not None:
                    await subscriber.stop()
                raise
            return
        self._scheduler.start(self.collect_once)

    async def stop(self) -> None:
        """停止后台工作：定时采集 + 在途采集 + 日志计数订阅。

        先置 ``_stopped`` 让在途采集跳过后续外发，再取消调度任务，
        最后取消仍在跑的在途采集——否则插件卸载后旧 Hub 仍可能
        拿着旧配置向端点发出一条数据。

        取消在途任务的部分用 ``try/finally`` 包裹：``_scheduler.stop()``
        若抛错，不能顺带跳过取消，否则会遗留不受追踪的孤儿任务。
        """

        self._stopped = True
        try:
            try:
                if self._v2_runtime is not None:
                    try:
                        # 按需明细采集也可能持有 Spool；先取消结算，再关闭 runtime。
                        task = self._v2_inflight
                        if task is not None and not task.done():
                            task.cancel()
                            await asyncio.gather(task, return_exceptions=True)
                    finally:
                        self._v2_inflight = None
                        await self._v2_runtime.stop()
            finally:
                await self._scheduler.stop()
        finally:
            pending = [t for t in self._inflight_tasks if not t.done()]
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            self._inflight_tasks.clear()
            self._inflight = None
            # 退订日志计数放在最后：确保退订前产生的事件已被计入。
            # 退订失败不影响其它清理（Hub 已标记 _stopped，不会再采集）。
            subscriber = self._log_subscriber
            if subscriber is not None:
                try:
                    await subscriber.stop()
                except Exception as exc:
                    logger.warning(f"日志计数退订失败（可忽略）: {type(exc).__name__}")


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
