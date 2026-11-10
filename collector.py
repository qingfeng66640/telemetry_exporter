"""遥测快照采集器。

数据来源分两类，取数口径与官方云端遥测保持一致：

**合规来源**（经 ``src/app/plugin_system/api``）：

* ``llm_api`` —— LLM 统计：总览 / 按模型 / 按 request_name / 按流 / 缓存命中率 / 近期明细
* ``chat_api`` —— 活跃 chatter 实例（活跃聊天流数量）
* ``stream_api`` —— 已知聊天流清单
* ``plugin_api`` —— 已加载插件清单
* ``event_api`` —— 事件总线计数
* ``event_api`` + ``log_output`` 事件 —— 客户端 error / warning 日志累计条数
  （见 :mod:`.log_counter`）

**不合规来源**（经 :mod:`.compat`，逐项登记）：watchdog / task_manager / stream_loop 统计。

降级策略
--------
任何一个数据源失败都只影响它自己那一段：失败段落到 ``{"available": False, "reason": ...}``，
其余段照常产出。**绝不允许**因单源失败而让整次采集抛错。
"""

from __future__ import annotations

import asyncio
import os
import platform
import time
from typing import Any

from src.app.plugin_system.api import chat_api, event_api, llm_api, plugin_api, stream_api
from src.app.plugin_system.api.log_api import get_logger

from . import compat
from .compliance import CompatRegistry, manifest_report
from .delta_collector import DeltaCollector
from .log_counter import LogCounterSubscriber
from .projector import TelemetryProjector

logger = get_logger("telemetry_exporter.collector")


def _unavailable(exc: BaseException | str) -> dict[str, Any]:
    """构造统一的不可用标记。

    ⚠️ ``reason`` 会随快照**外发给第三方端点**并出现在 ``/status``、
    ``/telemetry`` 命令与日志里，因此**不得**放原始异常文案：
    sqlite / 文件类异常的文案常形如
    ``unable to open database file: C:\\Users\\<真实用户名>\\...\\data.db``，
    会直接泄漏本机账号与目录结构。

    这里只保留异常类型名；具体原因由本地日志（已过 ``exporter`` 的脱敏路径）
    记录，不随报文出境。调用方可传入不含敏感信息的**字面量**字符串，
    例如 ``"timeout after 5.0s"``。

    Args:
        exc: 异常对象或原因字符串

    Returns:
        不可用标记字典
    """

    if isinstance(exc, BaseException):
        return {"available": False, "reason": type(exc).__name__}
    return {"available": False, "reason": str(exc)}


def _describe(exc: BaseException) -> str:
    """构造**仅供本地日志**的错误描述（可含异常原文）。

    与 :func:`_unavailable` 的区别：这里的返回值只写日志，不进快照、
    不外发。日志侧仍应视为可能含主机路径，按需脱敏后再长期留存。

    Args:
        exc: 异常对象

    Returns:
        含异常原文的描述
    """

    return f"{type(exc).__name__}: {exc}"


async def _guard(name: str, coro: Any, timeout: float) -> dict[str, Any]:
    """执行单个采集并兜底超时与异常。

    Args:
        name: 段名，用于日志与不可用标记
        coro: 待等待的协程对象
        timeout: 超时秒数

    Returns:
        采集结果字典；失败时为 ``{"available": False, "reason": ...}``
    """

    try:
        value = await asyncio.wait_for(coro, timeout=timeout)
    except asyncio.TimeoutError:
        logger.warning(f"遥测采集超时: {name} ({timeout}s)")
        return _unavailable(f"timeout after {timeout}s")
    except Exception as exc:
        # 详细原文（含可能的本机绝对路径）只进本地日志；
        # 进入快照/外发报文的 reason 只有异常类型名。
        logger.warning(f"遥测采集失败: {name} -> {_describe(exc)}")
        return _unavailable(exc)
    return {"available": True, "data": value}


def _project_rows(envelope: dict[str, Any], project_row: Any) -> dict[str, Any]:
    """Project an available data envelope while isolating malformed row shapes.

    Projection occurs outside ``_guard``. A malformed row must only degrade this
    segment, not fail the complete snapshot.

    Args:
        envelope: Envelope returned by ``_guard``.
        project_row: Per-row projection function.

    Returns:
        Projected envelope, or an unavailable marker when projection fails.
    """

    if not envelope.get("available"):
        return envelope
    try:
        return {**envelope, "data": [project_row(row) for row in envelope["data"]]}
    except Exception as exc:
        logger.warning(f"遥测字段投影失败，本段降级: {type(exc).__name__}: {exc}")
        return _unavailable(exc)


class TelemetryCollector:
    """按需组装完整遥测快照。

    实例本身无状态：每次 :meth:`collect` 都是一次独立采集，
    便于在定时任务与 HTTP 端点之间安全复用。
    """

    def __init__(
        self,
        *,
        projector: TelemetryProjector,
        source_timeout: float = 5.0,
        recent_limit: int = 0,
        log_subscriber: LogCounterSubscriber | None = None,
        delta_collector: DeltaCollector | None = None,
    ) -> None:
        """初始化采集器。

        Args:
            projector: Telemetry field projector
            source_timeout: 单个数据源超时秒数
            recent_limit: 近期 LLM 明细最大条数，0 表示不采集
            log_subscriber: 日志级别计数订阅器；留空表示不采集日志计数
            delta_collector: 区间增量采集器；留空表示不采集增量段
        """

        self._projector = projector
        self._timeout = source_timeout
        self._recent_limit = recent_limit
        self._log_subscriber = log_subscriber
        self._delta_collector = delta_collector

    async def collect_llm(self) -> dict[str, Any]:
        """采集 LLM 统计总览。

        Returns:
            含 ``summary`` / ``by_model`` / ``by_request_name`` / ``by_stream`` /
            ``cache_hit_rate`` 的字典，各段独立降级
        """

        timeout = self._timeout
        summary_task = _guard("llm.summary", llm_api.get_llm_stats_summary(), timeout)
        model_task = _guard("llm.by_model", llm_api.get_llm_stats_by_model(), timeout)
        name_task = _guard("llm.by_request_name", llm_api.get_llm_stats_by_request_name(), timeout)
        stream_task = _guard("llm.by_stream", llm_api.get_llm_stats_by_stream(), timeout)
        cache_task = _guard("llm.cache_hit_rate", llm_api.get_llm_cache_hit_rate(), timeout)

        summary, by_model, by_name, by_stream, cache = await asyncio.gather(
            summary_task, model_task, name_task, stream_task, cache_task
        )

        return {
            "summary": summary,
            # 保持统一的 {available, data|reason} 信封：下游（Router / 命令 / 测试）
            # 只需判断 available，无需区分 list 与 dict 两种成功形态。
            # Projection stays outside _guard and is isolated per segment.
            "by_model": _project_rows(by_model, self._projector.project_model_identity),
            "by_request_name": _project_rows(by_name, self._projector.project_request_name_row),
            "by_stream": _project_rows(by_stream, self._projector.project_stream_row),
            "cache_hit_rate": cache,
        }

    async def collect_llm_recent(self) -> dict[str, Any]:
        """采集近期 LLM 请求明细。

        未开启（``recent_limit`` 为 0）时直接返回 ``enabled: False``，避免
        ``SELECT *`` 结果带来过量字段。

        Returns:
            含 ``enabled`` 与 ``requests`` 的字典
        """

        if self._recent_limit <= 0:
            return {"enabled": False, "reason": "recent_limit=0"}
        result = await _guard(
            "llm.recent",
            llm_api.get_recent_llm_requests(limit=self._recent_limit),
            self._timeout,
        )
        if not result.get("available"):
            return {"enabled": True, **result}
        # Keep the recent-request allowlist isolated from failures in other segments.
        try:
            requests = [self._projector.project_recent_request(r) for r in result["data"]]
        except Exception as exc:
            logger.warning(f"遥测字段投影失败，明细段降级: {type(exc).__name__}: {exc}")
            requests = None
        if requests is None:
            return {"enabled": True, **_unavailable("projection failed")}
        return {
            "enabled": True,
            "available": True,
            "count": len(requests),
            "requests": requests,
        }

    async def collect_runtime(self, registry: CompatRegistry) -> dict[str, Any]:
        """采集运行状态（经不合规引用层）。

        Args:
            registry: 合规登记表实例

        Returns:
            运行状态字典
        """

        return compat.collect_runtime(registry)

    async def collect_plugins(self) -> dict[str, Any]:
        """采集已加载插件清单。

        Returns:
            含 ``count`` 与 ``names`` 的字典
        """

        result = await _guard("plugins", _list_loaded_plugins(), self._timeout)
        if not result.get("available"):
            return result
        return {"available": True, "count": len(result["data"]), "names": result["data"]}

    async def collect_streams(self) -> dict[str, Any]:
        """采集已绑定 chatter 的流、正在运行的流循环与已知聊天流。

        **口径说明（重要，勿按字面理解）**：

        - ``bound_chatters``：框架 ``get_active_chatters()`` 的键集合。它是
          "本进程生命周期内**曾经创建过** chatter 的流全集"——框架生产代码中
          **没有任何注销路径**（``chatter_manager.unregister_active_chatter``
          仅由 ``chat_api`` 转发层和测试调用），因此该计数**只增不减**，
          不代表"此刻正在聊天"。它衡量的是**历史触达面**。
        - ``running``：真正代表"当前活跃"。``stream_loop_manager`` 在
          ``start_stream_loop`` +1、``stop_stream_loop`` -1，是当前持有
          驱动循环的流数。

        两者必须分开解读：只看 ``bound_chatters.count`` 会把"跑过 500 个群的
        但此刻无人说话的 Bot"误判为高活跃。

        Returns:
            含 ``bound_chatters`` / ``running`` / ``known_streams`` 的字典
        """

        active = await _guard("streams.bound_chatters", _list_active_chatters(), self._timeout)
        running = await self._collect_running_streams()
        known = await _guard("streams.known", _list_known_stream_ids(), self._timeout)

        if active.get("available"):
            try:
                entries = [
                    self._projector.project_chatter_entry(k, v) for k, v in active["data"].items()
                ]
            except Exception as exc:
                logger.warning(f"遥测字段投影失败，已绑定流段降级: {type(exc).__name__}: {exc}")
                active_out = _unavailable("projection failed")
            else:
                active_out = {
                    "available": True,
                    "count": len(entries),
                    "entries": entries,
                    "semantic": "ever_bound_not_currently_active",
                }
        else:
            active_out = active

        known_out: dict[str, Any] = (
            {
                "available": True,
                "count": len(known["data"]),
                "scope": "in_memory_this_process",
            }
            if known.get("available")
            else known
        )
        return {
            "bound_chatters": active_out,
            "running": running,
            "known_streams": known_out,
        }

    async def _collect_running_streams(self) -> dict[str, Any]:
        """采集当前真正持有驱动循环的流数（活跃度的准确口径）。

        取自已登记的不合规引用 ``stream_loop_manager.get_stats()``；该实现
        在 start 时 +1、stop 时 -1，因此是**可增可减**的实时值。

        注意：本段与 ``runtime.stream_loop_manager`` 段来自**同一取数口**，
        但 ``collect()`` 中两者并发执行且各自取数，存在极小的窗口期
        （一个流正好 stop）导致两段数值不自洽。`get_stats()` 是纯内存 dict
        读取、无 I/O，窗口只跨一条语句，实际不可观测；此处保持独立取数
        以保持 ``collect_streams`` 可脱离 ``collect_runtime`` 单独调用与测试。

        Returns:
            含 ``count`` 的字典；不可用时标记为不可用
        """

        stats = compat.get_runtime_stats("runtime.stream_loop_manager")
        if stats is None:
            return _unavailable("runtime stats unavailable")
        if not isinstance(stats, dict):
            return _unavailable("unexpected stats shape")
        raw = stats.get("active_streams")
        # 注意：Python 中 isinstance(True, int) 为 True，故必须先排除 bool
        if isinstance(raw, bool) or not isinstance(raw, int):
            return _unavailable("active_streams missing")
        return {"available": True, "count": raw}

    async def collect_events(self) -> dict[str, Any]:
        """采集事件总线计数。

        ⚠️ ``event_api.get_event_stats()`` 是**同步**函数（框架侧为 ``def``，非 ``async def``）。
        必须包成协程再交给 ``_guard``：``asyncio.wait_for`` 对非 awaitable 入参
        会直接抛 ``TypeError``（而非返回未 await 的协程），该异常会被 ``_guard``
        吞掉，导致 ``events`` 段恒为 unavailable 且无明显报错。

        Returns:
            事件统计字典
        """

        return await _guard("events", _get_event_stats(), self._timeout)

    async def collect_logs(self, registry: CompatRegistry | None = None) -> dict[str, Any]:
        """采集客户端 error / warning 日志计数。

        **口径（重要）**：这是**自插件加载以来的累计条数**，只增不减，
        衡量"历史上出现过多少条 error/warning"，**不是**当前未解决问题的数量。
        接收方不能把它当瞬时活跃度，也不能跨报文差分——本插件的推送链路
        是 at-most-once 且有缺口，差分必然失真。

        Args:
            registry: 合规登记表实例；留空表示不记录可用性

        Returns:
            含 ``error`` / ``warning`` / ``critical`` / ``total`` 的字典；
            未启用或订阅失败时标记为不可用
        """

        subscriber = self._log_subscriber
        if subscriber is None:
            if registry is not None:
                registry.record("logs.event_subscription", False)
            return _unavailable("log counting disabled")
        # 订阅可能被框架的 build_subscription_map() 静默清空，
        # 那会导致计数恒为 0 而界面看起来正常。采集前做一次存活检查。
        try:
            active = await asyncio.wait_for(subscriber.ensure_active(), timeout=self._timeout)
        except asyncio.TimeoutError:
            if registry is not None:
                registry.record("logs.event_subscription", False)
            return _unavailable(f"timeout after {self._timeout}s")
        except Exception as exc:
            logger.warning(f"日志计数订阅自检失败，本段降级: {type(exc).__name__}: {exc}")
            if registry is not None:
                registry.record("logs.event_subscription", False)
            return _unavailable(exc)
        if not active:
            if registry is not None:
                registry.record("logs.event_subscription", False)
            return _unavailable("log event subscription unavailable")
        try:
            data = subscriber.snapshot()
        except Exception as exc:
            logger.warning(f"日志计数读取失败，本段降级: {type(exc).__name__}: {exc}")
            if registry is not None:
                registry.record("logs.event_subscription", False)
            return _unavailable(exc)
        if registry is not None:
            registry.record("logs.event_subscription", True)
        # 明确标注口径，避免接收方把累计值误读为瞬时值。
        return {
            "available": True,
            "data": {
                **data,
                "semantic": "cumulative_since_plugin_load",
                "scope": "this_process",
            },
        }

    async def collect_llm_delta(self) -> dict[str, Any]:
        """采集区间增量段。

        与 ``llm.summary`` 的滑动窗口读数不同，本段给出的是
        **自上次采集以来的真实增量**（窗口之间不重叠），可安全跨报文求和。

        Returns:
            含 ``window_start`` / ``window_end`` / ``summary`` / ``by_model`` /
            ``by_request_name`` 的字典；未启用或失败时标记为不可用
        """

        collector = self._delta_collector
        if collector is None:
            return _unavailable("delta collection disabled")
        try:
            return await asyncio.wait_for(collector.collect(), timeout=self._timeout)
        except asyncio.TimeoutError:
            return _unavailable(f"timeout after {self._timeout}s")
        except Exception as exc:
            logger.warning(f"增量采集失败，本段降级: {type(exc).__name__}: {exc}")
            return _unavailable(exc)

    async def collect(self) -> dict[str, Any]:
        """执行一次完整采集并组装快照。

        Returns:
            完整快照字典
        """

        registry = CompatRegistry()
        started = time.time()

        llm_task = self.collect_llm()
        runtime_task = self.collect_runtime(registry)
        plugins_task = self.collect_plugins()
        streams_task = self.collect_streams()
        events_task = self.collect_events()
        recent_task = self.collect_llm_recent()
        logs_task = self.collect_logs(registry)
        delta_task = self.collect_llm_delta()

        llm, runtime, plugins, streams, events, recent, logs, delta = await asyncio.gather(
            llm_task,
            runtime_task,
            plugins_task,
            streams_task,
            events_task,
            recent_task,
            logs_task,
            delta_task,
        )

        return {
            "schema_version": "1.1.0",
            "collected_at": started,
            "duration_ms": round((time.time() - started) * 1000, 2),
            "instance": self.collect_instance(),
            "llm": {**llm, "recent": recent},
            "runtime": runtime,
            "plugins": plugins,
            "streams": streams,
            "events": events,
            "logs": logs,
            "llm_delta": delta,
            "compliance": {
                **manifest_report(),
                "runtime_availability": registry.report(),
            },
        }

    @staticmethod
    def collect_instance() -> dict[str, Any]:
        """采集进程级基础信息。

        ⚠️ 只输出**不具主机指纹**的字段。解释器绝对路径与 pid 都不输出：
        典型部署下绝对路径形如 ``C:\\Users\\<真实用户名>\\...``，
        会随每次采集与外发泄漏本机账号信息。

        Returns:
            含 Python 版本与平台标识的字典（均非唯一主机指纹）
        """

        import sys

        return {
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            # 仅保留解释器文件名（python.exe），丢弃可能含用户名的目录部分。
            "python_executable_name": os.path.basename(sys.executable),
        }


async def _list_loaded_plugins() -> list[str]:
    """列出已加载插件名。

    Returns:
        插件名列表
    """

    loaded = plugin_api.list_loaded_plugins()
    if not loaded:
        return []
    return sorted(str(name) for name in loaded)


async def _list_active_chatters() -> dict[str, Any]:
    """列出活跃 chatter。

    Returns:
        stream_id 到 chatter 实例的映射
    """

    return dict(chat_api.get_active_chatters())


async def _list_known_stream_ids() -> list[str]:
    """列出已知聊天流 ID。

    Returns:
        stream_id 列表
    """

    return list(stream_api.get_all_stream_ids())


async def _get_event_stats() -> dict[str, Any]:
    """读取事件总线计数。

    ``event_api.get_event_stats()`` 是同步函数，此处包一层协程，
    使其与其余数据源在 ``_guard`` 下行为一致（可超时、可统一降级）。

    Returns:
        事件统计字典
    """

    return dict(event_api.get_event_stats() or {})
