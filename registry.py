"""快照注册表与定时调度。

持有最近一次快照与有限历史，并按周期触发采集。所有调度经
``src.kernel.concurrency.get_task_manager()``，不使用裸 ``asyncio.create_task()``。

⚠️ 定时任务直接 import ``src.kernel.concurrency``，属已登记的不合规引用
（见 :mod:`plugins.telemetry_exporter.compliance`，``runtime.task_manager`` 条目
覆盖的是 ``get_stats()``；此处为**同一模块的第二个用途**，同样不合规，
由 :data:`NON_SCHEDULING_COMPLIANCE_NOTE` 显式说明）。
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

from src.app.plugin_system.api.log_api import get_logger

logger = get_logger("telemetry_exporter.registry")

#: 关于调度用 task_manager 的合规性说明。与 compliance.py 中的运行时统计条目不同源，
#: 此处记录的是「插件使用 task_manager 调度后台任务」这一用法。
NON_SCHEDULING_COMPLIANCE_NOTE = (
    "plugins/telemetry_exporter/registry.py 使用 src.kernel.concurrency.get_task_manager() "
    "调度后台任务。skill 要求插件用 task_manager 而非裸 asyncio.create_task()，"
    "该用法本身符合框架规约；但插件未通过受 PLUGIN_API_VERSIONS 治理的 API 访问它，"
    "属于不合规引用，等待框架提供受治理的调度出口。"
)

#: 关于在途采集任务（single-flight）的合规性说明。
NON_INFLIGHT_COMPLIANCE_NOTE = (
    "plugins/telemetry_exporter/hub.py 使用 asyncio.ensure_future() 创建 single-flight "
    "在途采集任务。这与 task_manager 的用法不同：task_manager.create_task() 只接受"
    "协程，无法接管已创建的 Future，而 single-flight 需要一个可被多个调用方 "
    "await 共享的 Future 对象（协程无法被多方 await）。因此这里使用了裸 "
    "ensure_future，属于不合规引用。插件已通过 _inflight_tasks 登记在途任务，"
    "确保卸载时可被取消；但它未纳入框架的 task_manager，关停时框架不会等待它。"
    "待框架提供受治理的一次性任务出口后即可移除。"
)


class SnapshotRegistry:
    """保存最近快照与有限历史。"""

    def __init__(self, *, history_size: int = 60) -> None:
        """初始化注册表。

        Args:
            history_size: 保留的历史快照数量
        """

        self._history_size = max(1, history_size)
        self._latest: dict[str, Any] | None = None
        self._history: list[dict[str, Any]] = []
        self._collect_count = 0
        self._collect_error_count = 0
        self._last_error: str | None = None
        self._last_collected_at: float | None = None

    @property
    def collect_count(self) -> int:
        """累计采集次数。"""

        return self._collect_count

    @property
    def last_error(self) -> str | None:
        """最近一次采集错误。"""

        return self._last_error

    def store(self, snapshot: dict[str, Any]) -> None:
        """保存一次采集结果。

        Args:
            snapshot: 遥测快照
        """

        self._latest = snapshot
        self._collect_count += 1
        self._last_error = None
        self._last_collected_at = time.time()
        self._history.append(snapshot)
        if len(self._history) > self._history_size:
            self._history.pop(0)

    def record_error(self, error: str, *, public: str | None = None) -> None:
        """记录一次采集失败。

        ⚠️ ``_last_error`` 会随 :meth:`stats` 出现在 ``/snapshot``、``/history``、
        ``/status`` 上，其中 ``/status`` 默认可能无鉴权。因此**必须**只写入
        可公开展示的内容（通常是异常类型名）。

        Args:
            error: 完整错误描述（可能含本机绝对路径），**仅进本地日志**
            public: 对外可见的错误描述；留空则不记录到 ``_last_error``
        """

        self._collect_error_count += 1
        if public is not None:
            self._last_error = public
        logger.warning(f"遥测采集失败: {error}")

    def latest(self) -> dict[str, Any] | None:
        """返回最近一次快照。"""

        return self._latest

    def history(self) -> list[dict[str, Any]]:
        """返回历史快照副本（按时间正序）。"""

        return list(self._history)

    def stats(self) -> dict[str, Any]:
        """返回注册表自身统计。"""

        return {
            "has_snapshot": self._latest is not None,
            "collect_count": self._collect_count,
            "collect_error_count": self._collect_error_count,
            "last_collected_at": self._last_collected_at,
            "last_error": self._last_error,
            "history_size": len(self._history),
            "history_capacity": self._history_size,
        }

    def reset(self) -> None:
        """清空所有状态（插件卸载时调用，避免热重载残留）。"""

        self._latest = None
        self._history.clear()
        self._collect_count = 0
        self._collect_error_count = 0
        self._last_error = None
        self._last_collected_at = None


class CollectorScheduler:
    """按固定周期触发采集。"""

    def __init__(self, *, interval: float, registry: SnapshotRegistry) -> None:
        """初始化调度器。

        Args:
            interval: 采集周期秒数，<=0 表示不启用
            registry: 快照注册表
        """

        self._interval = interval
        self._registry = registry
        self._task: asyncio.Task[None] | None = None
        self._task_info: Any = None
        self._stopping = False
        #: 最近一次采集尝试的时刻（无论成功失败）。
        #: 循环若静默死亡，此值会停更——运维据此判断"定时采集是否还活着"。
        self._last_tick_at: float | None = None

    @property
    def running(self) -> bool:
        """调度器是否在运行。"""

        return self._task is not None and not self._task.done()

    @property
    def interval(self) -> float:
        """采集周期秒数。"""

        return self._interval

    @property
    def last_tick_at(self) -> float | None:
        """最近一次采集尝试的时刻；从未采集过时为 ``None``。"""

        return self._last_tick_at

    def start(self, collect: Any) -> None:
        """启动周期采集。

        Args:
            collect: 无参异步采集协程工厂
        """

        if self._interval <= 0:
            logger.info("采集周期为 0，不启用定时采集")
            return
        if self.running:
            logger.debug("定时采集已在运行，跳过重复启动")
            return
        self._stopping = False

        async def _loop() -> None:
            while not self._stopping:
                await asyncio.sleep(self._interval)
                if self._stopping:
                    break
                try:
                    # 只调用，不在此处 store：collect() 的调用方
                    # （TelemetryHub.collect_once）已经负责入库。
                    # 若这里再 store 一次，同一快照会被重复写入历史，
                    # collect_count 翻倍且 history 有效深度减半。
                    await collect()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    # 原文仅进日志；对外只暴露异常类型名
                    self._registry.record_error(
                        f"{type(exc).__name__}: {exc}", public=type(exc).__name__
                    )
                except BaseException as exc:
                    # 非 Exception 的 BaseException（如 SystemExit）若不记账，
                    # 循环会静默死亡且不留任何痕迹：running 变 False，
                    # record_error 计数仍为 0，运维只能靠轮询才发现。
                    self._registry.record_error(
                        f"FATAL {type(exc).__name__}: {exc}（调度循环将退出）",
                        public=f"FATAL {type(exc).__name__}",
                    )
                    raise
                finally:
                    self._last_tick_at = time.time()

        # 不合规引用：skill 要求后台任务使用 task_manager，见 NON_SCHEDULING_COMPLIANCE_NOTE。
        # import 也放进 try：若该模块不可用，让插件降级为「无定时采集」并记日志，
        # 而不是把异常冒泡到 on_plugin_loaded（框架会吞掉它，插件仍是 ACTIVE，
        # 运维却看不到任何定时采集）。
        loop_coro = _loop()
        try:
            from src.kernel.concurrency import get_task_manager

            task_info = get_task_manager().create_task(
                loop_coro, name="telemetry_exporter_collector", daemon=True
            )
        except Exception as exc:
            self._task_info = None
            self._task = None
            # 协程已创建但从未被调度，显式关闭以避免 "never awaited" 警告。
            loop_coro.close()
            logger.error(f"定时采集启动失败: {type(exc).__name__}: {exc}")
            return
        self._task_info = task_info
        self._task = task_info.task

    async def stop(self) -> None:
        """停止周期采集并等待退出。"""

        self._stopping = True
        task_info = self._task_info
        self._task_info = None
        self._task = None
        if task_info is None or task_info.is_done():
            return
        task_info.cancel()
        task = task_info.task
        if task is None:
            return
        try:
            await task
        except asyncio.CancelledError:
            logger.debug("定时采集任务已取消")
        except Exception as exc:
            logger.warning(f"定时采集任务退出异常: {type(exc).__name__}: {exc}")
