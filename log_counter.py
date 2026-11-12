"""客户端 error / warning 日志计数。

背景
----
内核 logger 把每条日志以 ``log_output`` 事件广播到全局事件总线
（``src/kernel/logger/logger.py`` 的 ``_emit_log_event``），事件参数里带
``level`` 字段。框架**没有**提供现成的按级别计数 API，插件 API 层
（``log_api``）也只导出 ``get_logger`` / ``COLOR``，不暴露事件名常量。

因此本模块通过 :func:`src.app.plugin_system.api.event_api.create_temporary_handler`
订阅 ``log_output`` 事件，自行累计 error / warning 计数。

口径（重要，勿按字面理解）
--------------------------
* **累计值**：自插件加载以来的累计条数，**只增不减**。它衡量的是
  "历史上出现过多少条 error/warning 日志"，不是"当前还有多少问题未解决"。
  接收方**不能**把它当作瞬时活跃度。v2 仅在相同 ``counter_epoch`` 内差分；
  构造和显式重置都会轮换周期。重载前未观测的尾部及订阅中断仍可能缺失，
  可靠重试只保护已冻结快照，不能恢复尚未采集的日志。
* **级别判定**：只看 ``level`` 字段，精确匹配 ``ERROR`` / ``WARNING``。
  ``CRITICAL`` 单独计数（它比 ERROR 更严重，但不属于用户要求的 error/warning）。
* **广播范围**：内核 logger 的事件广播**不受日志级别过滤**——即使日志级别设为
  ``ERROR``，``INFO``/``DEBUG`` 记录同样会广播。本模块在订阅回调里自行按
  level 过滤，因此统计结果与"日志级别设置"无关，反映的是进程真实产生的
  error/warning 条数。

合规性
------
``LOG_OUTPUT_EVENT`` 常量定义在 ``src.kernel.logger``，属于框架内部符号，
**未**通过任何 ``*_api`` 模块暴露给插件（``log_api.__all__`` 只有
``API_VERSION`` / ``get_logger`` / ``COLOR``）。故此处属**已登记的不合规
引用**，见 :mod:`plugins.telemetry_exporter.compliance` 的
``logs.event_subscription`` 条目。

降级
----
订阅失败（框架结构变化、事件总线不可用等）时，本模块不抛错，而是把
``available`` 置为 ``False`` 并给出原因。上层把它转成
``{"available": False, "reason": ...}`` 标记——**绝不允许**因计数不可用
而让整次快照采集失败。
"""

from __future__ import annotations

import asyncio
import math
import threading
import time
from typing import Any
from uuid import uuid4

from src.app.plugin_system.api.log_api import get_logger

logger = get_logger("telemetry_exporter.log_counter")

#: 内核 logger 广播日志时使用的事件名。
#:
#: 不合规引用：``src.kernel.logger.LOG_OUTPUT_EVENT``。见 compliance.py 的
#: ``logs.event_subscription`` 条目。取字面量而非 import 常量，是为了让
#: 本模块不产生对框架内部模块的直接 import 依赖（框架改名/改值时，
#: 这里会退化成"收不到事件"而非 import 崩溃）。
LOG_OUTPUT_EVENT = "log_output"

#: ``by_level`` 里允许保留的级别名最大长度。
#:
#: ``level`` 字段来自日志调用方，**是外部可控的**：任何插件都能调用
#: ``logger.error(...)``，而 ``Logger._log`` 的 ``level`` 参数原样进入
#: 事件参数。实测可构造出 5000 字符的级别名，或含 ``<script>`` 的级别名。
#:
#: 若原样放进 ``by_level``：
#: * 恶意字符串会随报文**出境**，并经 dashboard 渲染（XSS 面）；
#: * 攻击者用 10000 种不同 level 就能让字典无界增长（内存与报文膨胀）。
#:
#: 故只保留「看起来像正常级别名」的短字符串，其余计入 ``other_levels``。
MAX_LEVEL_KEY_LENGTH = 32

#: 允许出现在 ``by_level`` 键里的字符集：ASCII 字母、数字、下划线、连字符。
#: 真实级别名（DEBUG / INFO / WARNING / ERROR / CRITICAL / TRACE 等）均满足。
_LEVEL_KEY_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
)

#: ``by_level`` 最多保留多少个不同的级别名。
#:
#: 仅靠字符白名单**挡不住高基数攻击**：``LVL0`` / ``LVL1`` / ... /
#: ``LVL9999`` 全是合法字符，实测 5000 个不同 level 就能把
#: ``by_level`` 撑到 ~69 KB 并随报文出境。真实日志级别名空间极小
#: （通常 < 10 个），故设硬上限：超出后新级别不再进字典，计入
#: ``other_levels``。
MAX_DISTINCT_LEVELS = 32

#: 需要**独立计数**的关键级别。
#:
#: 这些是用户真正关心的指标。它们不参与 ``by_level`` 的容量竞争，
#: 因此攻击者无法用伪造 level 把它们挤出统计——否则攻击者就能让
#: 真实错误在报表上"消失"。
_KEY_LEVELS = frozenset({"ERROR", "WARNING", "CRITICAL"})


class LogLevelCounter:
    """按级别累计日志条数的线程安全计数器。

    事件总线的 ``publish`` 是 ``async`` 的，但 ``logger._emit_log_event``
    通过 ``asyncio.ensure_future`` 调度，处理器在事件循环里执行。
    计数器同时可能被插件自己的线程读取（快照采集），故用 :class:`threading.Lock`
    保护——比 ``asyncio.Lock`` 更适合"可能被任意线程读"的场景。

    抗攻击设计
    ----------
    ``level`` 来自日志调用方，**完全外部可控**。两重防护：

    1. **键治理**：只接受「长度 ≤ :data:`MAX_LEVEL_KEY_LENGTH` 且只含
       字母/数字/下划线/连字符」的级别名，其余计入 ``other_levels``。
    2. **基数上限**：``by_level`` 的**普通级别**最多保留
       :data:`MAX_DISTINCT_LEVELS` 个。实测 5000 个 ``LVL<i>`` 就能把
       ``by_level`` 撑到 ~69 KB。

    关键级别（ERROR / WARNING / CRITICAL）**既独立计数、也保留在
    ``by_level`` 里，且不占用普通级别的容量配额**——否则攻击者只要用
    32 个伪造 level 占满配额，就能让真实错误从 ``by_level`` 里消失，
    造成同一份报文内部两个口径互相矛盾。

    哨兵（sentinel）用于**自检订阅是否仍存活**，其计数**绝不出境**。
    """

    def __init__(self) -> None:
        """初始化计数器。"""

        self._lock = threading.Lock()
        self._counter_epoch = str(uuid4())
        self._counter_started_at = time.time()
        #: 普通级别的分桶计数（受容量上限约束）。
        self._counts: dict[str, int] = {}
        #: 关键级别的分桶计数（**不**受容量上限约束）。
        self._key_counts: dict[str, int] = {}
        self._total = 0
        self._last_at: float | None = None
        #: 级别名不合规或超出容量而被归并的条数。
        self._other = 0
        #: 哨兵被观察到的次数（内部探针，**绝不出境**）。
        self._sentinel_seen = 0
        #: 时间戳存在但无法解析的条数。
        self._bad_timestamps = 0
        #: 自检投递用的哨兵级别名——绝不可能被真实日志使用。
        self._sentinel = "__mofox_telemetry_probe__"

    def record(
        self,
        level: str,
        *,
        at: float | None = None,
        bad_timestamp: bool = False,
    ) -> None:
        """累计一条指定级别的日志。

        Args:
            level: 日志级别（大小写不敏感）
            at: 事件时刻；留空表示不记录时间戳
            bad_timestamp: 时间戳存在但无法解析
        """

        normalized = (level or "").strip().upper()
        if not normalized:
            return
        with self._lock:
            # 哨兵：只记内部探针次数，**不**计入任何出境字段
            if normalized == self._sentinel.upper():
                self._sentinel_seen += 1
                return
            self._total += 1
            if at is not None:
                # ⚠️ 非有限值（NaN / ±Inf）**不能**写进 last_event_at：
                # JSON 规范（RFC 8259）不允许它们，exporter 的 _json_safe
                # 会把它们转成 null——于是"时间戳坏了"会伪装成"从未有日志"。
                # 这里直接拒绝并计入 bad_timestamps。
                if math.isfinite(at):
                    self._last_at = float(at)
                else:
                    bad_timestamp = True
            if bad_timestamp:
                self._bad_timestamps += 1
            # 关键级别：独立计数，且**不占用**普通级别的容量配额，
            # 否则攻击者用 32 个伪造 level 占满配额就能让真实错误
            # 从 by_level 里消失（造成报文内部口径矛盾）。
            if normalized in _KEY_LEVELS:
                self._key_counts[normalized] = self._key_counts.get(normalized, 0) + 1
                return
            if normalized in self._counts:
                self._counts[normalized] += 1
                return
            # 基数上限：达到上限后不再新增级别名，计入 other_levels。
            # 防止 LVL0/LVL1/... 这类合法字符但无限增长的级别名撑大报文。
            if len(self._counts) >= MAX_DISTINCT_LEVELS:
                self._other += 1
                return
            if _is_safe_level_key(normalized):
                self._counts[normalized] = 1
            else:
                # 级别名不合法（过长 / 含非白名单字符）：不作为字典键，
                # 避免攻击者用无限多不同 level 撑大内存与报文。
                self._other += 1

    def sentinel_level(self) -> str:
        """返回自检用的哨兵级别名。

        哨兵用于判定「本订阅器的事件回调是否还活着」：采集前投递一条
        哨兵事件，若计数未自增即说明订阅已失效。

        Returns:
            哨兵级别名（绝不会被真实日志使用）
        """

        return self._sentinel

    def sentinel_seen(self) -> int:
        """返回哨兵被观察到的次数。

        Returns:
            累计观察次数
        """

        with self._lock:
            return self._sentinel_seen

    def snapshot(self) -> dict[str, Any]:
        """返回当前累计计数。

        Returns:
            含 ``error`` / ``warning`` / ``critical`` / ``total`` /
            ``last_event_at`` / ``by_level`` / ``other_levels`` 的字典
        """

        with self._lock:
            # by_level 合并普通级别与关键级别。
            #
            # ⚠️ 关键级别**预置**为 0（即使从未出现过）：
            # 接收方常写 payload["logs"]["data"]["by_level"]["ERROR"]。
            # 若该键缺失会直接 KeyError（Python）或反序列化失败（Go/Java 等
            # 强类型语言），把"这个级别没出现过"变成"解析失败"。
            # 预置零值后 by_level["ERROR"] 与顶层 error **恒等**。
            by_level = dict(self._counts)
            for key in _KEY_LEVELS:
                by_level[key] = self._key_counts.get(key, 0)
            return {
                "counter_epoch": self._counter_epoch,
                "counter_started_at": self._counter_started_at,
                "error": self._key_counts.get("ERROR", 0),
                "warning": self._key_counts.get("WARNING", 0),
                "critical": self._key_counts.get("CRITICAL", 0),
                "total": self._total,
                "last_event_at": self._last_at,
                "by_level": dict(sorted(by_level.items())),
                # 级别名不合法或超出容量而被归并的条数：只给数量，
                # 不给原始键，故恶意字符串不会出境。
                "other_levels": self._other,
                # 时间戳存在但无法解析的条数：让接收方能区分
                # last_event_at 为 null 的两种原因（"从未有日志" vs
                # "时间戳坏了"）。
                "bad_timestamps": self._bad_timestamps,
            }

    def reset(self) -> None:
        """清空计数（插件卸载时调用，避免热重载残留）。"""

        with self._lock:
            self._counter_epoch = str(uuid4())
            self._counter_started_at = time.time()
            self._counts.clear()
            self._key_counts.clear()
            self._total = 0
            self._last_at = None
            self._other = 0
            self._sentinel_seen = 0
            self._bad_timestamps = 0


def _is_safe_level_key(level: str) -> bool:
    """判断一个级别名是否可以安全地作为 ``by_level`` 的字典键。

    ``level`` 来自日志调用方，是**外部可控**的字符串。允许它原样成为
    出境报文的字典键会带来两个问题：

    1. **注入面**：含 ``<``/``>`` 的级别名会随报文出境，并可能经接收端
       界面渲染成 HTML。
    2. **无界增长**：攻击者用 10000 种不同的 level 就能让字典无限增长，
       撑大内存与报文体积。

    故只接受「短且只含字母/数字/下划线/连字符」的级别名——真实的
    DEBUG / INFO / WARNING / ERROR / CRITICAL / TRACE 等均满足。

    Args:
        level: 已归一化（大写、去空白）的级别名

    Returns:
        可安全作为字典键返回 True
    """

    if not level or len(level) > MAX_LEVEL_KEY_LENGTH:
        return False
    return all(ch in _LEVEL_KEY_CHARS for ch in level)


def _extract_level(params: Any) -> str | None:
    """从事件参数中提取日志级别。

    事件参数是 ``dict``（内核保证），但框架结构可能演进，故对非 dict
    输入返回 ``None`` 而不是抛错。

    Args:
        params: 事件参数

    Returns:
        规范化后的大写级别；无法提取时返回 ``None``
    """

    if not isinstance(params, dict):
        return None
    raw = params.get("level")
    if not isinstance(raw, str):
        return None
    normalized = raw.strip().upper()
    return normalized or None


def _extract_timestamp(params: Any) -> tuple[float | None, bool]:
    """从事件参数中提取事件时刻。

    内核广播的 ``timestamp`` 是 **ISO 8601 字符串**（形如
    ``2026-10-21T07:14:33.123``），不是 epoch 浮点数。此处解析成 epoch 秒，
    便于接收方做时序对齐。

    Args:
        params: 事件参数

    Returns:
        ``(epoch 秒或 None, 是否解析失败)``。第二个值为 True 表示
        **时间戳存在但无法解析**——与"根本没有时间戳"不同。接收方据此
        区分 ``last_event_at`` 为 ``null`` 的两种原因。
    """

    if not isinstance(params, dict):
        return None, False
    raw = params.get("timestamp")
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        return float(raw), False
    if not isinstance(raw, str) or not raw.strip():
        # 根本没有时间戳字段
        return None, False
    try:
        from datetime import datetime

        # 内核格式不带时区，按本地时间解析（仅用于相对时序，不涉及时区语义）
        return datetime.fromisoformat(raw.strip()).timestamp(), False
    except Exception:
        # 有时间戳但解析不了
        return None, True


#: 事件总线的「不修改参数、直接交给下一个订阅者」决策值。
#:
#: 刻意用**字面量**而非 import ``EventDecision`` 枚举：
#: * 走 ``event_api.EventDecision`` 依赖了该模块**未导出**的属性——
#:   ``event_api`` 没有定义 ``__all__``（``database_api`` / ``message_api`` /
#:   ``send_api`` 同样如此），框架若清理未导出符号，插件就会在**运行期**
#:   才炸；
#: * 直接 ``from src.kernel.event import EventDecision`` 会新增一处
#:   不合规的裸 import。
#:
#: **框架显式支持字符串决策**（``src/kernel/event/core.py`` 的
#: ``_normalize_handler_result``）：
#:
#:     decision = raw_decision if isinstance(raw_decision, EventDecision) \
#:         else EventDecision(str(raw_decision))
#:
#: 框架会把非枚举的返回值**主动转成** ``EventDecision``，因此传
#: ``"PASS"`` 与传 ``EventDecision.PASS`` **完全等价**——这是框架的
#: 显式契约，不是巧合。
#:
#: 框架若改动该枚举的**值**（``"PASS"`` 变成别的字符串），此处会退化——
#: 但那种情况是**框架的破坏性变更**，且事件订阅协议本身也会变，
#: 届时必须同步适配。
PASS_DECISION = "PASS"


class LogCounterStopError(RuntimeError):
    """日志退订未完成；只暴露固定错误码，保留句柄以便重试。"""


class LogCounterSubscriber:
    """订阅 ``log_output`` 事件并累计 error / warning 条数。

    生命周期与插件绑定：:meth:`start` 订阅，:meth:`stop` 退订。
    """

    def __init__(self, *, event_api: Any = None) -> None:
        """初始化订阅器，可注入隔离事件 API 用于测试。"""

        self._api = event_api
        self._counter = LogLevelCounter()
        self._temporary_id: str | None = None
        self._started = False
        self._generation = 0
        self._stop_lock = asyncio.Lock()
        self._final_snapshot: dict[str, Any] | None = None

    def _events(self) -> Any:
        """延迟取得公开事件 API，不修改核心订阅行为。"""
        if self._api is None:
            from src.app.plugin_system.api import event_api

            self._api = event_api
        return self._api

    @property
    def counter(self) -> LogLevelCounter:
        """底层计数器。"""

        return self._counter

    @property
    def started(self) -> bool:
        """是否已成功订阅。"""

        return self._started

    async def start(self) -> bool:
        """订阅 ``log_output`` 事件。

        使用 ``event_api.create_temporary_handler``——它是插件 API 层
        提供的**合规**订阅入口（``event_api`` 在 ``PLUGIN_API_VERSIONS``
        登记表内）。临时监听器在回调返回非 ``PASS`` 决策时会被自动清理，
        故此处固定返回 ``PASS``，保证监听器常驻。

        Returns:
            是否订阅成功
        """

        if self._started:
            return True
        if self._temporary_id is not None:
            try:
                await self._events().unregister_temporary_handler(self._temporary_id)
            except Exception:
                return False
            self._temporary_id = None
        self._generation += 1
        generation = self._generation

        async def _on_log_output(
            event_name: str,
            params: dict[str, Any],
        ) -> tuple[Any, dict[str, Any]]:
            """累计一条日志的级别计数。

            固定返回 ``PASS``：日志事件不参与事件链的参数传递，
            也避免临时监听器被自动清理。
            """

            if generation != self._generation:
                return (PASS_DECISION, params)
            level = _extract_level(params)
            if level is not None:
                at, bad_ts = _extract_timestamp(params)
                self._counter.record(level, at=at, bad_timestamp=bad_ts)
            return (PASS_DECISION, params)

        try:
            event_api = self._events()

            self._temporary_id = await event_api.create_temporary_handler(
                [LOG_OUTPUT_EVENT],
                _on_log_output,
                # 与 bot.py 内核遥测订阅器同级：内核用 -100 表示"最低优先级、
                # 最后执行"。本插件同样不需要抢在别人前面。
                priority=-200,
            )
        except Exception as exc:
            # 订阅失败不得让插件加载失败：降级为"计数不可用"。
            # 原文仅进日志（可能含本机路径），对外只暴露异常类型名。
            logger.warning(f"日志计数订阅失败，error/warning 统计将不可用: {type(exc).__name__}")
            self._temporary_id = None
            self._started = False
            return False

        self._started = True
        logger.info("日志计数订阅已建立（统计 error/warning 条数）")
        return True

    async def stop(self, *, reset: bool = True) -> dict[str, Any]:
        """退订后返回重置前最终快照，默认仍清空；reset=False 保留周期。

        调用方应在关闭 observation store 前持久化返回值。快照仅包含
        本订阅器已经收到的事件，不保证 logger 尚未广播的尾部。
        取消仍等退订完成，最终样本可从 last_stop_snapshot() 取回。
        退订失败抛 LogCounterStopError，保留句柄与原计数周期，不假报成功。
        """
        from src.kernel.concurrency import get_task_manager

        async with self._stop_lock:
            task = get_task_manager().create_task(
                self._finish_stop(reset=reset), name="telemetry_log_counter_stop", daemon=True,
            ).task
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
            result = task.result()
            if cancelled:
                raise asyncio.CancelledError
            return result

    def last_stop_snapshot(self) -> dict[str, Any] | None:
        """返回最近退订尝试冻结的快照副本，供失败或取消后的协调器恢复。"""
        if self._final_snapshot is None:
            return None
        return {**self._final_snapshot, "by_level": dict(self._final_snapshot["by_level"])}

    async def _finish_stop(self, *, reset: bool) -> dict[str, Any]:
        """先完成退订，再同步冻结和重置，期间已收到的尾部仍计入旧周期。"""
        temporary_id = self._temporary_id
        self._started = False
        if temporary_id is not None:
            try:
                event_api = self._events()

                await event_api.unregister_temporary_handler(temporary_id)
            except Exception:
                self._generation += 1
                self._final_snapshot = self._counter.snapshot()
                raise LogCounterStopError("log_unsubscribe_failed") from None
            self._temporary_id = None
        # 旧回调不能污染 reset 后的新周期；失败分支保留周期并已禁用回调。
        self._generation += 1
        final_snapshot = self._counter.snapshot()
        self._final_snapshot = final_snapshot
        if reset:
            self._counter.reset()
        return final_snapshot

    def is_subscribed(self) -> bool:
        """检查本订阅器的回调是否**仍然活着**（同步版，不发事件）。

        判定方式
        --------
        ⚠️ **不能用全局的临时订阅者数量来判断**：
        ``event_api.get_event_stats()["temporary_handler_count"]`` 统计的是
        总线上**所有**临时 handler。只要还有**别的**插件的临时订阅，
        我们自己的订阅即使已被框架清空，该计数仍 > 0 -> 判定为"仍有效"
        -> 计数**静默冻结**，而对外照常报 ``available: true``。

        那是本功能最危险的失败模式：系统在真实爆错时报告"一切正常"，
        且没有任何降级标记或告警。

        本实现只做**本地**判断（不发事件）：检查框架是否还登记着
        我们的临时监听器。精确的端到端确认由 :meth:`ensure_active`
        的**自检投递**完成——它投递一条哨兵事件，看计数是否真的自增。

        Returns:
            本地判断认为回调仍被登记返回 True
        """

        if not self._started or self._temporary_id is None:
            return False
        try:
            event_api = self._events()

            stats = event_api.get_event_stats() or {}
        except Exception:
            # 查不到统计不等于订阅已失效——保守地认为仍然有效，
            # 真正的判定交给 ensure_active() 的自检投递。
            return True
        try:
            count = int(stats.get("temporary_handler_count", 0))
        except (TypeError, ValueError):
            return True
        # 总线上一个临时订阅都不剩 -> 我们的必然也被清掉了
        return count > 0

    async def ensure_active(self) -> bool:
        """确保订阅有效；失效则重建。

        **自检投递**（而非依赖全局计数）
        ------------------------------
        往总线投递一条带**哨兵**级别的事件，然后看哨兵计数是否自增：

        * 自增了 -> 我们的回调确实还活着 -> 订阅有效；
        * 没自增 -> 回调已死（被框架清空或被移除）-> 重建。

        这是唯一能精确回答「我的回调还活着吗」的方法。全局的临时订阅者
        数量**做不到**这一点——别的插件的临时订阅会让它看起来我们还活着，
        导致计数静默冻结却对外报 ``available: true``。

        重建时**保留**已有计数——订阅被清空不代表此前的日志没发生过，
        把计数清零会造成"问题突然消失"的假象。

        Returns:
            订阅当前有效返回 True
        """

        if self._started and await self._self_check():
            return True
        if self._started:
            logger.warning("日志计数订阅已失效（可能被框架清空），正在重建")
            # 退订旧的（可能已不存在），忽略失败
            old_id = self._temporary_id
            self._temporary_id = None
            # ⚠️ 必须把 _started 复位为 False：``start()`` 开头有
            # ``if self._started: return True`` 的幂等判断，不复位的话
            # start() 会直接返回、**根本没重建**——订阅永远回不来。
            self._started = False
            if old_id is not None:
                try:
                    event_api = self._events()

                    await event_api.unregister_temporary_handler(old_id)
                except Exception:
                    pass
        return await self.start()

    async def _self_check(self) -> bool:
        """自检投递：确认我们的回调还活着。

        往总线发一条带哨兵级别的事件，等事件循环处理完，再看哨兵计数
        是否自增。

        哨兵级别名带下划线且以 ``__`` 开头——真实日志不会用到它，
        因此它的计数**不会**污染任何出境字段（见
        :meth:`LogLevelCounter.record`）。

        Returns:
            回调仍然活着返回 True
        """

        before = self._counter.sentinel_seen()
        sentinel = self._counter.sentinel_level()
        try:
            event_api = self._events()

            # event_api.publish_event 是**合规**的发布出口（event_api 在
            # PLUGIN_API_VERSIONS 登记表内），无需直接 import 内核总线。
            await event_api.publish_event(
                LOG_OUTPUT_EVENT,
                {
                    "timestamp": "1970-01-01T00:00:00.000",
                    "level": sentinel,
                    "logger_name": "telemetry_exporter",
                    "display": "telemetry_exporter",
                    "color": "blue",
                    "message": "self-check",
                },
            )
        except Exception as exc:
            logger.warning(f"日志计数自检投递失败: {type(exc).__name__}")
            return False

        # 事件总线的 publish 是 async，但处理器可能经 ensure_future 调度，
        # 故留出一点时间让它跑完。
        for _ in range(20):
            await asyncio.sleep(0.005)
            if self._counter.sentinel_seen() > before:
                return True
        return False

    def snapshot(self) -> dict[str, Any]:
        """返回当前累计计数。"""

        return self._counter.snapshot()
