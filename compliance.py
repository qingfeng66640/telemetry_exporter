"""不合规引用登记表。

背景
----
本插件在若干位置直接 import 了框架内部模块，以取得当前**尚无插件 API 出口**的运行状态
（watchdog / task_manager / stream_loop_manager）。这些引用**不符合插件契约**：
`src/app/plugin_system/api/__init__.py` 的 `PLUGIN_API_VERSIONS` 是合法 API 的唯一事实源，
加载器会拒绝 manifest 中未登记的 ``api_version`` key，因此插件无法声明依赖一个尚不存在的
``telemetry_api``。

本模块把这些引用集中登记，使「哪里不合规、为什么不合规、将来该补什么」可被机器读取，
而不是散落在注释里。

处理原则
--------
1. 每一处不合规引用都必须在此登记，并给出待补的 API 出口名称。
2. 每一处都必须有降级行为：取不到时返回显式的 ``unavailable`` 标记，不得让整个快照失败。
3. **严禁**为消除这些引用而修改 ``src/``。补齐出口属于框架层职责。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

#: 插件声明使用的 API 版本。所有合法 key 必须存在于框架的 PLUGIN_API_VERSIONS 中。
#: 注意：本插件不使用 ``telemetry_api``，因为框架当前并未提供该模块。
#: 现行可用 key 见本文件末尾 ``LEGAL_API_VERSIONS``（仅作对照，不在 manifest 中声明）。
LEGAL_API_VERSIONS: dict[str, str] = {
    # 明确列出的合法 key 仅为本插件实际使用的部分；框架实际登记表更完整。
    # 版本号取自各模块顶部的 API_VERSION，必须与框架一致，否则加载器 S9 判失败。
    "config_api": "1.1.0",
    "llm_api": "1.1.0",
    "log_api": "1.0.0",
    "plugin_api": "1.0.0",
    "chat_api": "1.0.0",
    "stream_api": "2.0.0",
    "event_api": "1.1.0",
}


@dataclass(frozen=True)
class NonCompliantReference:
    """一处不合规引用的登记项。

    Attributes:
        key: 快照中对应的字段名
        module: 符号**实际定义**的框架内部模块（便于将来的迁移替换）
        import_module: 代码里 import 语句**字面写出**的模块。
            与 ``module`` 可能不同——``from src.kernel.concurrency import get_watchdog``
            的字面是父包，但符号定义在子模块。留空表示与 ``module`` 一致。
        symbol: 使用的符号
        reason: 为什么当前无法走插件 API
        planned_api: 将来应由哪个 API 模块提供
        location: 插件内的引用位置（文件:行由调用处补全）
    """

    key: str
    module: str
    symbol: str
    reason: str
    planned_api: str
    location: str
    import_module: str = ""

    @property
    def imported_module(self) -> str:
        """返回 import 语句字面写出的模块（未单独登记时回退到 ``module``）。"""

        return self.import_module or self.module


#: 全部不合规引用。``compat.py`` 只允许从这里取，禁止在业务代码里裸 import 框架内部模块。
NON_COMPLIANT_REFERENCES: tuple[NonCompliantReference, ...] = (
    NonCompliantReference(
        key="llm.delta_queries",
        module="src.kernel.llm.stats.collector",
        symbol="get_llm_stats_collector()._db.execute_read() / "
        "llm_requests.id / sqlite_sequence.seq",
        reason=(
            "观测增量需要已提交记录ID水位和有界分页统计读取，"
            "llm_api仅暴露滑动窗口查询，没有提交水位或一致性批量读取出口"
        ),
        planned_api="llm_api 提供已提交记录游标、分页统计及覆盖缺口标记",
        location=(
            "plugins/telemetry_exporter/delta_collector.py, "
            "plugins/telemetry_exporter/v2_source.py"
        ),
        import_module="src.kernel.llm",
    ),
    NonCompliantReference(
        key="observations.source_path",
        module="src.kernel.llm.stats.config",
        symbol="LLMStatsConfig().db_path",
        reason="观测库路径必须排除源统计库；源未初始化时只读默认路径元数据，插件API未暴露此信息",
        planned_api="llm_api 提供统计库只读路径元数据或受保护路径校验",
        location="plugins/telemetry_exporter/hub.py",
    ),
    NonCompliantReference(
        key="runtime.watchdog",
        module="src.kernel.concurrency.watchdog",
        symbol="get_watchdog().get_stats()",
        reason="插件 API 层未暴露 watchdog 存活与心跳统计，无合规出口",
        planned_api="telemetry_api.get_watchdog_stats()",
        location="plugins/telemetry_exporter/compat.py",
        import_module="src.kernel.concurrency",
    ),
    NonCompliantReference(
        key="runtime.task_manager",
        module="src.kernel.concurrency.task_manager",
        symbol="get_task_manager().get_stats()",
        reason="插件 API 层未暴露任务总数/活跃任务数统计，无合规出口",
        planned_api="telemetry_api.get_task_manager_stats()",
        location="plugins/telemetry_exporter/compat.py",
        import_module="src.kernel.concurrency",
    ),
    NonCompliantReference(
        key="runtime.stream_loop_manager",
        module="src.core.transport.distribution.stream_loop_manager",
        symbol="get_stream_loop_manager().get_stats()",
        reason="插件 API 层未暴露消息分发循环状态，无合规出口；该模块位于 core 层，跨层依赖风险更高",
        planned_api="telemetry_api.get_stream_loop_stats()",
        location="plugins/telemetry_exporter/compat.py",
    ),
    NonCompliantReference(
        key="http.auth",
        module="src.core.utils.security",
        symbol="VerifiedDep / get_api_key",
        reason=(
            "框架的鉴权依赖位于 core 层，未通过 *_api 模块暴露；"
            "PLUGIN_API_VERSIONS 治理的是 src/app/plugin_system/api/ 下的 API 模块，"
            "security 不在其中"
        ),
        planned_api="在 plugin_system/api 下暴露受治理的鉴权依赖（如 security_api）",
        location="plugins/telemetry_exporter/router.py",
    ),
    NonCompliantReference(
        key="http.core_config",
        module="src.core.config.core_config",
        symbol="get_core_config().http_router.api_keys",
        reason=(
            "为判断核心是否已配置 API 密钥以决定是否挂载鉴权，"
            "需直接读取 core 配置；该配置未通过任何 *_api 模块暴露"
        ),
        planned_api="config_api 暴露核心配置的只读视图",
        location="plugins/telemetry_exporter/router.py",
    ),
    NonCompliantReference(
        key="scheduling.task_manager",
        module="src.kernel.concurrency.task_manager",
        symbol="get_task_manager().create_task()",
        reason=(
            "插件 skill 要求后台协程必须经 task_manager 调度，而该能力未通过 "
            "任何 *_api 模块暴露给插件；此处按合规要求使用内部模块"
        ),
        planned_api="plugin_api 暴露后台任务调度入口（create_task）",
        location=(
            "plugins/telemetry_exporter/registry.py, "
            "plugins/telemetry_exporter/hub.py, "
            "plugins/telemetry_exporter/v2_runtime.py, "
            "plugins/telemetry_exporter/v2_heartbeat.py, "
            "plugins/telemetry_exporter/lifecycle.py, "
            "plugins/telemetry_exporter/observations.py"
        ),
        import_module="src.kernel.concurrency",
    ),
    NonCompliantReference(
        key="router.signature",
        module="src.core.components.types",
        symbol="ComponentType / build_signature()",
        reason=(
            "补挂路由时需要用组件签名比对挂载表（框架的 get_routers_for_plugin "
            "给裸组件名、get_all_mounted_routers 给完整签名），而该工具未通过 "
            "任何 *_api 模块暴露"
        ),
        planned_api="router_api 直接返回 {完整签名: Router 类}，免去插件自行重建签名",
        location="plugins/telemetry_exporter/plugin.py",
    ),
)


#: 不合规的**符号/常量引用**（不含裸 import 的情形）。
#:
#: 与 :data:`NON_COMPLIANT_REFERENCES` 分开登记，原因：
#: 后者每一条都对应一处**真实的裸 import**（``import_module`` 字段与代码
#: import 语句逐字一致，由 ``test_registered_import_modules_match_actual_imports``
#: 用 AST 扫描强制校验）。而本表中的引用**刻意不 import**——插件把框架
#: 内部的常量值以**字面量**写在插件侧，避免对框架内部模块产生 import 依赖
#: （框架改名/改值时退化成「取不到数据」而非 import 崩溃）。
#:
#: 这类引用同样不合规（框架未通过受治理的 API 暴露该能力），
#: 同样必须登记，��不能因为「没写 import」就假装合规。
NON_COMPLIANT_SYMBOLS: tuple[NonCompliantReference, ...] = (
    NonCompliantReference(
        key="logs.event_subscription",
        module="src.kernel.logger",
        symbol="LOG_OUTPUT_EVENT",
        reason=(
            "统计客户端 error/warning 日志条数需要订阅内核 logger 的 "
            "'log_output' 事件，但该事件名常量未通过 log_api 暴露"
            "（log_api.__all__ 只有 API_VERSION / get_logger / COLOR），"
            "框架也没有提供按日志级别计数的现成 API"
        ),
        planned_api=(
            "log_api 导出 LOG_OUTPUT_EVENT 常量，或直接提供 "
            "log_api.get_log_level_counts() 之类的计数接口"
        ),
        location="plugins/telemetry_exporter/log_counter.py",
    ),
)


def _all_references() -> list[NonCompliantReference]:
    """返回全部登记项（按表的固定顺序合并）。

    两张表分别是：
    * :data:`NON_COMPLIANT_REFERENCES` —— 裸 import 类，受 AST 守卫逐字校验；
    * :data:`NON_COMPLIANT_SYMBOLS` —— 符号/常量引用类（代码不 import）。

    Returns:
        全部登记项的列表
    """

    return [
        *NON_COMPLIANT_REFERENCES,
        *NON_COMPLIANT_SYMBOLS,
    ]


def index_by_key() -> dict[str, NonCompliantReference]:
    """返回 key 到登记项的映射。

    Returns:
        以快照字段名为键的登记表副本（合并全部三张表）
    """

    return {item.key: item for item in _all_references()}


def manifest_report() -> dict[str, Any]:
    """生成对外可见的不合规引用报告。

    该结构会随快照一起输出，使下游能明确区分「框架没给这个数据」
    与「插件没实现」。

    Returns:
        含引用总数与逐项明细的报告
    """

    merged = _all_references()
    return {
        "count": len(merged),
        "policy": (
            "本插件直接 import 了框架内部模块以获取尚无插件 API 出口的运行状态，"
            "引用了框架内部未受治理的符号常量（事件名），"
            "并读取了框架内部私有状态以校验订阅存活。"
            "这些引用已集中登记，框架补齐对应 API 后即可移除。严禁以修改 src/ 的方式消除。"
        ),
        "references": [
            {
                "key": item.key,
                "module": item.module,
                "import_module": item.imported_module,
                "symbol": item.symbol,
                "reason": item.reason,
                "planned_api": item.planned_api,
                "location": item.location,
            }
            for item in merged
        ],
    }


def is_registered(key: str) -> bool:
    """判断某字段是否为已登记的不合规引用。

    Args:
        key: 快照字段名

    Returns:
        是否已登记
    """

    return key in index_by_key()


@dataclass
class CompatRegistry:
    """运行期记录各不合规引用当前是否可用。

    每次采集后调用 :meth:`record`，快照据此区分「取到了」与「取不到」。
    """

    #: key -> 本次是否成功取得
    available: dict[str, bool] = field(default_factory=dict)

    def record(self, key: str, ok: bool) -> None:
        """记录一次采集结果。

        Args:
            key: 快照字段名
            ok: 是否成功取得
        """

        if not is_registered(key):
            raise KeyError(f"未登记的字段名不可写入合规登记表: {key}")
        self.available[key] = ok

    def report(self) -> list[dict[str, Any]]:
        """生成逐项可用性报告。

        覆盖**全部三张表**（裸 import / 符号引用 / 内部状态读取），
        使每一条登记项都出现在可用性报告里——否则接收方会看到
        「清单里有 N 条，可用性只报了 M 条」，无法判断是漏项还是
        该项未参与运行期采样。

        Returns:
            含 ``key`` 与 ``available`` 的列表，按登记顺序排列
        """

        return [
            {"key": item.key, "available": self.available.get(item.key, False)}
            for item in _all_references()
        ]

    def reset(self) -> None:
        """清空运行期记录。"""

        self.available.clear()
