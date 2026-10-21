"""框架内部统计的访问层（**取数类不合规引用的收敛点**）。

所有不合规引用均已在 :mod:`plugins.telemetry_exporter.compliance` 登记。
插件共有**三个**收敛点：本模块（取数）、``registry.py``（后台任务调度）、
``router.py``（鉴权依赖与核心配置读取）。

三条铁律
--------
1. **取数类**框架内部 import 一律经由本模块的函数，其他模块不得裸 import；
   ``registry.py`` / ``router.py`` 因职责不同各自持有少量已登记的引用。
2. 每一处不合规引用都必须有降级：取不到时返回 ``None``，由上层转成 ``unavailable`` 标记。
   **绝不允许**因取不到统计而让整个快照采集失败。
3. 框架补齐 ``telemetry_api`` 后，本模块的函数体应逐个替换为 API 调用，
   ``compliance.NON_COMPLIANT_REFERENCES`` 同步收缩。
"""

from __future__ import annotations

from typing import Any

from src.app.plugin_system.api.log_api import get_logger

from .compliance import CompatRegistry

logger = get_logger("telemetry_exporter.compat")

# 下面三处 import 是已登记的不合规引用（见 compliance.NON_COMPLIANT_REFERENCES）。
# ruff: noqa: PLC0415  -- 延迟 import 是为避免插件加载期引入框架内部依赖


def get_watchdog_stats() -> dict[str, Any] | None:
    """读取 watchdog 存活统计。

    不合规引用：``src.kernel.concurrency.watchdog.get_watchdog``

    Returns:
        watchdog 统计字典；不可用时返回 ``None``
    """

    try:
        from src.kernel.concurrency import get_watchdog

        return get_watchdog().get_stats()
    except Exception as exc:
        # ⚠️ 必须在**这里**记录：异常被本函数吞掉后，外层 collect_runtime /
        # get_runtime_stats 的 try 块永远捕获不到，它们的告警是不可达的死代码。
        logger.warning(f"watchdog 取数失败: {type(exc).__name__}: {exc}")
        return None


def get_task_manager_stats() -> dict[str, Any] | None:
    """读取任务管理器统计。

    不合规引用：``src.kernel.concurrency.task_manager.get_task_manager``

    Returns:
        任务统计字典；不可用时返回 ``None``
    """

    try:
        from src.kernel.concurrency import get_task_manager

        return get_task_manager().get_stats()
    except Exception as exc:
        logger.warning(f"任务管理器取数失败: {type(exc).__name__}: {exc}")
        return None


def get_stream_loop_stats() -> dict[str, Any] | None:
    """读取消息分发循环统计。

    不合规引用：``src.core.transport.distribution.stream_loop_manager``

    Returns:
        分发循环统计字典；不可用时返回 ``None``
    """

    try:
        from src.core.transport.distribution.stream_loop_manager import (
            get_stream_loop_manager,
        )

        return get_stream_loop_manager().get_stats()
    except Exception as exc:
        logger.warning(f"分发循环取数失败: {type(exc).__name__}: {exc}")
        return None


#: 字段名 -> 取数函数字符名。
#:
#: 这里刻意存**函数名字符串**而非函数对象：模块级 dict 若在 import 时捕获函数对象，
#: 测试与其他调用方就无法替换实现，降级路径也无法被验证。
#: 运行时用 :func:`globals` 动态解析，替换模块属性即刻生效。
_SOURCES: dict[str, str] = {
    "runtime.watchdog": "get_watchdog_stats",
    "runtime.task_manager": "get_task_manager_stats",
    "runtime.stream_loop_manager": "get_stream_loop_stats",
}


def get_runtime_stats(key: str) -> dict[str, Any] | None:
    """按 :data:`_SOURCES` 的键取单项运行统计。

    供需要交叉引用运行时状态的采集逻辑复用，避免重复实现取数与降级。

    Args:
        key: ``runtime.watchdog`` / ``runtime.task_manager`` /
            ``runtime.stream_loop_manager`` 之一

    Returns:
        统计字典；键不存在或取数失败时返回 ``None``
    """

    func_name = _SOURCES.get(key)
    if func_name is None:
        return None
    getter = globals().get(func_name)
    if getter is None:  # pragma: no cover - 仅在函数被误删时触发
        return None
    try:
        return getter()
    except Exception as exc:
        logger.warning(f"运行时取数失败 [{key}]: {type(exc).__name__}: {exc}")
        return None


def collect_runtime(registry: CompatRegistry) -> dict[str, Any]:
    """采集全部不合规运行状态项。

    单项失败不影响其他项：失败项统一转为 ``{"available": False, "reason": ...}``。

    Args:
        registry: 合规登记表实例，用于记录本次可用性

    Returns:
        以 ``runtime.*`` 为键的字典；每项或为 ``{"available": True, "stats": ...}``，
        或为 ``{"available": False, "reason": ...}``
    """

    module_globals = globals()
    result: dict[str, Any] = {}
    for key, func_name in _SOURCES.items():
        getter = module_globals.get(func_name)
        if getter is None:  # pragma: no cover - 仅在函数被误删时触发
            registry.record(key, False)
            result[key] = {"available": False, "reason": f"getter {func_name} not found"}
            continue
        reason = "unavailable"
        try:
            stats = getter()
        except Exception as exc:
            # 防御性分支：三个 getter 各自已 `except Exception` 并返回 None，
            # 正常情况下到不了这里。保留它是为了将来 getter 写法变化时不至于崩掉，
            # 且此时 reason 仍只取异常类型名（原文仅进日志）。
            stats = None
            reason = type(exc).__name__
            logger.warning(f"运行时取数抛错 [{key}]: {type(exc).__name__}: {exc}")
        if stats is None:
            registry.record(key, False)
            result[key] = {"available": False, "reason": reason}
        else:
            registry.record(key, True)
            result[key] = {"available": True, "stats": stats}
    return result
