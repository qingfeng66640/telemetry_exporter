"""遥测查询命令。

``/telemetry`` 在聊天里直接查看遥测状态，用于联调与排查。
命令只读，不修改任何状态。
"""

from __future__ import annotations

import json

from src.app.plugin_system.base import BaseCommand, cmd_route
from src.app.plugin_system.types import PermissionLevel

from .exporter import _json_safe
from .hub import get_hub, is_configured


def _dump(payload: object) -> str:
    """把对象格式化为可读 JSON。

    Args:
        payload: 任意可序列化对象

    Returns:
        缩进后的 JSON 字符串
    """

    # 与 exporter 的隐私立场保持一致：不可序列化对象退化为固定占位符，
    # 而非 str()——后者会把带路径的自定义对象直接打进**聊天消息**，
    # 进而随对话上下文发送给 LLM 供应商。
    return json.dumps(_json_safe(payload), ensure_ascii=False, indent=2)


class TelemetryCommand(BaseCommand):
    """``/telemetry`` 查询遥测状态与快照。"""

    name: str = "telemetry"
    description: str = "查询遥测快照、运行状态与合规报告"
    permission_level: PermissionLevel = PermissionLevel.OPERATOR
    #: 组件级依赖（精确到组件签名）。与 manifest.include 中的声明保持一致。
    dependencies: list[str] = ["telemetry_exporter:service:telemetry"]

    @cmd_route()
    async def handle_summary(self) -> tuple[bool, str]:
        """输出状态摘要。"""

        if not is_configured():
            return False, "遥测插件配置未加载成功，请检查 config/plugins/telemetry_exporter/config.toml"

        hub = get_hub()
        summary = {
            "scheduler": {
                "running": hub.scheduler.running,
                "interval": hub.scheduler.interval,
            },
            "registry": hub.registry.stats(),
            "exporter": hub.exporter.status(),
            "delivery": hub.delivery_status(),
            "http_prefix": hub.http_prefix,
        }
        return True, f"【遥测状态】\n{_dump(summary)}"

    @cmd_route("collect")
    async def handle_collect(self) -> tuple[bool, str]:
        """立即执行一次采集。"""

        if not is_configured():
            return False, "遥测插件配置未加载成功，请检查 config/plugins/telemetry_exporter/config.toml"

        try:
            snapshot = await get_hub().collect_once()
        except Exception as exc:
            # 聊天消息会随对话上下文发送给 LLM 供应商，异常原文可能内嵌
            # 本机绝对路径与用户名，故只回显异常类型名。
            return False, f"采集失败: {type(exc).__name__}"

        llm = snapshot.get("llm", {}).get("summary", {})
        if not llm.get("available"):
            return True, f"采集完成，但 LLM 统计不可用: {llm.get('reason')}"

        data = llm.get("data", {})
        lines = [
            "【遥测快照】",
            f"窗口: {data.get('window_hours')} 小时",
            f"请求数: {data.get('total_requests')}（成功 {data.get('success_count')}）",
            f"Token: {data.get('total_tokens')}（缓存命中 {data.get('total_cache_hit_tokens')}）",
            f"缓存命中率: {data.get('cache_hit_rate', 0):.2%}",
            f"成本: {data.get('total_cost')}",
            f"平均延迟: {data.get('avg_latency')}",
        ]
        streams = snapshot.get("streams", {})
        running = streams.get("running", {})
        if running.get("available"):
            lines.append(f"活跃聊天流: {running.get('count')}")
        bound = streams.get("bound_chatters", {})
        if bound.get("available"):
            lines.append(f"已绑定 chatter 的流(累计): {bound.get('count')}")
        return True, "\n".join(lines)

    @cmd_route("compliance")
    async def handle_compliance(self) -> tuple[bool, str]:
        """输出不合规引用清单。"""

        from .compliance import manifest_report

        return True, f"【不合规引用清单】\n{_dump(manifest_report())}"

    @cmd_route("reset-exporter")
    async def handle_reset_exporter(self) -> tuple[bool, str]:
        """清除外发熔断与退避状态。

        外发连续失败达到 ``max_consecutive_failures`` 后会熔断暂停且不会自动恢复，
        修复端点后可用本命令立即恢复，无需重启 Bot。
        """

        if not is_configured():
            return False, "遥测插件配置未加载成功，请检查 config/plugins/telemetry_exporter/config.toml"

        hub = get_hub()
        if hub.v2_mode:
            resumed = hub.resume_v2_credentials()
            note = "已允许重试当前凭据" if resumed else "未恢复；fenced/未启动需人工处理"
            return resumed, f"{note}\n{_dump(hub.delivery_status())}"
        was_paused = hub.exporter.paused
        hub.exporter.reset()
        note = "（此前处于熔断状态，已恢复外发）" if was_paused else "（此前未熔断）"
        return True, f"外发器状态已重置{note}\n{_dump(hub.exporter.status())}"
