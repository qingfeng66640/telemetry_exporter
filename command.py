"""遥测查询命令。

``/telemetry`` 在聊天里直接查看遥测状态，用于联调与排查。
查询与采集不修改源数据；``retry-delivery`` 仅允许重试当前已加载的凭据。
"""

from __future__ import annotations

import json
import shlex
from typing import Any
from weakref import WeakKeyDictionary

from src.app.plugin_system.api import command_api, event_api, person_api, send_api, stream_api
from src.app.plugin_system.api.log_api import get_logger
from src.app.plugin_system.base import BaseCommand, BaseEventHandler, cmd_route
from src.app.plugin_system.types import EventType, Message, PermissionLevel

from .hub import get_hub, is_configured
from .serialization import json_safe

logger = get_logger("telemetry_exporter.command")
_RECOVER_USAGE = "用法: /telemetry recover-held [limit]；limit 为 1–50 的整数，默认20"
# Message uses object identity. Weak keys do not retain denied or intercepted commands.
_inbound_adapters: WeakKeyDictionary[Message, str] = WeakKeyDictionary()


class TelemetryReplyContext(BaseEventHandler):
    """Remember the receiver's adapter, never the remote envelope's extra fields."""

    name = "telemetry_reply_context"
    description = "为遥测命令回复保留入站适配器签名"
    init_subscribe = [EventType.ON_MESSAGE_RECEIVED]
    weight = 1  # The core command distributor runs at priority 0.

    async def execute(
        self, event_name: str, params: dict[str, Any],
    ) -> tuple[event_api.EventDecision, dict[str, Any]]:
        """Observe only this command; preserve event parameters and permission dispatch."""
        message = params.get("message")
        signature = params.get("adapter_signature")
        if isinstance(message, Message):
            _inbound_adapters.pop(message, None)
            if (
                isinstance(signature, str) and signature.strip()
                and isinstance(message.content, str) and TelemetryCommand.name in message.content
                and command_api.match_command(message.content)[1] is TelemetryCommand
            ):
                _inbound_adapters[message] = signature
        return event_api.EventDecision.PASS, params


def _dump(payload: object) -> str:
    """把对象格式化为可读 JSON。

    Args:
        payload: 任意可序列化对象

    Returns:
        缩进后的 JSON 字符串
    """

    # Avoid leaking local paths or arbitrary object representations into chat.
    return json.dumps(json_safe(payload), ensure_ascii=False, indent=2, allow_nan=False)


class TelemetryCommand(BaseCommand):
    """``/telemetry`` 查询遥测状态与快照。"""

    name: str = "telemetry"
    description: str = "查询遥测快照、运行状态与合规报告"
    permission_level: PermissionLevel = PermissionLevel.OPERATOR
    #: 组件级依赖（精确到组件签名）。与 manifest.include 中的声明保持一致。
    dependencies: list[str] = ["telemetry_exporter:service:telemetry"]

    async def _route_and_execute(self, command_text: str) -> tuple[bool, str]:
        """Reject malformed input before the base router silently drops excess arguments."""
        try:
            parts = shlex.split(command_text)
        except ValueError:
            return await self._reply(False, "参数解析错误：请检查引号或转义符是否完整")
        if len(parts) > 2 and parts[0] == "recover-held":
            return await self._reply(False, _RECOVER_USAGE)
        return await super()._route_and_execute(command_text)

    async def _ensure_reply_context(self) -> None:
        """Prepare a first-command chat using only the trusted incoming target."""
        message = self._message
        if message is None:
            # Programmatic callers must already have an addressable stream.
            return
        if not self.stream_id or message.stream_id != self.stream_id or not message.platform:
            raise ValueError("reply_context_mismatch")
        user_id, group_id = "", ""
        if message.chat_type == "group":
            group_id = str(message.extra.get("group_id") or "")
            if not group_id:
                raise ValueError("reply_group_missing")
        elif message.chat_type == "private":
            user_id = message.sender_id
            if not user_id:
                raise ValueError("reply_user_missing")
            if await person_api.get_person(platform=message.platform, user_id=user_id) is None:
                await person_api.get_or_create_person(platform=message.platform, user_id=user_id)
        else:
            raise ValueError("reply_chat_type_unsupported")
        stream = await stream_api.get_or_create_stream(
            stream_id=self.stream_id, platform=message.platform, chat_type=message.chat_type,
            user_id=user_id, group_id=group_id,
        )
        if stream is None or stream.stream_id != self.stream_id:
            raise ValueError("reply_stream_unavailable")

    async def _reply(self, success: bool, text: str) -> tuple[bool, str]:
        """Send once to the triggering chat; a returned tuple alone is not a reply."""
        try:
            target: dict[str, str] = {}
            if self._message is not None:
                # No platform fallback for inbound replies; only message-less programmatic calls use it.
                target["adapter_signature"] = _inbound_adapters.pop(self._message)
            await self._ensure_reply_context()
            sent = await send_api.send_text(
                text, stream_id=self.stream_id, reply_to=self.message_id or None, **target,
            )
        except Exception as exc:
            # Exception details may contain transport credentials or local paths.
            logger.warning(f"遥测命令回复发送失败: {type(exc).__name__}")
            return False, "遥测回复发送失败"
        if not sent:
            logger.warning("遥测命令回复发送失败: send_text_returned_false")
            return False, "遥测回复发送失败"
        return success, text

    @cmd_route()
    async def handle_summary(self) -> tuple[bool, str]:
        """输出状态摘要。"""

        if not is_configured():
            return await self._reply(
                False, "遥测插件配置未加载成功，请检查 config/plugins/telemetry_exporter/config.toml",
            )

        hub = get_hub()
        summary = {
            "scheduler": {
                "running": hub.scheduler.running,
                "interval": hub.scheduler.interval,
            },
            "registry": hub.registry.stats(),
            "delivery": hub.delivery_status(),
            "http_prefix": hub.http_prefix,
        }
        return await self._reply(True, f"【遥测状态】\n{_dump(summary)}")

    @cmd_route("collect")
    async def handle_collect(self) -> tuple[bool, str]:
        """立即执行一次采集。"""

        if not is_configured():
            return await self._reply(
                False, "遥测插件配置未加载成功，请检查 config/plugins/telemetry_exporter/config.toml",
            )

        try:
            snapshot = await get_hub().collect_once()
        except Exception as exc:
            # 聊天消息会随对话上下文发送给 LLM 供应商，异常原文可能内嵌
            # 本机绝对路径与用户名，故只回显异常类型名。
            return await self._reply(False, f"采集失败: {type(exc).__name__}")

        llm = snapshot.get("llm", {}).get("summary", {})
        if not llm.get("available"):
            return await self._reply(True, f"采集完成，但 LLM 统计不可用: {llm.get('reason')}")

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
        return await self._reply(True, "\n".join(lines))

    @cmd_route("compliance")
    async def handle_compliance(self) -> tuple[bool, str]:
        """输出不合规引用清单。"""

        from .compliance import manifest_report

        return await self._reply(True, f"【不合规引用清单】\n{_dump(manifest_report())}")

    @cmd_route("recover-held")
    async def handle_recover_held(self, limit: str = "20") -> tuple[bool, str]:
        """显式检查旧 http_422，默认20批、最多50批；仅安排原字节再次投递。"""
        if not is_configured():
            return await self._reply(
                False, "遥测插件配置未加载成功，请检查 config/plugins/telemetry_exporter/config.toml",
            )
        # Keep conversion in this handler so invalid arguments also send a real reply.
        if not limit.isascii() or not limit.isdigit() or len(limit) > 2 or not 1 <= int(limit) <= 50:
            return await self._reply(False, _RECOVER_USAGE)
        try:
            summary = await get_hub().recover_v2_held(int(limit))
        except Exception as exc:
            return await self._reply(False, f"HELD 检查失败: {type(exc).__name__}；未确认 stored/applied")
        return await self._reply(True, f"【HELD 检查】仅 scheduled 表示安排重试，不是 stored/applied。\n{_dump(summary)}")

    @cmd_route("retry-delivery")
    async def handle_retry_delivery(self) -> tuple[bool, str]:
        """允许可靠投递重试当前已加载凭据；不清除 fencing 或 HELD 状态。"""

        if not is_configured():
            return await self._reply(
                False, "遥测插件配置未加载成功，请检查 config/plugins/telemetry_exporter/config.toml",
            )

        hub = get_hub()
        resumed = hub.resume_v2_credentials()
        note = "已允许重试当前凭据；不会解除 HELD" if resumed else "未恢复；fenced/未启动需人工处理；不会解除 HELD"
        return await self._reply(resumed, f"{note}\n{_dump(hub.delivery_status())}")
