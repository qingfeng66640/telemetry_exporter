"""Command replies must reach the send API, not just return a diagnostic tuple."""

from __future__ import annotations

import asyncio
import gc
import json
import weakref
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from src.app.plugin_system.api import send_api
from src.app.plugin_system.types import EventType, Message, PermissionLevel
from telemetry_exporter import command as command_module


ADAPTER_A = "first:adapter:qq"
ADAPTER_B = "second:adapter:qq"


@pytest.fixture()
def command_env(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock]:
    """Use the real command router with in-memory state and no real message transport."""
    hub = SimpleNamespace(
        scheduler=SimpleNamespace(running=False, interval=60.0),
        registry=SimpleNamespace(stats=Mock(return_value={"collect_count": 2})),
        http_prefix="/telemetry",
        delivery_status=Mock(return_value={
            "running": True, "last_error": "credentials_rejected",
            "transport": {"registered": False, "paused": True},
            "delivery": {"pending_batches": 3},
        }),
        collect_once=AsyncMock(return_value={
            "llm": {"summary": {"available": True, "data": {
                "window_hours": 5, "total_requests": 7, "success_count": 6,
                "total_tokens": 120, "total_cache_hit_tokens": 20,
                "cache_hit_rate": 0.2, "total_cost": 0.01, "avg_latency": 0.5,
            }}},
            "streams": {
                "running": {"available": True, "count": 1},
                "bound_chatters": {"available": True, "count": 2},
            },
        }),
        resume_v2_credentials=Mock(return_value=True),
        recover_v2_held=AsyncMock(return_value={"checked": 1, "scheduled": 1, "still_held": 0,
                                              "reasons": {"scheduled": 1}, "next_recovery_at_ms": None}),
    )
    sender = AsyncMock(return_value=True)
    monkeypatch.setattr(send_api, "send_text", sender)
    monkeypatch.setattr(command_module, "get_hub", lambda: hub)
    monkeypatch.setattr(command_module, "is_configured", lambda: True)
    command = command_module.TelemetryCommand(
        plugin=SimpleNamespace(), stream_id="current-chat", message_id="trigger-message",
    )
    return command, hub, sender


@pytest.mark.parametrize("route", ["", "collect", "compliance", "retry-delivery", "recover-held"])
async def test_each_command_sends_exactly_its_returned_text(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
    route: str,
) -> None:
    """Every documented route sends once to the triggering stream and message."""
    command, hub, sender = command_env
    success, text = await command.execute(route)
    assert success is True
    sender.assert_awaited_once_with(text, stream_id="current-chat", reply_to="trigger-message")
    if route == "":
        assert json.loads(text.split("\n", 1)[1])["delivery"] == hub.delivery_status()
        hub.collect_once.assert_not_awaited()
        hub.resume_v2_credentials.assert_not_called()


@pytest.mark.parametrize("route", ["", "collect", "retry-delivery", "recover-held"])
async def test_missing_config_is_also_replied_without_touching_hub(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
    monkeypatch: pytest.MonkeyPatch, route: str,
) -> None:
    """Configuration failure must be visible, not another silently returned tuple."""
    command, _, sender = command_env
    monkeypatch.setattr(command_module, "is_configured", lambda: False)
    getter = Mock(side_effect=AssertionError("hub must not be read"))
    monkeypatch.setattr(command_module, "get_hub", getter)
    success, text = await command.execute(route)
    assert success is False and "配置未加载成功" in text
    sender.assert_awaited_once_with(text, stream_id="current-chat", reply_to="trigger-message")
    getter.assert_not_called()


async def test_collection_failure_sends_only_safe_exception_type(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
) -> None:
    """Neither chat output nor returned diagnostics may contain exception details."""
    command, hub, sender = command_env
    hub.collect_once.side_effect = RuntimeError("secret-production-path-and-token")
    success, text = await command.execute("collect")
    assert success is False and text == "采集失败: RuntimeError"
    sender.assert_awaited_once_with(text, stream_id="current-chat", reply_to="trigger-message")


async def test_unavailable_statistics_still_sends_the_existing_explanation(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
) -> None:
    """Unavailable usage remains unavailable rather than becoming invented zero usage."""
    command, hub, sender = command_env
    hub.collect_once.return_value = {
        "llm": {"summary": {"available": False, "reason": "statistics_disabled"}},
    }
    success, text = await command.execute("collect")
    assert success is True and "statistics_disabled" in text
    sender.assert_awaited_once_with(text, stream_id="current-chat", reply_to="trigger-message")


async def test_rejected_credential_resume_is_replied_without_changing_result(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
) -> None:
    """Sending a reply must not turn a refused recovery into successful recovery."""
    command, hub, sender = command_env
    hub.resume_v2_credentials.return_value = False
    success, text = await command.execute("retry-delivery")
    assert success is False and "未恢复" in text
    hub.resume_v2_credentials.assert_called_once_with()
    sender.assert_awaited_once_with(text, stream_id="current-chat", reply_to="trigger-message")


@pytest.mark.parametrize("route", ["", "collect", "compliance", "retry-delivery", "recover-held"])
@pytest.mark.parametrize("failure", ["false", "exception"])
async def test_send_failure_is_not_reported_as_command_success(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
    monkeypatch: pytest.MonkeyPatch, route: str, failure: str,
) -> None:
    """Failed sending is explicit and never repeats command side effects."""
    command, hub, sender = command_env
    warning = Mock()
    monkeypatch.setattr(command_module, "logger", SimpleNamespace(warning=warning), raising=False)
    if failure == "exception":
        sender.side_effect = RuntimeError("private-send-error-token")
    else:
        sender.return_value = False
    success, text = await command.execute(route)
    assert success is False and "回复发送失败" in text
    assert "private-send-error-token" not in text + repr(warning.call_args_list)
    sender.assert_awaited_once()
    warning.assert_called_once()
    if route == "collect":
        hub.collect_once.assert_awaited_once()
    if route == "retry-delivery":
        hub.resume_v2_credentials.assert_called_once_with()


async def test_reply_without_message_id_does_not_invent_a_reply_target(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
) -> None:
    """Programmatic commands may lack a message id but still keep the stream."""
    command, _, sender = command_env
    command.message_id = ""
    success, text = await command.execute("")
    assert success is True
    sender.assert_awaited_once_with(text, stream_id="current-chat", reply_to=None)


async def test_send_cancellation_propagates_without_retry(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
) -> None:
    """Host cancellation cannot be swallowed or converted into another send attempt."""
    command, _, sender = command_env
    sender.side_effect = asyncio.CancelledError
    with pytest.raises(asyncio.CancelledError):
        await command.execute("")
    sender.assert_awaited_once()


async def test_long_diagnostic_is_not_truncated_before_sending(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
) -> None:
    """Full operational state reaches the transport rather than a log-sized prefix."""
    command, hub, sender = command_env
    hub.delivery_status.return_value["test_marker"] = "x" * 5000
    success, text = await command.execute("")
    assert success is True
    assert json.loads(text.split("\n", 1)[1])["delivery"]["test_marker"] == "x" * 5000
    assert sender.await_args.args[0] == text


@pytest.mark.parametrize("level, allowed", [
    (PermissionLevel.USER, False), (PermissionLevel.OPERATOR, True), (PermissionLevel.OWNER, True),
])
async def test_existing_operator_permission_requirement_is_preserved(
    monkeypatch: pytest.MonkeyPatch, level: PermissionLevel, allowed: bool,
) -> None:
    """Run the real permission comparison with an isolated identity lookup."""
    from src.core.managers.permission_manager import PermissionManager

    manager = PermissionManager()
    monkeypatch.setattr(manager, "get_user_permission_level", AsyncMock(return_value=level))
    result, _ = await manager.check_command_permission(
        "isolated-person", command_module.TelemetryCommand,
    )
    assert result is allowed
    assert command_module.TelemetryCommand.permission_level is PermissionLevel.OPERATOR
    assert "execute" not in command_module.TelemetryCommand.__dict__


def test_manifest_declares_the_new_send_api_dependency() -> None:
    """The actual send API is versioned without changing plugin or core versions."""
    manifest = json.loads(Path(command_module.__file__).with_name("manifest.json").read_text(encoding="utf-8"))
    assert manifest["api_version"]["send_api"] == "1.0.0"
    assert manifest["version"] == manifest["min_core_version"] == "1.0.0"


@pytest.mark.parametrize("limit", ["0", "51", "-1", "abc", "1.5", "9999999999999999999", "1 extra", "'50' ''", "2 3 4"])
async def test_recovery_invalid_limit_is_replied(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock], limit: str,
) -> None:
    """Invalid recovery parameters are handled inside the route so the user actually hears the error."""
    command, hub, sender = command_env
    success, text = await command.execute("recover-held " + limit)
    assert not success and "1–50" in text
    hub.recover_v2_held.assert_not_awaited()
    sender.assert_awaited_once_with(text, stream_id="current-chat", reply_to="trigger-message")


@pytest.mark.parametrize("route", ["recover-held '1", 'recover-held "1', '"recover-held" 1 tail'])
async def test_malformed_recovery_replies_once_without_any_hub_access(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
    monkeypatch: pytest.MonkeyPatch, route: str,
) -> None:
    """Quoting the route cannot bypass arity checks; unclosed quotes need an actual reply."""
    command, _, sender = command_env
    getter = Mock(side_effect=AssertionError("no command may run"))
    monkeypatch.setattr(command_module, "get_hub", getter)
    success, text = await command.execute(route)
    assert not success and ("参数解析错误" in text or "用法" in text)
    getter.assert_not_called()
    sender.assert_awaited_once_with(text, stream_id="current-chat", reply_to="trigger-message")


async def test_recovery_default_and_explicit_limit_do_not_resume_credentials(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
) -> None:
    """Scheduling remains distinct from stored/applied and never invokes credential retry."""
    command, hub, sender = command_env
    for route, limit in (("recover-held", 20), ("recover-held 1", 1), ("recover-held 50", 50)):
        success, text = await command.execute(route)
        assert success and "不是 stored/applied" in text
        hub.recover_v2_held.assert_awaited_with(limit)
        assert sender.await_args.args[0] == text
    hub.resume_v2_credentials.assert_not_called()


async def test_recovery_failure_replies_without_secret_exception_text(
    command_env: tuple[command_module.TelemetryCommand, SimpleNamespace, AsyncMock],
) -> None:
    """A local recovery failure is visible without exposing paths, response bodies or credentials."""
    command, hub, sender = command_env
    hub.recover_v2_held.side_effect = RuntimeError("private-recovery-token")
    success, text = await command.execute("recover-held")
    assert not success and "RuntimeError" in text and "private-recovery-token" not in text
    sender.assert_awaited_once_with(text, stream_id="current-chat", reply_to="trigger-message")


@pytest.fixture()
def reply_stack(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Keep real public stream/person/send APIs, replacing only their external managers."""
    from src.app.plugin_system.api import person_api, stream_api
    from src.core.managers import adapter_manager, command_manager, stream_manager
    from src.core.transport import message_send
    from src.core.utils import user_query_helper

    infos: dict[str, dict[str, Any]] = {}
    persons: dict[str, SimpleNamespace] = {}

    def person_id(platform: str, user_id: str) -> str:
        """Use one deterministic in-memory identity mapping at both API boundaries."""
        return f"{platform}:{user_id}"

    async def get_person(platform: str, user_id: str) -> SimpleNamespace | None:
        """Read only the fixture's identity dictionary."""
        return persons.get(person_id(platform, user_id))

    async def create_person(
        platform: str, user_id: str, nickname: str | None = None, cardname: str | None = None,
    ) -> tuple[SimpleNamespace, bool]:
        """Create a target identity without a database, network or global collector."""
        identity = person_id(platform, user_id)
        existed = identity in persons
        if not existed:
            persons[identity] = SimpleNamespace(person_id=identity, user_id=user_id)
        return persons[identity], not existed

    async def create_stream(**fields: Any) -> SimpleNamespace:
        """Mirror the send API's documented stream-info fields in memory."""
        sid = fields["stream_id"]
        infos.setdefault(sid, {
            "platform": fields["platform"], "chat_type": fields["chat_type"],
            "group_id": fields["group_id"] or None,
            "person_id": person_id(fields["platform"], fields["user_id"]),
        })
        return SimpleNamespace(stream_id=sid)

    async def read_stream(stream_id: str) -> dict[str, Any] | None:
        """Missing flow state is real None until the command prepares its context."""
        return infos.get(stream_id)

    async def lookup_person(**filters: Any) -> SimpleNamespace | None:
        """Resolve the private recipient by person_id as the real send API does."""
        return persons.get(filters["person_id"])

    streams = SimpleNamespace(
        get_or_create_stream=AsyncMock(side_effect=create_stream),
        get_stream_info=AsyncMock(side_effect=read_stream),
    )
    people = SimpleNamespace(
        get_person=AsyncMock(side_effect=get_person),
        get_or_create_person=AsyncMock(side_effect=create_person),
        person_crud=SimpleNamespace(get_by=AsyncMock(side_effect=lookup_person)),
    )
    transport = AsyncMock(return_value=True)
    available = {
        sig: SimpleNamespace(platform="qq", get_bot_info=AsyncMock(return_value={"bot_id": sig}))
        for sig in (ADAPTER_A, ADAPTER_B)
    }
    adapters = SimpleNamespace(get_adapter=Mock(side_effect=available.get),
                               get_bot_info_by_platform=AsyncMock(return_value={"bot_id": ADAPTER_A}))
    commands = command_manager.CommandManager()
    command_sig = "telemetry_exporter:command:telemetry"
    monkeypatch.setattr(command_module.TelemetryCommand, "_signature_", command_sig)
    monkeypatch.setattr(commands, "get_all_commands", lambda: {command_sig: command_module.TelemetryCommand})
    monkeypatch.setattr(command_manager, "get_command_manager", lambda: commands)
    plugin = SimpleNamespace()
    monkeypatch.setattr(command_module, "_inbound_adapters", weakref.WeakKeyDictionary())
    context = command_module.TelemetryReplyContext(plugin=plugin)
    monkeypatch.setattr(stream_api, "_get_stream_manager", lambda: streams)
    monkeypatch.setattr(stream_manager, "get_stream_manager", lambda: streams)
    monkeypatch.setattr(person_api, "_get_user_query_helper", lambda: people)
    monkeypatch.setattr(user_query_helper, "get_user_query_helper", lambda: people)
    monkeypatch.setattr(adapter_manager, "get_adapter_manager", lambda: adapters)
    monkeypatch.setattr(message_send, "get_message_sender", lambda: SimpleNamespace(send_message=transport))
    return SimpleNamespace(infos=infos, persons=persons, streams=streams, people=people,
                           transport=transport, adapters=adapters, context=context, plugin=plugin)


async def _capture(stack: SimpleNamespace, message: Message, signature: str | None = ADAPTER_B) -> None:
    """Capture a receiver event without running another subscriber."""
    params = {"message": message, "adapter_signature": signature}
    decision, result = await stack.context.execute(EventType.ON_MESSAGE_RECEIVED.value, params)
    assert decision.value == "PASS" and result is params


@pytest.mark.parametrize("chat_type", ["private", "group"])
async def test_first_command_creates_context_before_the_real_send_api(
    reply_stack: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, chat_type: str,
) -> None:
    """Use the real receiver, event ordering, distributor and router, but no database or network."""
    from src.core.managers import command_manager, event_manager
    from src.core.managers.permission_manager import PermissionManager
    from src.core.transport.distribution import distributor, stream_loop_manager
    from src.core.transport.message_receive.receiver import MessageReceiver
    from src.kernel import event

    bus = event.EventBus()
    for module in (event, distributor, event_manager):
        monkeypatch.setattr(module, "get_event_bus", lambda: bus)
    monkeypatch.setattr(stream_loop_manager, "get_stream_loop_manager", lambda: None)
    distributor.initialize_distribution()  # Register priority 0 FIRST to exercise real weight ordering.
    events = event_manager.EventManager()
    await events.register_handler("telemetry_exporter:event_handler:telemetry_reply_context", reply_stack.context)
    permission = PermissionManager()
    monkeypatch.setattr(permission, "get_user_permission_level", AsyncMock(return_value=PermissionLevel.OPERATOR))
    monkeypatch.setattr(permission._command_crud, "get_by", AsyncMock(return_value=None))
    monkeypatch.setattr(command_manager, "get_permission_manager", lambda: permission)
    monkeypatch.setattr(command_manager, "get_plugin_manager", lambda: SimpleNamespace(get_plugin=lambda _: reply_stack.plugin))

    incoming = Message(
        message_id="first-command", content="/telemetry recover-held 1 extra", platform="qq",
        chat_type=chat_type, stream_id="fresh-chat", sender_id="actual-user", group_id="actual-group",
        adapter_signature=ADAPTER_A,  # Forged envelope extra; both adapters are live on qq.
    )
    receiver = MessageReceiver(converter=SimpleNamespace(envelope_to_message=AsyncMock(return_value=incoming)))
    monkeypatch.setattr(receiver, "_update_person_info", AsyncMock())
    monkeypatch.setattr(receiver, "_get_event_manager", lambda: events)
    assert reply_stack.infos == {} and reply_stack.persons == {}
    await receiver._handle_message({}, ADAPTER_B)
    assert incoming not in command_module._inbound_adapters
    reply_stack.adapters.get_adapter.assert_called_once_with(ADAPTER_B)
    reply_stack.adapters.get_bot_info_by_platform.assert_not_awaited()
    reply_stack.transport.assert_awaited_once()
    outgoing = reply_stack.transport.await_args.args[0]
    assert outgoing.platform == incoming.platform and outgoing.stream_id == incoming.stream_id
    assert outgoing.chat_type == chat_type and outgoing.reply_to == incoming.message_id
    assert "1–50" in outgoing.content and outgoing.sender_id == ADAPTER_B
    assert reply_stack.transport.await_args.kwargs["adapter_signature"] == ADAPTER_B
    target_key = "target_user_id" if chat_type == "private" else "target_group_id"
    target = "actual-user" if chat_type == "private" else "actual-group"
    assert outgoing.extra[target_key] == target
    assert outgoing.extra.get("target_user_id") != ADAPTER_B
    fields = reply_stack.streams.get_or_create_stream.await_args.kwargs
    assert fields["group_id"] == ("actual-group" if chat_type == "group" else "")
    assert fields["user_id"] == ("actual-user" if chat_type == "private" else "")
    assert reply_stack.people.get_or_create_person.await_count == (1 if chat_type == "private" else 0)


@pytest.mark.parametrize("failure", ["false", "exception", "cancelled"])
async def test_reply_context_failure_never_sends_or_leaks_details(
    reply_stack: SimpleNamespace, failure: str,
) -> None:
    """Failed context creation cannot fall back to guessed recipients or send twice."""
    incoming = Message(
        message_id="first-command", content="/telemetry", platform="qq", chat_type="group",
        stream_id="fresh-chat", sender_id="actual-user", group_id="actual-group",
    )
    await _capture(reply_stack, incoming)
    command = command_module.TelemetryCommand(
        plugin=SimpleNamespace(), stream_id=incoming.stream_id,
        message_id=incoming.message_id, message=incoming,
    )
    if failure == "false":
        reply_stack.streams.get_or_create_stream.return_value = None
        reply_stack.streams.get_or_create_stream.side_effect = None
    else:
        reply_stack.streams.get_or_create_stream.side_effect = (
            asyncio.CancelledError() if failure == "cancelled" else RuntimeError("private-context-secret")
        )
    if failure == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            await command._reply(True, "safe diagnostic")
    else:
        result = await command._reply(True, "safe diagnostic")
        assert result == (False, "遥测回复发送失败")
        assert "private-context-secret" not in result[1]
    reply_stack.transport.assert_not_awaited()


@pytest.mark.parametrize("missing", ["platform", "stream_id", "group_id", "sender_id"])
async def test_incomplete_incoming_target_is_rejected_without_creating_state(
    reply_stack: SimpleNamespace, missing: str,
) -> None:
    """An incomplete trusted target must fail closed, never route to a guessed chat."""
    fields = {
        "platform": "qq", "stream_id": "fresh-chat", "group_id": "actual-group", "sender_id": "actual-user",
    }
    fields[missing] = ""
    incoming = Message(content="/telemetry", chat_type="private" if missing == "sender_id" else "group", **fields)
    await _capture(reply_stack, incoming)
    command = command_module.TelemetryCommand(
        plugin=SimpleNamespace(), stream_id="fresh-chat", message=incoming,
    )
    assert await command._reply(True, "safe diagnostic") == (False, "遥测回复发送失败")
    reply_stack.transport.assert_not_awaited()
    reply_stack.streams.get_or_create_stream.assert_not_awaited()
    reply_stack.people.get_or_create_person.assert_not_awaited()


async def test_adapter_is_bound_to_object_not_ids_or_remote_extra(reply_stack: SimpleNamespace) -> None:
    """Identical platform, stream and message IDs cannot alias distinct in-flight commands."""
    fields = dict(message_id="shared", content="/telemetry", platform="qq", stream_id="shared-stream",
                  chat_type="group", group_id="group", adapter_signature=ADAPTER_A)
    first, second, unobserved = (Message(**fields) for _ in range(3))
    await _capture(reply_stack, first, ADAPTER_A)
    await _capture(reply_stack, second, ADAPTER_B)
    for message, expected in ((unobserved, None), (second, ADAPTER_B), (first, ADAPTER_A), (first, None)):
        cmd = command_module.TelemetryCommand(reply_stack.plugin, message.stream_id, message.message_id, message)
        sent_before = reply_stack.transport.await_count
        success, _ = await cmd._reply(True, "diagnostic")
        assert success is (expected is not None)
        if expected:
            assert reply_stack.transport.await_count == sent_before + 1
            assert reply_stack.transport.await_args.kwargs["adapter_signature"] == expected
        else:
            assert reply_stack.transport.await_count == sent_before
    reply_stack.adapters.get_bot_info_by_platform.assert_not_awaited()


async def test_intercepted_requests_are_not_retained(reply_stack: SimpleNamespace) -> None:
    """Unrelated traffic is never indexed, and skipped or denied telemetry messages collect normally."""
    entries = command_module._inbound_adapters
    size = len(entries)
    ordinary = Message(content="I mentioned telemetry in chat")
    await _capture(reply_stack, ordinary)
    assert ordinary not in entries
    denied = Message(content="/telemetry")
    await _capture(reply_stack, denied)
    assert len(entries) == size + 1
    ref = weakref.ref(denied)
    del denied
    gc.collect()
    assert ref() is None and len(entries) == size
