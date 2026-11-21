"""Explicit receiver error codes retain safe diagnostics without granting recovery by category."""

from __future__ import annotations

import ast
import json
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from telemetry_exporter import v2_transport as transport_module
from telemetry_exporter.v2_codec import PROTOCOL
from telemetry_exporter.v2_transport import (
    CAPACITY_CODES, COMPATIBILITY_CODES, CONFLICT_CODES, FENCING_CODES,
    INVALID_BATCH_CODES, DeliveryError, check_http,
)
from test_v2_held_recovery import attach_capabilities, capabilities
from test_v2_runtime import FakeSource, runtime_for

ENUM_NAMES = ("COMPATIBILITY_CODES", "FENCING_CODES", "CAPACITY_CODES",
              "CONFLICT_CODES", "INVALID_BATCH_CODES")
ACCEPTED_CASES = (
    [(status, code, "compatibility") for status in (400, 422, 426) for code in sorted(COMPATIBILITY_CODES)]
    + [(409, code, "fenced") for code in sorted(FENCING_CODES)]
    + [(status, code, "capacity") for status in (408, 429, 500, 503, 599) for code in sorted(CAPACITY_CODES)]
    + [(status, code, "conflict") for status in (409, 422) for code in sorted(CONFLICT_CODES)]
    + [(status, code, "invalid_batch") for status in (400, 415, 422) for code in sorted(INVALID_BATCH_CODES)]
    + [(status, code, "invalid_batch") for status in (410, 413)
       for code in ("body_capacity", "digest_mismatch")]
)


def classify(status: int, code: Any, *, protocol: str = PROTOCOL, category: Any = "compatibility") -> DeliveryError:
    """Materialize only the client's safe error; remote message/category must not survive."""
    response = httpx.Response(status, json={"protocol": protocol, "error": {
        "code": code, "category": category, "message": "private-message-path-token",
    }}, headers={"Retry-After": "90"})
    with pytest.raises(DeliveryError) as caught:
        check_http(response, 100)
    return caught.value


@pytest.mark.parametrize("status,code,category", ACCEPTED_CASES)
def test_all_receiver_enumerated_codes_keep_safe_specific_diagnostics(
    status: int, code: str, category: str,
) -> None:
    """The allowlist is exact, and status-specific actions are independent of remote category."""
    error = classify(status, code, category="private-category-token")
    assert error.code == code and error.http_status == status
    assert error.category == category
    assert error.compatibility is (category == "compatibility")
    assert error.fenced is (category == "fenced")
    assert error.auth is False
    assert error.held is (category != "capacity")
    if category == "capacity":
        assert error.retry_after_seconds == 90
    assert "private" not in repr(vars(error)) + str(error)


@pytest.mark.parametrize("status,code,category", [
    (418, "unsupported_protocol", "unknown"),
    (418, "unsupported_batch_capability", "unknown"),
    (404, "unsupported_protocol", "unknown"),
    (409, "unsupported_protocol", "unknown"),
    (415, "unsupported_protocol", "unknown"),
    (418, "aggregate_mismatch", "unknown"),
    (409, "digest_mismatch", "unknown"),
    (400, "identity_conflict", "unknown"),
    (422, "server_busy", "unknown"),
    (422, "writer_fenced", "unknown"),
    (426, "aggregate_mismatch", "unknown"),
    (503, "aggregate_mismatch", "transient"),
    (408, "unsupported_protocol", "transient"),
    (429, "identity_conflict", "capacity"),
    (410, "unsupported_protocol", "invalid_batch"),
    (413, "unsupported_batch_capability", "invalid_batch"),
])
def test_known_code_wrong_http_status_never_grants_recovery(status: int, code: str, category: str) -> None:
    """A known spelling is not an authorization to reinterpret a different HTTP response."""
    error = classify(status, code)
    assert error.code == f"http_{status}"
    assert error.http_status == status and error.category == category
    assert not error.compatibility and not error.auth and not error.fenced
    assert error.held is (400 <= status < 500 and status not in (408, 429))


@pytest.mark.parametrize("status", [400, 401, 403, 408, 409, 410, 413, 415, 418, 422, 426, 429, 503])
@pytest.mark.parametrize("code", ["private_secret_shaped_token", "invalid_private_token", "aggregate_mismatch_private",
                                  ["unsupported_protocol"], {"code": "unsupported_protocol"}, None])
def test_unknown_or_malicious_codes_are_never_echoed(status: int, code: Any) -> None:
    """Even syntactically valid error-like secrets cannot enter the public/persistent diagnostic."""
    error = classify(status, code)
    assert error.code == ("credentials_rejected" if status in (401, 403) else f"http_{status}")
    assert error.http_status == status and not error.compatibility
    assert "private" not in str(error) + repr(vars(error))
    assert error.auth is (status in (401, 403))


@pytest.mark.parametrize("status", [401, 403, 410, 413, 418])
@pytest.mark.parametrize("code", sorted(COMPATIBILITY_CODES | FENCING_CODES))
def test_auth_permanent_and_unknown_http_precedence_is_not_weakened(status: int, code: str) -> None:
    """Malicious compatibility categories cannot unpause credentials or thaw permanent statuses."""
    error = classify(status, code)
    assert not error.compatibility and not error.fenced
    assert error.auth is (status in (401, 403))
    assert error.held is (status not in (401, 403))


@pytest.mark.parametrize("status,code", [(422, "aggregate_mismatch"), (409, "identity_conflict"),
                                       (503, "server_busy"), (426, "unsupported_protocol")])
def test_missing_protocol_does_not_authorize_safe_code(status: int, code: str) -> None:
    """Code retention requires the agreed envelope protocol, not merely a familiar label."""
    error = classify(status, code, protocol="private-protocol")
    assert error.code == f"http_{status}" and not error.compatibility


@pytest.mark.parametrize("status,code,expected,category", [
    (422, "aggregate_mismatch", "aggregate_mismatch", "invalid_batch"),
    (422, "digest_mismatch", "digest_mismatch", "invalid_batch"),
    (409, "identity_conflict", "identity_conflict", "conflict"),
    (503, "server_busy", "server_busy", "capacity"),
    (418, "unsupported_batch_capability", "http_418", "unknown"),
    (422, "private_secret_shaped_token", "http_422", "unknown"),
    (413, "body_capacity", "body_capacity", "invalid_batch"),
    (409, "writer_fenced", "writer_fenced", "fenced"),
])
async def test_specific_diagnostics_survive_sqlite_settlement_and_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int, code: str, expected: str, category: str,
) -> None:
    """The new categories persist through the existing CAS path and cannot become legacy-422 eligible."""
    clock = SimpleNamespace(now=1200.125)
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock, lambda _: httpx.Response(
        status, json={"protocol": PROTOCOL, "error": {
            "code": code, "category": "compatibility", "message": "private-message-path-token",
        }},
    ))
    try:
        clock.now = 1500
        await runtime.seal_once()
        await runtime.first_send_once()
        failure = runtime.status()["delivery"]["last_failure"]
        assert (failure["code"], failure["category"], failure["http_status"]) == (expected, category, status)
        assert runtime.status()["transport"]["last_failure"]["code"] == expected
        if category == "fenced":
            assert runtime.transport.pause_reason == "server_fenced"
            assert not runtime.resume_credentials()
        assert "private" not in json.dumps(runtime.status())
    finally:
        await runtime.stop()
    runtime = await runtime_for(tmp_path, monkeypatch, FakeSource(), clock)
    probes: list[str] = []
    attach_capabilities(runtime, lambda request: probes.append(request.url.path) or httpx.Response(200, json=capabilities()))
    try:
        assert runtime.status()["delivery"]["last_failure"] == failure
        clock.now += 3600
        assert (await runtime.recovery_once())["checked"] == 0
        assert (await runtime.recover_held())["checked"] == 0
        assert probes == []
    finally:
        await runtime.stop()


def literal_allowlists(path: Path, *, resolve_exports: bool = True) -> dict[str, frozenset[str]]:
    """Resolve explicit sibling re-exports once, without executing imports or scanning directories."""
    module = ast.parse(path.read_text(encoding="utf-8"))
    result = {}
    for statement in module.body:
        if isinstance(statement, ast.ImportFrom) and resolve_exports:
            exports = [item for item in statement.names if (item.asname or item.name) in ENUM_NAMES]
            if not exports:
                continue
            assert statement.level == 1 and statement.module is not None
            assert statement.module.isidentifier()
            definitions = literal_allowlists(path.with_name(statement.module + ".py"), resolve_exports=False)
            for item in exports:
                result[item.asname or item.name] = definitions[item.name]
        if not isinstance(statement, ast.Assign) or len(statement.targets) != 1:
            continue
        name = statement.targets[0]
        if not isinstance(name, ast.Name) or name.id not in ENUM_NAMES:
            continue
        value = statement.value
        assert isinstance(value, ast.Call) and isinstance(value.func, ast.Name)
        assert value.func.id == "frozenset" and len(value.args) == 1 and not value.keywords
        result[name.id] = frozenset(ast.literal_eval(value.args[0]))
    return result


def test_local_error_enumerations_equal_receiver_contract_without_importing_it() -> None:
    """AST-read only the five literal allowlists; never import receiver code or scan its source tree."""
    root = os.environ.get("TELEMETRY_RECEIVER_ROOT")
    if not root:
        pytest.skip("TELEMETRY_RECEIVER_ROOT is not configured")
    path = Path(root) / "server/app/core/delivery_contract.py"
    mirrored = literal_allowlists(path)
    assert set(mirrored) == set(ENUM_NAMES)
    for name in ENUM_NAMES:
        assert getattr(transport_module, name) == mirrored[name], name
