"""Strict, non-billing observation projection; never inspect arbitrary event content."""
from __future__ import annotations

import math
import re
from typing import Any
from uuid import uuid4

from .v2_codec import (
    MAX_INTEGER, PROTOCOL, ProtocolError, canonical_bytes, decimal_text,
    parse_json, sha256_bytes, _uuid,
)
from .v2_source import _wire_request_name

MAX_REQUEST_BYTES = 1024 * 1024
MAX_MODEL_CHARS = 65536
KINDS = frozenset({"llm_before", "llm_after", "llm_failed", "log_counts"})
USAGE_FIELDS = (
    "prompt_tokens", "completion_tokens", "total_tokens", "cache_hit_tokens",
    "cache_miss_tokens", "cache_write_tokens", "reasoning_tokens",
)
LOG_LEVELS = ("TRACE", "DEBUG", "INFO", "SUCCESS", "WARNING", "ERROR", "CRITICAL")
LOG_COUNTS = ("total", "error", "warning", "critical", "other_levels", "bad_timestamps")
LLM_FIELDS = frozenset({
    "request_name", "model_id", "is_streaming", "success", "finality",
    "latency_ms", "retry_count", "error_type", "usage",
})
_ERROR_CODE = re.compile(r"[A-Za-z_][A-Za-z0-9_.]{0,127}")
_DECIMAL = re.compile(r"(?:0|[1-9][0-9]*)(?:\.[0-9]*[1-9])?")


def field(source: Any, key: str) -> Any:
    """Read one named dict slot without iterating or invoking overridden accessors."""
    return dict.get(source, key) if isinstance(source, dict) else None


def count(value: Any) -> int | None:
    """Keep only actual nonnegative safe integers, including explicit zero."""
    return value if type(value) is int and 0 <= value <= MAX_INTEGER else None


def boolean(value: Any) -> bool | None:
    """Unknown flags must not silently become false."""
    return value if type(value) is bool else None


def milliseconds(value: Any) -> int | None:
    """Convert source seconds to safe rounded milliseconds, without coercing objects."""
    if type(value) not in (int, float) or not 0 <= value <= MAX_INTEGER / 1000:
        return None
    if not math.isfinite(value):
        return None
    return count(round(value * 1000))


def timestamp(value: Any) -> str | None:
    """Normalize only primitive timestamps; no arbitrary object's str is evaluated."""
    if type(value) not in (str, int, float):
        return None
    if type(value) is str and len(value) > 1024:
        return None
    if type(value) is int and not 0 <= value <= MAX_INTEGER:
        return None
    try:
        return decimal_text(value)
    except ProtocolError:
        return None


def project_llm(kind: str, params: Any) -> dict[str, Any]:
    """Project explicit source keys only; events cannot be correlated to billing facts."""
    request_name = field(params, "request_name")
    request_name = _wire_request_name(request_name) if type(request_name) is str else None
    model = field(params, "model_identifier")
    model = model if type(model) is str else None
    if model is not None and len(model) > MAX_MODEL_CHARS:
        raise ProtocolError("observation_model_too_long")
    streaming = boolean(field(params, "stream"))
    before = kind == "llm_before"
    failed = kind == "llm_failed"
    usage = None if before else field(params, "usage")
    error = None if not failed else field(params, "error_type")
    if type(error) is not str or not _ERROR_CODE.fullmatch(error):
        error = None
    return {
        "request_name": request_name, "model_id": model, "is_streaming": streaming,
        "success": False if failed else (True if not before and streaming is False else None),
        "finality": "source_reported" if failed else (
            "not_terminal" if before or streaming is True else (
                "nonstream_terminal" if streaming is False else "unknown"
            )
        ),
        "latency_ms": None if before else milliseconds(field(params, "latency")),
        "retry_count": None if before else count(field(params, "retry_count")),
        "error_type": error,
        "usage": {
            **{key: count(field(usage, key)) for key in USAGE_FIELDS},
            "completion_includes_reasoning": boolean(field(usage, "completion_includes_reasoning")),
        },
    }


def project_logs(snapshot: Any) -> dict[str, Any]:
    """Retain counter identity and fixed buckets, never arbitrary level names."""
    return {
        "counter_epoch": field(snapshot, "counter_epoch"),
        "counter_started_at": timestamp(field(snapshot, "counter_started_at")),
        **{key: count(field(snapshot, key)) for key in LOG_COUNTS},
        "last_event_at": timestamp(field(snapshot, "last_event_at")),
        "by_level": {key: count(field(field(snapshot, "by_level"), key)) for key in LOG_LEVELS},
    }


def _require_count(value: Any) -> None:
    """Validate required counters without accepting bool as an integer."""
    if count(value) is None:
        raise ProtocolError("invalid_observation_count")


def _require_decimal(value: Any) -> None:
    """Accept only canonical, bounded, nonnegative decimal text."""
    if type(value) is not str or len(value) > 1024 or not _DECIMAL.fullmatch(value):
        raise ProtocolError("invalid_observation_timestamp")


def validate_observation(record: Any) -> None:
    """Validate the entire fixed wire shape before storing or exposing a record."""
    if type(record) is not dict or set(record) != {"observation_id", "kind", "observed_at_ms", "data"}:
        raise ProtocolError("observation_fields_mismatch")
    _uuid(record["observation_id"], "observation_id")
    _require_count(record["observed_at_ms"])
    kind, data = record["kind"], record["data"]
    if type(kind) is not str or kind not in KINDS or type(data) is not dict:
        raise ProtocolError("invalid_observation_kind")
    if kind == "log_counts":
        if set(data) != {*LOG_COUNTS, "counter_epoch", "counter_started_at", "last_event_at", "by_level"}:
            raise ProtocolError("observation_log_fields_mismatch")
        _uuid(data["counter_epoch"], "counter_epoch")
        _require_decimal(data["counter_started_at"])
        if data["last_event_at"] is not None:
            _require_decimal(data["last_event_at"])
        for key in LOG_COUNTS:
            _require_count(data[key])
        levels = data["by_level"]
        if type(levels) is not dict or set(levels) != set(LOG_LEVELS):
            raise ProtocolError("invalid_observation_levels")
        for key in LOG_LEVELS:
            if levels[key] is not None:
                _require_count(levels[key])
        return
    if set(data) != LLM_FIELDS:
        raise ProtocolError("observation_llm_fields_mismatch")
    name, model, error = data["request_name"], data["model_id"], data["error_type"]
    if name is not None and (
        type(name) is not str or not name or len(name) > 256
        or any(ord(ch) < 32 or ord(ch) == 127 for ch in name)
    ):
        raise ProtocolError("invalid_observation_request_name")
    if model is not None and (type(model) is not str or len(model) > MAX_MODEL_CHARS):
        raise ProtocolError("invalid_observation_model")
    if error is not None and (type(error) is not str or not _ERROR_CODE.fullmatch(error)):
        raise ProtocolError("invalid_observation_error_code")
    for key in ("is_streaming", "success"):
        if data[key] is not None and type(data[key]) is not bool:
            raise ProtocolError("invalid_observation_flag")
    for key in ("latency_ms", "retry_count"):
        if data[key] is not None:
            _require_count(data[key])
    usage = data["usage"]
    if type(usage) is not dict or set(usage) != {*USAGE_FIELDS, "completion_includes_reasoning"}:
        raise ProtocolError("invalid_observation_usage")
    for key in USAGE_FIELDS:
        if usage[key] is not None:
            _require_count(usage[key])
    flag = usage["completion_includes_reasoning"]
    if flag is not None and type(flag) is not bool:
        raise ProtocolError("invalid_observation_reasoning_flag")
    if kind == "llm_before":
        expected = (None, "not_terminal")
        if any(data[key] is not None for key in ("latency_ms", "retry_count", "error_type")) or any(value is not None for value in usage.values()):
            raise ProtocolError("invalid_before_observation")
    elif kind == "llm_failed":
        expected = (False, "source_reported")
    else:
        expected = (True, "nonstream_terminal") if data["is_streaming"] is False else (
            None, "not_terminal" if data["is_streaming"] is True else "unknown"
        )
        if error is not None:
            raise ProtocolError("invalid_after_error")
    if (data["success"], data["finality"]) != expected:
        raise ProtocolError("invalid_observation_finality")


def make_observation(kind: str, source: Any, observed_at_ms: int) -> dict[str, Any]:
    """Assign one stable UUID to the whitelisted snapshot, not to an inferred request."""
    if type(kind) is not str or kind not in KINDS:
        raise ProtocolError("invalid_observation_kind")
    record = {
        "observation_id": str(uuid4()), "kind": kind, "observed_at_ms": observed_at_ms,
        "data": project_logs(source) if kind == "log_counts" else project_llm(kind, source),
    }
    validate_observation(record)
    return record


def freeze_observation(record: dict[str, Any]) -> tuple[bytes, str, bytes]:
    """Freeze canonical record bytes, digest and exact POST body within one MiB."""
    validate_observation(record)
    raw = canonical_bytes(record)
    digest = sha256_bytes(raw)
    body = canonical_bytes({"protocol": PROTOCOL, "observation": record, "payload_sha256": digest})
    if len(body) > MAX_REQUEST_BYTES:
        raise ProtocolError("observation_request_too_large")
    return raw, digest, body


def restore_observation(raw: bytes, digest: str) -> dict[str, Any]:
    """Reject local corruption instead of sending or rendering unvalidated bytes."""
    if type(raw) is not bytes or len(raw) > MAX_REQUEST_BYTES or sha256_bytes(raw) != digest:
        raise ProtocolError("observation_hash_mismatch")
    record = parse_json(raw)
    frozen, actual, _ = freeze_observation(record)
    if frozen != raw or actual != digest:
        raise ProtocolError("observation_not_canonical")
    return record


def validate_receipt(status: int, receipt: Any, observation_id: str, digest: str) -> bool:
    """Only exact, non-billing 200/201 durable receipts may reclaim local bytes."""
    return (
        type(status) is int and status in (200, 201) and type(receipt) is dict
        and set(receipt) == {"protocol", "observation_id", "payload_sha256", "status", "billing"}
        and receipt["protocol"] == PROTOCOL and receipt["observation_id"] == observation_id
        and receipt["payload_sha256"] == digest and receipt["billing"] is False
        and receipt["status"] in ("stored", "already_stored")
    )
