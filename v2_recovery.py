"""Bounded HELD recovery policy and local validation, without network or rewriting."""

from __future__ import annotations

from typing import Any

from .v2_codec import MAX_BATCH_BYTES, WINDOW_SECONDS, parse_json, sha256_bytes, validate_content

RECOVERY_MIN_MS = 60_000
RECOVERY_MAX_MS = 3_600_000
RECOVERY_LIMIT = 50
LEGACY_RECOVERY_ERROR_CONTRACT = "delivery-errors/1"
COMPATIBILITY_CODES = frozenset({
    "unsupported_protocol", "unsupported_batch_capability",
    "receiver_identity_capability_required", "receiver_log_capability_required",
})
ERROR_CATEGORIES = frozenset({
    "compatibility", "permanent", "auth", "fenced", "transient",
    "invalid_batch", "conflict", "capacity", "unknown",
})


def recovery_delay_ms(attempt: int) -> int:
    """Use persisted attempt counts with a hard one-minute floor and one-hour cap."""
    return min(RECOVERY_MAX_MS, RECOVERY_MIN_MS * 2 ** min(max(attempt - 1, 0), 6))


def batch_requirements(content: dict[str, Any]) -> dict[str, int]:
    """Extract only known feature requirements from locally validated batch fields."""
    records = content["payload"]["request_records"]
    extended = max((len(record.get(field) or "") for record in records
                    for field in ("model_id", "model_name")), default=0)
    result = {}
    if any(len(record.get("model_id") or "") > 1024
           or len(record.get("model_name") or "") > 256 for record in records):
        result["model_identity_extended"] = extended

    def has_counter(value: Any) -> bool:
        """Search bounded snapshot objects without inspecting or exporting log text."""
        return isinstance(value, dict) and (
            "counter_epoch" in value or "counter_started_at" in value
            or any(has_counter(child) for child in value.values())
        )

    if has_counter(content["payload"]["snapshot_metrics"]):
        result["log_counter_identity"] = 1
    return result


def validate_recovery_batch(batch: dict[str, Any], identity: dict[str, Any]) -> dict[str, int]:
    """Validate frozen hash, protocol and full local schema before any recovery request."""
    raw = batch["content_bytes"]
    if (not isinstance(raw, bytes) or len(raw) > MAX_BATCH_BYTES
            or len(raw) != batch["content_size"]
            or sha256_bytes(raw) != batch["payload_sha256"]):
        raise ValueError("local_batch_invalid")
    content = parse_json(raw)
    validate_content(content)
    expected = {
        "stream_id": identity["stream_id"], "source_epoch": identity["source_epoch"],
        "seq": batch["seq"], "batch_id": batch["batch_id"],
        "window_start": identity["anchor"] + batch["seq"] * WINDOW_SECONDS,
        "window_end": identity["anchor"] + (batch["seq"] + 1) * WINDOW_SECONDS,
    }
    if any(type(content[key]) is not type(value) or content[key] != value
           for key, value in expected.items()):
        raise ValueError("local_batch_invalid")
    return batch_requirements(content)
