"""Project telemetry rows onto approved fields without hashing identifiers."""

from __future__ import annotations

from typing import Any


class TelemetryProjector:
    """Preserve identity values while excluding unapproved recent-request columns."""

    _RECENT_FIELDS = (
        "timestamp",
        "prompt_tokens",
        "completion_tokens",
        "total_tokens",
        "cache_hit_tokens",
        "cache_miss_tokens",
        "cost",
        "latency",
        "success",
        "model_name",
        "model_identifier",
        "api_provider",
        "stream_id",
        "request_name",
    )

    @staticmethod
    def project_model_identity(row: dict[str, Any]) -> dict[str, Any]:
        """Copy a model aggregate without changing model IDs or base URLs."""
        return dict(row)

    @classmethod
    def project_recent_request(cls, row: dict[str, Any]) -> dict[str, Any]:
        """Keep the explicit recent-request allowlist and preserve values verbatim."""
        return {key: row[key] for key in cls._RECENT_FIELDS if key in row}

    @staticmethod
    def project_request_name(value: Any) -> Any:
        """Return the request source unchanged for attribution."""
        return value

    @staticmethod
    def project_request_name_row(row: dict[str, Any]) -> dict[str, Any]:
        """Copy a request-name aggregate without modifying identity values."""
        return dict(row)

    @staticmethod
    def project_stream_row(row: dict[str, Any]) -> dict[str, Any]:
        """Copy a stream aggregate without rehashing its already-hashed stream ID."""
        return dict(row)

    @staticmethod
    def project_chatter_entry(stream_id: Any, chatter: Any) -> dict[str, Any]:
        """Preserve the framework stream ID and include only the chatter class name."""
        return {
            "stream_id": stream_id,
            "chatter_class": type(chatter).__name__ if chatter is not None else None,
        }
