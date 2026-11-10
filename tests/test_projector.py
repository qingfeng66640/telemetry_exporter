"""Telemetry identity projection without identifier hashing."""

from __future__ import annotations

from telemetry_exporter.config import TelemetryExporterConfig
from telemetry_exporter.projector import TelemetryProjector


def test_config_has_no_privacy_section() -> None:
    """The plugin no longer exposes configurable identifier hashing."""
    config = TelemetryExporterConfig()

    assert not hasattr(config, "privacy")


def test_model_aggregate_preserves_model_and_base_url_values() -> None:
    """Legacy model aggregates retain their original identity fields verbatim."""
    projector = TelemetryProjector()
    row = {
        "model_name": "Model-X",
        "model_identifier": "vendor:model-x",
        "api_provider": "https://private.example/v1",
        "total_requests": 1,
    }

    projected = projector.project_model_identity(row)

    assert projected == row
    assert projected is not row


def test_recent_request_preserves_identity_and_excludes_unapproved_columns() -> None:
    """Recent details retain request source, stream ID and URL but exclude prompt text."""
    projector = TelemetryProjector()
    row = {
        "model_name": "Model-X",
        "model_identifier": "vendor:model-x",
        "api_provider": "https://private.example/v1",
        "stream_id": "framework-hashed-stream-id",
        "request_name": "sub_agent:alice:context_compression",
        "total_tokens": 10,
        "prompt": "must remain excluded",
        "response": "must remain excluded",
    }

    projected = projector.project_recent_request(row)

    assert projected["model_name"] == "Model-X"
    assert projected["model_identifier"] == "vendor:model-x"
    assert projected["api_provider"] == "https://private.example/v1"
    assert projected["stream_id"] == "framework-hashed-stream-id"
    assert projected["request_name"] == "sub_agent:alice:context_compression"
    assert "prompt" not in projected and "response" not in projected


def test_request_aggregate_preserves_identity_sets_verbatim() -> None:
    """Aggregated request names and model/base URL sets are never transformed."""
    projector = TelemetryProjector()
    row = {
        "request_name": "plugin:feature:alice",
        "model_identifier": "vendor:model-x",
        "model_identifiers": ["vendor:model-x", "vendor:model-y"],
        "model_names": ["Model-X", "Model-Y"],
        "base_urls": ["https://private.example/v1"],
        "request_count": 2,
    }

    projected = projector.project_request_name_row(row)

    assert projected == row
    assert projected is not row


def test_stream_aggregates_and_chatter_entries_keep_stream_id_unchanged() -> None:
    """Already-hashed framework stream IDs are not hashed a second time."""
    projector = TelemetryProjector()
    stream_row = {"stream_id": "framework-hashed-stream-id", "total_requests": 1}
    chatter = object()

    assert projector.project_stream_row(stream_row) == stream_row
    assert projector.project_chatter_entry("framework-hashed-stream-id", chatter) == {
        "stream_id": "framework-hashed-stream-id",
        "chatter_class": "object",
    }
