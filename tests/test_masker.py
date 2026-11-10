"""Legacy telemetry masking boundaries for model and non-model identities."""

from __future__ import annotations

from telemetry_exporter.masker import IdentifierMasker


def test_model_aggregate_keeps_raw_model_fields_but_masks_base_url() -> None:
    """Model names and IDs stay usable while the legacy URL field remains protected."""
    masker = IdentifierMasker(hash_enabled=True, salt="test", expose_model=False)
    row = {
        "model_name": "Model-X",
        "model_identifier": "vendor:model-x",
        "api_provider": "https://private.example/v1",
        "total_requests": 1,
    }

    masked = masker.mask_model_identity(row)

    assert masked["model_name"] == row["model_name"]
    assert masked["model_identifier"] == row["model_identifier"]
    assert "model_name_hash" not in masked
    assert "model_identifier_hash" not in masked
    assert "api_provider" not in masked
    assert masked["api_provider_hash"] == masker.mask_id(row["api_provider"])
    assert row["api_provider"] == "https://private.example/v1"


def test_recent_request_keeps_model_fields_and_still_masks_stream_and_request_name() -> None:
    """Changing model identity handling must not weaken other identifier masking."""
    masker = IdentifierMasker(hash_enabled=True, salt="test", expose_model=False)
    row = {
        "model_name": "Model-X",
        "model_identifier": "vendor:model-x",
        "api_provider": "https://private.example/v1",
        "stream_id": "private-stream",
        "request_name": "sub_agent:alice:context_compression",
        "total_tokens": 10,
        "prompt": "must remain excluded",
    }

    masked = masker.mask_recent_request(row)

    assert masked["model_name"] == "Model-X"
    assert masked["model_identifier"] == "vendor:model-x"
    assert "model_name_hash" not in masked
    assert "model_identifier_hash" not in masked
    assert masked["api_provider_hash"] == masker.mask_id(row["api_provider"])
    assert masked["stream_id"] == masker.mask_stream_id("private-stream")
    assert masked["request_name"] == masker.mask_request_name(row["request_name"])
    assert "private-stream" not in str(masked)
    assert "alice" not in str(masked)
    assert "prompt" not in masked


def test_request_aggregate_keeps_model_sets_and_masks_base_url_set() -> None:
    """Aggregated model dimensions remain raw; the URL set is not exposed."""
    masker = IdentifierMasker(hash_enabled=True, salt="test", expose_model=False)
    row = {
        "request_name": "chat",
        "model_identifier": "vendor:model-x",
        "model_identifiers": ["vendor:model-x", "vendor:model-y"],
        "model_names": ["Model-X", "Model-Y"],
        "base_urls": ["https://private.example/v1"],
        "request_count": 2,
    }

    masked = masker.mask_by_request_name_row(row)

    assert masked["model_identifier"] == "vendor:model-x"
    assert masked["model_identifiers"] == ["vendor:model-x", "vendor:model-y"]
    assert masked["model_names"] == ["Model-X", "Model-Y"]
    assert "model_identifiers_hash" not in masked
    assert "model_names_hash" not in masked
    assert "base_urls" not in masked
    assert masked["base_urls_hash"] == [masker.mask_id("https://private.example/v1")]


def test_legacy_exposure_option_only_controls_base_url_fields() -> None:
    """The retained setting may expose legacy URLs but never hashes model fields."""
    masker = IdentifierMasker(hash_enabled=True, salt="test", expose_model=True)
    row = {
        "model_name": "Model-X",
        "model_identifier": "vendor:model-x",
        "api_provider": "https://private.example/v1",
    }

    masked = masker.mask_model_identity(row)

    assert masked == row
    assert "model_name_hash" not in masked
    assert "model_identifier_hash" not in masked
