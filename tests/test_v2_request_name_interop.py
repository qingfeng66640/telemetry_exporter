"""Exercise the request-name contract through both real codecs, without a database."""
from __future__ import annotations

import importlib.util
import os
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from telemetry_exporter.v2_codec import canonical_bytes, make_content, parse_json, validate_content
from telemetry_exporter.v2_source import record_from_source

STREAM = "11111111-1111-4111-8111-111111111111"
EPOCH = "22222222-2222-4222-8222-222222222222"
ANCHOR = 1800000000


@pytest.fixture
def receiver_codec() -> ModuleType:
    """Load only the receiver's pure protocol validator from the configured checkout."""
    root = os.environ.get("TELEMETRY_RECEIVER_ROOT")
    if not root:
        pytest.skip("TELEMETRY_RECEIVER_ROOT is not configured")
    spec = importlib.util.spec_from_file_location(
        "receiver_request_name_codec", Path(root) / "server/app/core/batch_v2.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def content_for_name(name: str | None) -> dict[str, Any]:
    """Use the real source projection rather than hand-writing an already-clean record."""
    row = {
        "id": 1, "timestamp": ANCHOR - 10,
        "model_name": "模型α", "model_identifier": "synthetic:model",
        "api_provider": "https://private.invalid/not-exported", "request_name": name,
        "prompt_tokens": 80, "completion_tokens": 20, "total_tokens": 100,
        "cache_hit_tokens": 0, "cache_miss_tokens": 80, "cache_write_tokens": 0,
        "cost": 0.01, "latency": 0.125, "retry_count": 0, "success": 1, "stream": 0,
    }
    record = record_from_source(row, EPOCH, ANCHOR * 1000 + 1000)
    return make_content(
        STREAM, EPOCH, 0, ANCHOR, [record], {"status": "complete", "reasons": []}, {}
    )


@pytest.mark.parametrize(
    ("source_name", "expected"),
    [(None, None), ("", None), ("插件:feature:alice", "插件:feature:alice"),
     ("r" * 256, "r" * 256), ("r" * 257, "r" * 256),
     ("r" * 250 + "\n", "r" * 250 + r"\u000a"),
     ("r" * 251 + "\n", "r" * 251),
     ("r" * 249 + "\n" + "suffix", "r" * 249 + r"\u000a" + "s")]
    + [("prefix" + chr(code) + "suffix", "prefix" + f"\\u{code:04x}" + "suffix")
       for code in (*range(32), 127)],
)
def test_real_source_request_name_is_accepted_unchanged_by_both_codecs(
    receiver_codec: ModuleType, source_name: str | None, expected: str | None,
) -> None:
    """ASCII controls stay as bounded literal escapes, never decoded or attributed."""
    content = content_for_name(source_name)
    record = content["payload"]["request_records"][0]
    assert record["request_name"] == expected
    assert expected is None or len(expected) <= 256
    assert record["attribution_status"] == "unknown"
    assert all(record[field] is None for field in ("origin_plugin", "origin_service", "origin_component"))
    validate_content(content)
    raw = canonical_bytes(content)
    assert b"private.invalid" not in raw
    received = receiver_codec.strict_loads(raw)
    assert receiver_codec.validate_content(received) is received
    assert received["payload"]["request_records"][0]["request_name"] == expected
    assert receiver_codec.canonical_json(received) == raw
    assert parse_json(raw) == content
