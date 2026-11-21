"""Isolated durability, source-watermark and retry tests for the v2 SQLite spool."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from telemetry_exporter import v2_codec as codec_module
from telemetry_exporter import v2_spool as spool_module
from telemetry_exporter.v2_codec import PROTOCOL, ProtocolError, aggregate_records, sha256_bytes
from telemetry_exporter.v2_spool import (
    ClockRegressionError,
    DurableSpool,
    SourceResetRequired,
    SpoolCapacityError,
    SpoolOwnershipError,
    SpoolStateError,
)

BASE_MS = 1_800_000
WINDOW_MS = 300_000


class Clock:
    """Thread-safe-enough deterministic wall clock for explicitly ordered tests."""

    def __init__(self, milliseconds: int = BASE_MS + 10_000) -> None:
        """Start inside a UTC-aligned five-minute window."""
        self.ms = milliseconds

    def __call__(self) -> float:
        """Return the callable clock's seconds API."""
        return self.ms / 1000


@pytest.fixture()
def spool(tmp_path: Path) -> Iterator[tuple[DurableSpool, Clock]]:
    """Use only pytest's explicitly configured, workspace-local temporary root."""
    clock = Clock()
    instance = DurableSpool(tmp_path / "outbox.sqlite3", now=clock)
    instance.bootstrap(0, clock.ms)
    try:
        yield instance, clock
    finally:
        instance.close()


def record(instance: DurableSpool, source_id: int, **overrides: Any) -> dict[str, Any]:
    """Create a complete safe source record, preserving its real model identifier."""
    epoch = instance.identity()["source_epoch"]
    result = {
        "record_id": f"{epoch}:{source_id}", "source_record_id": source_id,
        "request_recorded_at_ms": 1, "observed_at_ms": 2,
        "model_id": "actual-model-id", "model_name": "Actual Model",
        "provider_id": None, "identity_mode": "plain",
        "input_tokens": 3, "output_tokens": 2, "total_tokens": 5,
        "cache_read_tokens": None, "cache_miss_tokens": None,
        "cache_write_tokens": None, "cache_metric_basis": "read_plus_miss",
        "cache_usage_status": "legacy_ambiguous", "origin_plugin": None,
        "origin_service": None, "origin_component": None,
        "attribution_status": "unknown", "request_name": "chat",
        "success": True, "error_type": None, "latency_ms": 50,
        "retry_count": 0, "is_streaming": False, "cost": "0.01", "currency": None,
        "usage_status": "legacy_ambiguous", "source_record_granularity": "source_record",
    }
    result.update(overrides)
    return result


def content(instance: DurableSpool, seq: int) -> dict[str, Any]:
    """Read and parse only one batch's private immutable bytes."""
    batch = instance.get_batch(f"{instance.identity()['stream_id']}:{seq}")
    assert batch is not None and isinstance(batch["content_bytes"], bytes)
    assert sha256_bytes(batch["content_bytes"]) == batch["payload_sha256"]
    return json.loads(batch["content_bytes"])


def receipt(batch: dict[str, Any], **overrides: Any) -> dict[str, Any]:
    """Create the full durable-receipt wire shape, not a partial-part ACK."""
    result = {
        "protocol": PROTOCOL, "stream_id": batch["stream_id"], "seq": batch["seq"],
        "batch_id": batch["batch_id"], "payload_sha256": batch["payload_sha256"],
        "status": "stored", "ordering_state": "pending_apply",
        "applied_through_seq": -1, "missing_expected_seq": 0,
    }
    result.update(overrides)
    return result


def seal(instance: DurableSpool, clock: Clock, count: int = 1) -> list[dict[str, Any]]:
    """Advance to an exact boundary and seal every elapsed window."""
    clock.ms = BASE_MS + count * WINDOW_MS
    return instance.seal_due(clock.ms)


def assert_ledger(instance: DurableSpool) -> None:
    """Independently recalculate the persistent logical allocation ledger."""
    total = spool_module._METADATA_BYTES
    for table in ("windows", "records", "batches"):
        total += instance._db.execute(
            f"SELECT COALESCE(SUM(logical_bytes),0) FROM {table}"
        ).fetchone()[0]
    assert instance.status()["logical_bytes"] == total


def test_actual_connection_is_wal_full_and_foreign_keys(spool: tuple[DurableSpool, Clock]) -> None:
    """Durability assertions apply to the actual writing connection, not a fresh reader."""
    instance, _ = spool
    assert instance._db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert instance._db.execute("PRAGMA synchronous").fetchone()[0] == 2
    assert instance._db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    assert 0 < instance._db.execute("PRAGMA busy_timeout").fetchone()[0] <= 2000
    assert_ledger(instance)


def test_uninitialized_identity_is_stable_and_baseline_excludes_history(tmp_path: Path) -> None:
    """Reopening an uninitialized spool does not generate another owner or source epoch."""
    path = tmp_path / "baseline.sqlite3"
    clock = Clock()
    with DurableSpool(path, now=clock) as instance:
        initial = instance.identity()
        assert initial["source_cursor"] is None
        assert initial["anchor"] is None
        assert initial["ready"] is False
        with pytest.raises(SpoolStateError, match="bootstrap_required"):
            instance.observe([], 0, observed_at_ms=clock.ms)
    with DurableSpool(path, now=clock) as instance:
        assert instance.identity() == initial
        instance.bootstrap(42, clock.ms)
        assert instance.identity()["anchor"] == BASE_MS // 1000
        instance.observe([record(instance, 41), record(instance, 43)], 43, observed_at_ms=clock.ms)
        seal(instance, clock)
        payload = content(instance, 0)["payload"]
        assert [item["source_record_id"] for item in payload["request_records"]] == [43]
        assert payload["coverage"] == {"status": "partial", "reasons": ["partial_start"]}
        instance.bootstrap(42, clock.ms)
        assert instance.identity()["source_cursor"] == 43
        with pytest.raises(SpoolStateError, match="already_bootstrapped"):
            instance.bootstrap(43, clock.ms)


def test_none_baseline_keeps_stream_sequence_and_acked_batches(tmp_path: Path) -> None:
    """Source enablement cannot reset an already sending unavailable-only stream."""
    clock = Clock()
    with DurableSpool(tmp_path / "disabled.sqlite3", now=clock) as instance:
        instance.bootstrap(None, clock.ms)
        initial = instance.identity()
        assert initial["ready"] is False
        assert initial["source_cursor"] is None
        seal(instance, clock)
        assert content(instance, 0)["payload"]["coverage"]["status"] == "unavailable"
        claimed = instance.get_due(clock.ms)
        assert claimed is not None and instance.acknowledge(receipt(claimed))
        clock.ms += 1000
        instance.bootstrap(500, clock.ms)
        updated = instance.identity()
        assert updated["stream_id"] == initial["stream_id"]
        assert updated["source_epoch"] == initial["source_epoch"]
        assert updated["owner_token"] == initial["owner_token"]
        assert updated["anchor"] == initial["anchor"]
        assert updated["next_seq"] == 1
        assert updated["source_cursor"] == 500
        assert updated["ready"] is True
        assert instance.get_batch(claimed["batch_id"])["status"] == "acked"
        instance.observe([record(instance, 500), record(instance, 501)], 501, observed_at_ms=clock.ms)
        seal(instance, clock, 2)
        payload = content(instance, 1)["payload"]
        assert [item["source_record_id"] for item in payload["request_records"]] == [501]
        assert payload["coverage"]["status"] == "partial"
        assert "partial_start" in payload["coverage"]["reasons"]
        assert_ledger(instance)


def test_observe_requires_explicit_numeric_baseline(tmp_path: Path) -> None:
    """A disabled source is not guessed to have a zero high-water mark."""
    clock = Clock()
    with DurableSpool(tmp_path / "none.sqlite3", now=clock) as instance:
        instance.bootstrap(None, clock.ms)
        with pytest.raises(SpoolStateError, match="source_baseline_required"):
            instance.observe([], 0, observed_at_ms=clock.ms)
        instance.mark_unavailable(clock.ms, "source_disabled")
        assert instance.identity()["source_cursor"] is None


def test_first_window_and_exact_boundary_observation(spool: tuple[DurableSpool, Clock]) -> None:
    """Windows are 300-second half-open ranges; request timestamps do not assign them."""
    instance, clock = spool
    first = record(instance, 1)
    instance.observe([first], 1, observed_at_ms=clock.ms)
    assert first["observed_at_ms"] == 2  # The caller's page is not mutated.
    assert instance.seal_due(BASE_MS + WINDOW_MS - 1) == []
    seal(instance, clock)
    instance.observe([record(instance, 2)], 2, observed_at_ms=BASE_MS - WINDOW_MS)
    seal(instance, clock, 2)
    a, b = content(instance, 0), content(instance, 1)
    assert a["window_end"] - a["window_start"] == 300
    assert a["window_end"] == b["window_start"]
    assert a["payload"]["request_records"][0]["source_record_id"] == 1
    observed = b["payload"]["request_records"][0]
    assert observed["source_record_id"] == 2
    assert observed["observed_at_ms"] == BASE_MS + WINDOW_MS
    assert observed["request_recorded_at_ms"] == 1
    assert observed["model_id"] == "actual-model-id"
    assert observed["origin_plugin"] is None
    assert observed["attribution_status"] == "unknown"


def test_healthy_zero_is_distinct_from_missing_observation(spool: tuple[DurableSpool, Clock]) -> None:
    """Only a successful ready-source observation can claim a complete zero window."""
    instance, clock = spool
    seal(instance, clock)
    clock.ms += 1000
    instance.observe([], 0, observed_at_ms=clock.ms)
    seal(instance, clock, 3)
    healthy, missing = content(instance, 1)["payload"], content(instance, 2)["payload"]
    assert healthy["coverage"] == {"status": "complete", "reasons": []}
    assert healthy["request_records"] == []
    assert healthy["aggregate_rows"] == aggregate_records([])
    assert missing["coverage"] == {"status": "unavailable", "reasons": ["no_observations"]}
    assert missing["request_records"] == []
    assert [row["seq"] for row in instance.list_batches()] == [0, 1, 2]


def test_failures_preserve_cursor_and_partial_coverage(spool: tuple[DurableSpool, Clock]) -> None:
    """A failure after an observation is partial; a failure alone is unavailable."""
    instance, clock = spool
    seal(instance, clock)
    clock.ms += 1000
    instance.mark_unavailable(clock.ms, "source_failed")
    seal(instance, clock, 2)
    failed = content(instance, 1)["payload"]["coverage"]
    assert failed["status"] == "unavailable" and "source_failed" in failed["reasons"]
    clock.ms += 1000
    instance.observe([], 0, observed_at_ms=clock.ms, coverage_reasons=["retention_gap"])
    instance.mark_unavailable(clock.ms, "source_failed")
    seal(instance, clock, 3)
    assert content(instance, 2)["payload"]["coverage"] == {
        "status": "partial", "reasons": ["retention_gap", "source_failed"],
    }
    assert instance.identity()["source_cursor"] == 0


def test_complete_window_snapshot_and_aggregate_are_transactional(spool: tuple[DurableSpool, Clock]) -> None:
    """All records, their complete groups and the latest safe snapshot commit together."""
    instance, clock = spool
    instance.observe([record(instance, 2), record(instance, 1)], 2, observed_at_ms=clock.ms,
                     snapshot_metrics={"logs": {"error": 1}})
    instance.observe([record(instance, 3, model_id="other-model")], 3, observed_at_ms=clock.ms,
                     snapshot_metrics={"logs": {"error": 2}})
    seal(instance, clock)
    payload = content(instance, 0)["payload"]
    assert [item["source_record_id"] for item in payload["request_records"]] == [1, 2, 3]
    assert payload["aggregate_rows"] == aggregate_records(payload["request_records"])
    assert payload["snapshot_metrics"] == {"logs": {"error": 2}}
    assert_ledger(instance)


def test_invalid_record_rolls_back_record_aggregate_and_cursor(spool: tuple[DurableSpool, Clock]) -> None:
    """A bad second record cannot commit the first or move the source high-water."""
    instance, clock = spool
    before = instance.status()["logical_bytes"]
    invalid = record(instance, 2, prompt="must never be stored")
    with pytest.raises(ProtocolError):
        instance.observe([record(instance, 1), invalid], 2, observed_at_ms=clock.ms)
    assert instance.identity()["source_cursor"] == 0
    assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 0
    assert instance.status()["logical_bytes"] == before
    assert_ledger(instance)


def test_invalid_snapshot_rolls_back_all_observation_changes(spool: tuple[DurableSpool, Clock]) -> None:
    """Unknown arbitrary snapshot text cannot hide inside otherwise valid statistics."""
    instance, clock = spool
    with pytest.raises(ProtocolError):
        instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms,
                         snapshot_metrics={"logs": {"response": "sensitive"}})
    assert instance.identity()["source_cursor"] == 0
    assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 0


def test_duplicate_identity_never_moves_windows_or_double_counts(spool: tuple[DurableSpool, Clock]) -> None:
    """Repeated source pages, including ACKed IDs, cannot create another measurement."""
    instance, clock = spool
    item = record(instance, 1)
    instance.observe([item, dict(item)], 1, observed_at_ms=clock.ms)
    seal(instance, clock)
    a = instance.get_due(clock.ms)
    assert a is not None and instance.acknowledge(receipt(a))
    clock.ms += 1000
    instance.observe([record(instance, 1, observed_at_ms=clock.ms)], 1, observed_at_ms=clock.ms)
    seal(instance, clock, 2)
    assert content(instance, 1)["payload"]["request_records"] == []
    assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 1
    assert_ledger(instance)


def test_conflicting_identity_and_cursor_regression_fail_closed(spool: tuple[DurableSpool, Clock]) -> None:
    """Conflicts do not overwrite source statistics or automatically start a new epoch."""
    instance, clock = spool
    instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms)
    identity = instance.identity()
    with pytest.raises(SpoolStateError, match="source_record_conflict"):
        instance.observe([record(instance, 2), record(instance, 1, total_tokens=99)], 2,
                         observed_at_ms=clock.ms)
    assert instance.identity() == identity
    assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 1
    with pytest.raises(SourceResetRequired, match="source_cursor_regressed"):
        instance.observe([], 0, observed_at_ms=clock.ms)
    with pytest.raises(SpoolStateError, match="source_cursor_mismatch"):
        instance.observe([], 100, observed_at_ms=clock.ms)
    with pytest.raises(SpoolStateError, match="source_record_identity_mismatch"):
        instance.observe([record(instance, 2, record_id="foreign:2")], 2, observed_at_ms=clock.ms)
    assert instance.identity() == identity


def test_explicit_source_gap_can_advance_beyond_last_surviving_record(
    spool: tuple[DurableSpool, Clock],
) -> None:
    """A reader-proven retention gap may advance its complete page's upper bound."""
    instance, clock = spool
    instance.observe([record(instance, 1)], 5, observed_at_ms=clock.ms,
                     coverage_reasons=["source_gap"])
    assert instance.identity()["source_cursor"] == 5
    instance.observe([], 10, observed_at_ms=clock.ms, coverage_reasons=["source_gap"])
    assert instance.identity()["source_cursor"] == 10
    seal(instance, clock)
    payload = content(instance, 0)["payload"]
    assert [item["source_record_id"] for item in payload["request_records"]] == [1]
    assert payload["coverage"]["status"] == "partial"
    assert "source_gap" in payload["coverage"]["reasons"]
    with pytest.raises(SpoolStateError, match="source_cursor_mismatch"):
        instance.observe([], 11, observed_at_ms=clock.ms)
    with pytest.raises(SpoolStateError, match="source_cursor_mismatch"):
        instance.observe([record(instance, 12)], 11, observed_at_ms=clock.ms,
                         coverage_reasons=["source_gap"])
    assert instance.identity()["source_cursor"] == 10
    assert_ledger(instance)


def test_seal_rolls_back_all_sequences_when_later_window_fails(
    spool: tuple[DurableSpool, Clock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A multi-window seal cannot commit A while losing the sequence reserved for B."""
    instance, clock = spool
    instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms)
    original = spool_module.make_content

    def fail_second(*args: Any, **kwargs: Any) -> dict[str, Any]:
        """Inject a deterministic error after the first window has been inserted."""
        if args[2] == 1:
            raise RuntimeError("injected_seal_failure")
        return original(*args, **kwargs)

    monkeypatch.setattr(spool_module, "make_content", fail_second)
    with pytest.raises(RuntimeError, match="injected_seal_failure"):
        seal(instance, clock, 2)
    assert instance.identity()["next_seq"] == 0
    assert instance.list_batches() == []
    assert instance._db.execute("SELECT body FROM records").fetchone()[0] is not None
    assert_ledger(instance)
    monkeypatch.setattr(spool_module, "make_content", original)
    assert len(instance.seal_due(clock.ms)) == 2


def test_reopen_recovers_inflight_and_keeps_frozen_payload(tmp_path: Path) -> None:
    """A lost HTTP ACK or interrupted send is retried byte-for-byte after restart."""
    clock = Clock()
    path = tmp_path / "restart.sqlite3"
    with DurableSpool(path, now=clock) as instance:
        instance.bootstrap(0, clock.ms)
        instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms)
        seal(instance, clock)
        first = instance.get_due(clock.ms)
        assert first is not None
        identity = instance.identity()
    clock.ms += 2 * WINDOW_MS
    with DurableSpool(path, now=clock) as instance:
        assert instance.identity() == identity
        recovered = instance.get_batch(first["batch_id"])
        assert recovered["status"] == "pending"
        assert recovered["content_bytes"] == first["content_bytes"]
        instance.seal_due(clock.ms)
        assert content(instance, 1)["payload"]["coverage"]["status"] == "unavailable"
        assert content(instance, 2)["payload"]["coverage"]["status"] == "unavailable"
        assert_ledger(instance)


def test_reopen_marks_observed_open_window_partial(tmp_path: Path) -> None:
    """An unsealed pre-restart observation never claims uninterrupted coverage."""
    clock = Clock()
    path = tmp_path / "open.sqlite3"
    with DurableSpool(path, now=clock) as instance:
        instance.bootstrap(0, clock.ms)
        seal(instance, clock)
        instance.observe([], 0, observed_at_ms=clock.ms)
    with DurableSpool(path, now=clock) as instance:
        seal(instance, clock, 2)
        assert content(instance, 1)["payload"]["coverage"] == {
            "status": "partial", "reasons": ["process_restart"],
        }


def test_single_owner_and_idempotent_close(tmp_path: Path) -> None:
    """The OS lock rejects another owner and is not unlinked after release."""
    path = tmp_path / "owner.sqlite3"
    clock = Clock()
    instance = DurableSpool(path, now=clock)
    with pytest.raises(SpoolOwnershipError):
        DurableSpool(path, now=clock)
    instance.close()
    instance.close()
    assert path.with_name(path.name + ".lock").is_file()
    with DurableSpool(path, now=clock):
        pass
    with pytest.raises(SpoolStateError, match="spool_closed"):
        instance.status()


def test_another_process_cannot_own_the_same_spool(spool: tuple[DurableSpool, Clock]) -> None:
    """Exercise the platform's real process lock rather than just a threading mutex."""
    instance, _ = spool
    code = (
        "import sys\n"
        "from pathlib import Path\n"
        "from telemetry_exporter.v2_spool import DurableSpool, SpoolOwnershipError\n"
        "try:\n    DurableSpool(Path(sys.argv[1]))\n"
        "except SpoolOwnershipError:\n    sys.exit(31)\n"
        "sys.exit(32)\n"
    )
    result = child(code, instance.path)
    assert result.returncode == 31, result.stderr[-1000:]


def child(code: str, path: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    """Run an isolated child against only the test spool and capture bounded diagnostics."""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(spool_module.__file__).resolve().parent.parent)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return subprocess.run(
        [sys.executable, "-X", "utf8", "-c", code, str(path), *arguments],
        cwd=path.parent, env=env, text=True, encoding="utf-8", capture_output=True,
        timeout=20, check=False,
    )


@pytest.mark.parametrize("operation", ["observe", "seal", "ack"])
@pytest.mark.parametrize("committed", [False, True])
def test_process_exit_before_and_after_commit(
    tmp_path: Path, operation: str, committed: bool,
) -> None:
    """Actual process exits test WAL rollback/replay for all three durable boundaries."""
    path = tmp_path / f"crash_{operation}_{committed}.sqlite3"
    clock = Clock()
    with DurableSpool(path, now=clock) as instance:
        instance.bootstrap(0, clock.ms)
        item = record(instance, 1)
        if operation != "observe":
            instance.observe([item], 1, observed_at_ms=clock.ms)
        if operation == "ack":
            seal(instance, clock)
    if operation == "seal":
        clock.ms = BASE_MS + WINDOW_MS
    code = "\n".join([
        "import json, os, sys",
        "from pathlib import Path",
        "from telemetry_exporter.v2_spool import DurableSpool",
        "operation, committed, now_ms = sys.argv[2], sys.argv[3] == 'True', int(sys.argv[4])",
        "s = DurableSpool(Path(sys.argv[1]), now=lambda: now_ms / 1000)",
        "if not committed:",
        "    def crash(**kwargs): os._exit(71)",
        "    s._check_capacity = crash",
        "if operation == 'observe':",
        "    s.observe([json.loads(sys.argv[5])], 1, observed_at_ms=now_ms)",
        "elif operation == 'seal':",
        "    s.seal_due(now_ms)",
        "else:",
        "    batch = s.list_batches()[0]",
        "    r = {key: batch[key] for key in ('protocol','stream_id','seq','batch_id','payload_sha256')}",
        "    r.update(status='stored',ordering_state='pending_apply',applied_through_seq=-1,missing_expected_seq=0)",
        "    assert s.acknowledge(r)",
        "os._exit(72)",
    ])
    result = child(code, path, operation, str(committed), str(clock.ms), json.dumps(item))
    assert result.returncode == (72 if committed else 71), result.stderr[-1000:]
    with DurableSpool(path, now=clock) as instance:
        if operation == "observe":
            assert instance.identity()["source_cursor"] == int(committed)
            assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == int(committed)
        elif operation == "seal":
            assert instance.identity()["next_seq"] == int(committed)
            assert len(instance.list_batches()) == int(committed)
            if committed:
                assert len(content(instance, 0)["payload"]["request_records"]) == 1
            else:
                assert instance._db.execute("SELECT body FROM records").fetchone()[0] is not None
        else:
            batch = instance.list_batches(include_acked=True)[0]
            assert batch["status"] == ("acked" if committed else "pending")
            frozen = instance.get_batch(batch["batch_id"])["content_bytes"]
            assert (frozen is None) is committed
        assert_ledger(instance)


@pytest.mark.parametrize("field,value", [
    ("protocol", "telemetry/1"), ("stream_id", "wrong-stream"), ("seq", 99),
    ("seq", False), ("batch_id", "wrong-batch"), ("payload_sha256", "0" * 64),
    ("status", "incomplete"), ("status", "received"), ("ordering_state", "unknown"),
    ("applied_through_seq", 999), ("applied_through_seq", True),
    ("missing_expected_seq", -1),
])
def test_bad_receipt_never_acks_or_deletes(
    spool: tuple[DurableSpool, Clock], field: str, value: Any,
) -> None:
    """Every identity/status field must match before the only local payload is freed."""
    instance, clock = spool
    seal(instance, clock)
    batch = instance.get_due(clock.ms)
    assert batch is not None
    assert not instance.acknowledge(receipt(batch, **{field: value}))
    assert instance.get_batch(batch["batch_id"])["content_bytes"] == batch["content_bytes"]
    assert instance.status()["outbox_batches"] == 1


def test_acknowledge_is_atomic_idempotent_and_reclaims_only_matching_batch(
    spool: tuple[DurableSpool, Clock],
) -> None:
    """B can be stored before A without acknowledging or deleting A locally."""
    instance, clock = spool
    seal(instance, clock, 2)
    b = instance.get_due(clock.ms)
    assert b is not None and b["seq"] == 1
    assert not instance.acknowledge({"status": "stored"})
    assert not instance.acknowledge({**receipt(b), "extra": "not-contract"})
    assert instance.acknowledge(receipt(b, ordering_state="waiting_predecessor"))
    assert instance.acknowledge(receipt(b, status="already_stored"))
    assert instance.get_batch(b["batch_id"])["content_bytes"] is None
    assert instance.status()["outbox_batches"] == 1
    assert len(content(instance, 0)["payload"]["request_records"]) == 0
    assert_ledger(instance)


def test_retry_bytes_and_hash_are_immutable_and_held_is_skipped(spool: tuple[DurableSpool, Clock]) -> None:
    """Attempt metadata can change; sealed records, snapshot and hash cannot."""
    instance, clock = spool
    instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms)
    seal(instance, clock, 2)
    first = instance.get_due(clock.ms)
    assert first is not None
    assert instance.get_due(clock.ms) is None
    instance.record_attempt(first["batch_id"], now_ms=clock.ms,
                            next_retry_at_ms=clock.ms + 1000, error_code="network_timeout")
    retry = instance.get_batch(first["batch_id"])
    assert retry["content_bytes"] == first["content_bytes"]
    assert retry["payload_sha256"] == first["payload_sha256"]
    older = instance.get_due(clock.ms)
    assert older is not None and older["seq"] == 0
    instance.record_attempt(older["batch_id"], now_ms=clock.ms,
                            next_retry_at_ms=clock.ms, error_code="invalid_batch", held=True)
    assert instance.get_due(clock.ms) is None
    clock.ms += 1000
    retried = instance.get_due(clock.ms)
    assert retried is not None and retried["batch_id"] == first["batch_id"]
    assert retried["attempts"] == 2
    with pytest.raises(SpoolStateError, match="held_requires_manual_review"):
        instance.record_attempt(older["batch_id"], now_ms=clock.ms,
                                next_retry_at_ms=clock.ms, error_code=None)


def test_fresh_priority_does_not_starve_old_eligible_batches(spool: tuple[DurableSpool, Clock]) -> None:
    """Each boundary grants a new first attempt, then immediately gives old A a turn."""
    instance, clock = spool
    seal(instance, clock)
    a = instance.get_due(clock.ms)
    assert a is not None and a["seq"] == 0
    instance.record_attempt(a["batch_id"], now_ms=clock.ms,
                            next_retry_at_ms=clock.ms, error_code="network_timeout")
    seal(instance, clock, 3)
    newest = instance.get_due(clock.ms)
    assert newest is not None and newest["seq"] == 2
    instance.record_attempt(newest["batch_id"], now_ms=clock.ms,
                            next_retry_at_ms=clock.ms + WINDOW_MS, error_code="network_timeout")
    oldest = instance.get_due(clock.ms)
    assert oldest is not None and oldest["seq"] == 0
    instance.record_attempt(oldest["batch_id"], now_ms=clock.ms,
                            next_retry_at_ms=clock.ms + WINDOW_MS, error_code="network_timeout")
    middle = instance.get_due(clock.ms)
    assert middle is not None and middle["seq"] == 1


def test_logical_capacity_rollback_keeps_unacked_bytes_and_cursor(
    spool: tuple[DurableSpool, Clock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise the transactional ledger independently of physical preflight."""
    instance, clock = spool
    seal(instance, clock)
    pending = instance.get_batch(instance.list_batches()[0]["batch_id"])
    before = instance.status()["logical_bytes"]
    instance.max_bytes = before + instance.reserve_bytes + 10
    monkeypatch.setattr(instance, "_preflight", lambda *args, **kwargs: None)
    with pytest.raises(SpoolCapacityError, match="spool_logical_capacity"):
        instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms)
    assert instance.identity()["source_cursor"] == 0
    assert instance.status()["logical_bytes"] == before
    assert instance.status()["overcapacity"] is True
    assert instance.get_batch(pending["batch_id"])["content_bytes"] == pending["content_bytes"]
    assert instance.acknowledge(receipt(pending))
    assert_ledger(instance)


def test_disk_free_reserve_stops_ingest_without_cursor_advance(
    spool: tuple[DurableSpool, Clock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Known physical exhaustion is explicit backpressure, not a dropped observation."""
    instance, clock = spool
    monkeypatch.setattr(spool_module.shutil, "disk_usage", lambda path: SimpleNamespace(free=0))
    with pytest.raises(SpoolCapacityError, match="spool_disk_capacity"):
        instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms)
    assert instance.identity()["source_cursor"] == 0
    assert instance.status()["overcapacity"] is True


def test_database_and_wal_budget_is_bounded(tmp_path: Path) -> None:
    """The physical file/WAL budget is checked even when logical bytes would fit."""
    clock = Clock()
    with DurableSpool(tmp_path / "capacity.sqlite3", max_bytes=512 * 1024,
                      reserve_bytes=128 * 1024, now=clock) as instance:
        instance.bootstrap(0, clock.ms)
        records = [record(instance, index, model_id="m" * 1000) for index in range(1, 100)]
        with pytest.raises(SpoolCapacityError):
            instance.observe(records, 99, observed_at_ms=clock.ms)
        assert instance.identity()["source_cursor"] == 0
        assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 0


def test_clock_regression_is_visible_and_never_rewrites_old_windows(spool: tuple[DurableSpool, Clock]) -> None:
    """A large rollback pauses ambiguous observations and can resume after correction."""
    instance, clock = spool
    seal(instance, clock)
    clock.ms -= 2 * WINDOW_MS
    with pytest.raises(ClockRegressionError):
        instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms)
    assert instance.status()["clock_regressed"] is True
    assert instance.identity()["next_seq"] == 1
    assert instance.identity()["source_cursor"] == 0
    clock.ms = BASE_MS + WINDOW_MS
    instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms)
    assert instance.status()["clock_regressed"] is False


def test_sealer_waits_for_observation_transaction(
    spool: tuple[DurableSpool, Clock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A transaction already assigning A settles before a concurrent sealer can freeze A."""
    instance, clock = spool
    entered, release = threading.Event(), threading.Event()
    original = instance._check_capacity

    def wait_once(*, reserve: bool = False) -> None:
        """Hold the observation just before commit to make serialization observable."""
        if not entered.is_set():
            entered.set()
            assert release.wait(5)
        original(reserve=reserve)

    monkeypatch.setattr(instance, "_check_capacity", wait_once)
    with ThreadPoolExecutor(max_workers=2) as workers:
        observing = workers.submit(instance.observe, [record(instance, 1)], 1, observed_at_ms=clock.ms)
        assert entered.wait(5)
        clock.ms = BASE_MS + WINDOW_MS
        sealing = workers.submit(instance.seal_due, clock.ms)
        assert not sealing.done()
        release.set()
        observing.result(timeout=5)
        sealing.result(timeout=5)
    assert content(instance, 0)["payload"]["request_records"][0]["source_record_id"] == 1
    assert instance.identity()["source_cursor"] == 1


def test_list_batches_paginates_metadata_without_payload_or_secrets(spool: tuple[DurableSpool, Clock]) -> None:
    """Bounded operational pages never return model/source rows or owner credentials."""
    instance, clock = spool
    instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms)
    seal(instance, clock, 201)
    first = instance.list_batches(limit=200)
    second = instance.list_batches(after_seq=first[-1]["seq"], limit=200)
    assert len(first) == 200 and len(second) == 1
    assert second[0]["seq"] == 200
    safe = json.dumps({"batches": first, "status": instance.status()})
    assert instance.identity()["owner_token"] not in safe
    assert "actual-model-id" not in safe
    assert "content_bytes" not in safe
    assert "source_cursor" not in safe
    for limit in (0, 201, True):
        with pytest.raises(ValueError):
            instance.list_batches(limit=limit)


def test_corrupt_or_empty_existing_database_never_silently_reinitializes(tmp_path: Path) -> None:
    """An existing broken spool is not treated as permission to reset sequence zero."""
    empty = tmp_path / "empty.sqlite3"
    empty.write_bytes(b"")
    with pytest.raises(SpoolStateError, match="existing_spool_empty"):
        DurableSpool(empty)
    unknown = tmp_path / "unknown.sqlite3"
    with sqlite3.connect(unknown) as connection:
        connection.execute("CREATE TABLE unrelated(id INTEGER)")
    with pytest.raises(SpoolStateError, match="unsupported_spool_schema"):
        DurableSpool(unknown)
    with sqlite3.connect(unknown) as connection:
        assert connection.execute("SELECT COUNT(*) FROM unrelated").fetchone()[0] == 0


def test_observe_size_uses_accumulated_coverage_not_just_incoming_reasons(
    spool: tuple[DurableSpool, Clock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """partial_start and earlier failure reasons count toward admission size."""
    instance, clock = spool
    identity = instance.identity()
    item = record(instance, 1, observed_at_ms=clock.ms)
    without_reasons = codec_module.make_content(
        identity["stream_id"], identity["source_epoch"], 0, identity["anchor"],
        [item], {"status": "complete", "reasons": []}, {},
    )
    limit = len(codec_module.canonical_bytes(without_reasons))
    monkeypatch.setattr(codec_module, "MAX_BATCH_BYTES", limit)
    monkeypatch.setattr(spool_module, "MAX_BATCH_BYTES", limit)
    before = instance.status()["logical_bytes"]
    with pytest.raises(ProtocolError, match="batch exceeds"):
        instance.observe([item], 1, observed_at_ms=clock.ms)
    assert instance.identity()["source_cursor"] == 0
    assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 0
    assert instance.status()["logical_bytes"] == before
    window = instance._db.execute("SELECT * FROM windows WHERE seq=0").fetchone()
    assert instance._coverage(window) == {"status": "partial", "reasons": ["partial_start"]}
    assert_ledger(instance)


@pytest.mark.parametrize("growth", ["source_failure", "restart"])
def test_accepted_window_coverage_growth_is_held_without_poisoning_later_sequences(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, growth: str,
) -> None:
    """Post-admission metadata growth preserves full bytes and leaves later windows sealable."""
    clock = Clock()
    path = tmp_path / "coverage-growth.sqlite3"
    instance = DurableSpool(path, now=clock)
    try:
        instance.bootstrap(0, clock.ms)
        identity = instance.identity()
        item = record(instance, 1, observed_at_ms=clock.ms)
        initial = codec_module.make_content(
            identity["stream_id"], identity["source_epoch"], 0, identity["anchor"],
            [item], {"status": "partial", "reasons": ["partial_start"]}, {},
        )
        limit = len(codec_module.canonical_bytes(initial))
        monkeypatch.setattr(codec_module, "MAX_BATCH_BYTES", limit)
        monkeypatch.setattr(spool_module, "MAX_BATCH_BYTES", limit)
        instance.observe([item], 1, observed_at_ms=clock.ms)
        if growth == "source_failure":
            instance.mark_unavailable(clock.ms + 1)
        else:
            instance.close()
            instance = DurableSpool(path, now=clock)
        batches = seal(instance, clock, 2)
        assert [batch["seq"] for batch in batches] == [0, 1]
        assert batches[0]["status"] == "held"
        assert batches[0]["error_code"] == "batch_too_large"
        assert batches[1]["status"] == "pending"
        frozen = instance.get_batch(batches[0]["batch_id"])
        assert frozen["content_size"] > limit
        parsed = content(instance, 0)
        assert parsed["payload"]["request_records"] == [item]
        with pytest.raises(ProtocolError, match="batch exceeds"):
            codec_module.validate_content(parsed)
        codec_module.validate_content(parsed, enforce_size=False)
        assert instance.identity()["source_cursor"] == 1
        assert instance.identity()["next_seq"] == 2
        assert instance.get_due(clock.ms)["seq"] == 1
        assert_ledger(instance)
        instance.close()
        instance = DurableSpool(path, now=clock)
        persisted = instance.get_batch(frozen["batch_id"])
        assert persisted["status"] == "held"
        assert persisted["content_bytes"] == frozen["content_bytes"]
        assert persisted["payload_sha256"] == frozen["payload_sha256"]
    finally:
        instance.close()


def test_source_reset_latch_survives_reopen_and_id_catchup_without_losing_batches(tmp_path: Path) -> None:
    """Reset evidence blocks collection, not sealing or delivery of already accepted records."""
    clock = Clock()
    path = tmp_path / "source-reset.sqlite3"
    with DurableSpool(path, now=clock) as instance:
        instance.bootstrap(5, clock.ms)
        instance.observe([record(instance, 6)], 6, observed_at_ms=clock.ms)
        seal(instance, clock)
        instance.observe([record(instance, 7)], 7, observed_at_ms=clock.ms)
        previous = instance.identity()
        batch_zero = instance.get_batch(instance.list_batches()[0]["batch_id"])
        instance.mark_source_reset(clock.ms)
        latched = instance.identity()
        assert latched == {**previous, "ready": False, "source_reset_required": True}
        assert instance.status()["source_reset_required"] is True
        assert instance.status()["ready"] is False
        with pytest.raises(SourceResetRequired, match="source_reset_required"):
            instance.observe([record(instance, 8)], 8, observed_at_ms=clock.ms,
                             coverage_reasons=["source_gap"])
        for cursor in (None, 5, 7, 8):
            with pytest.raises(SourceResetRequired, match="source_reset_required"):
                instance.bootstrap(cursor, clock.ms)
        assert instance.get_batch(batch_zero["batch_id"])["content_bytes"] == batch_zero["content_bytes"]
    with DurableSpool(path, now=clock) as instance:
        assert instance.identity() == latched
        instance.mark_source_reset(clock.ms)  # Repeated marking does not reset anything.
        with pytest.raises(SourceResetRequired, match="source_reset_required"):
            instance.observe([record(instance, 8)], 8, observed_at_ms=clock.ms)
        seal(instance, clock, 3)
        accepted = content(instance, 1)["payload"]
        assert [row["source_record_id"] for row in accepted["request_records"]] == [7]
        assert accepted["coverage"]["status"] == "partial"
        assert "source_reset" in accepted["coverage"]["reasons"]
        unavailable = content(instance, 2)["payload"]
        assert unavailable["coverage"]["status"] == "unavailable"
        assert "source_reset" in unavailable["coverage"]["reasons"]
        queued = instance.get_due(clock.ms)
        assert queued is not None and instance.acknowledge(receipt(queued))
        assert instance.identity()["source_cursor"] == 7
        assert instance.identity()["source_epoch"] == previous["source_epoch"]
        assert_ledger(instance)


def test_source_reset_without_baseline_cannot_be_cleared_by_enabling_source(tmp_path: Path) -> None:
    """A missing baseline never doubles as permission to discard a reset latch."""
    clock = Clock()
    with DurableSpool(tmp_path / "reset-no-baseline.sqlite3", now=clock) as instance:
        instance.bootstrap(None, clock.ms)
        instance.mark_source_reset(clock.ms)
        with pytest.raises(SourceResetRequired):
            instance.bootstrap(100, clock.ms)
        assert instance.identity()["source_cursor"] is None
        assert instance.identity()["ready"] is False
        assert instance.identity()["source_reset_required"] is True
        seal(instance, clock)
        assert content(instance, 0)["payload"]["coverage"]["status"] == "unavailable"


@pytest.mark.parametrize("legacy_reset_seen", [False, True])
def test_schema_two_migration_retains_identity_records_batches_and_reset_evidence(
    tmp_path: Path, legacy_reset_seen: bool,
) -> None:
    """Upgrade the original schema in place, including already-recorded reset coverage."""
    clock = Clock()
    path = tmp_path / "legacy.sqlite3"
    with DurableSpool(path, now=clock) as instance:
        instance.bootstrap(10, clock.ms)
        instance.observe([record(instance, 11)], 11, observed_at_ms=clock.ms)
        if legacy_reset_seen:
            instance.mark_unavailable(clock.ms, "source_reset")
        seal(instance, clock)
        frozen = instance.get_batch(instance.list_batches()[0]["batch_id"])
        identity = instance.identity()
        logical_bytes = instance.status()["logical_bytes"]
        # Recreate the exact previous schema without touching payload or identity.
        from test_v2_held_recovery import remove_recovery_schema

        remove_recovery_schema(instance._db)
        instance._db.execute("ALTER TABLE state DROP COLUMN source_reset_required")
        instance._db.execute("ALTER TABLE state DROP COLUMN source_proof")
        instance._db.execute("PRAGMA user_version=2")
    with DurableSpool(path, now=clock) as instance:
        assert instance._db.execute("PRAGMA user_version").fetchone()[0] == 5
        assert instance.identity() == {
            **identity, "source_reset_required": legacy_reset_seen, "ready": not legacy_reset_seen,
        }
        assert instance.status()["source_reset_required"] is legacy_reset_seen
        assert instance.status()["logical_bytes"] == logical_bytes
        assert instance.get_batch(frozen["batch_id"])["content_bytes"] == frozen["content_bytes"]
        assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 1
        assert_ledger(instance)
    with DurableSpool(path, now=clock) as instance:
        assert instance.status()["source_reset_required"] is legacy_reset_seen
        assert instance.identity()["source_cursor"] == 11


def test_source_reset_transaction_rolls_back_latch_and_coverage_together(
    spool: tuple[DurableSpool, Clock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed latch write is explicit and retryable rather than half-persisted."""
    instance, clock = spool
    original = instance._check_capacity

    def fail_commit(*, reserve: bool = False) -> None:
        """Fail at the final transactional check after both rows were updated."""
        raise sqlite3.OperationalError("injected_reset_failure")

    monkeypatch.setattr(instance, "_check_capacity", fail_commit)
    with pytest.raises(sqlite3.OperationalError, match="injected_reset_failure"):
        instance.mark_source_reset(clock.ms)
    assert instance.identity()["source_reset_required"] is False
    reasons = instance._db.execute("SELECT reasons FROM windows WHERE seq=0").fetchone()[0]
    assert "source_reset" not in json.loads(reasons)
    monkeypatch.setattr(instance, "_check_capacity", original)
    instance.mark_source_reset(clock.ms)
    assert instance.identity()["source_reset_required"] is True
    assert_ledger(instance)


def test_payload_integrity_failure_does_not_claim_or_send_corrupted_data(spool: tuple[DurableSpool, Clock]) -> None:
    """A damaged BLOB fails closed rather than quietly acquiring a new digest."""
    instance, clock = spool
    seal(instance, clock)
    batch = instance.list_batches()[0]
    instance._db.execute("UPDATE batches SET content=? WHERE seq=0", (b"{}",))
    with pytest.raises(SpoolStateError, match="batch_integrity_failed"):
        instance.get_batch(batch["batch_id"])
    with pytest.raises(SpoolStateError, match="batch_integrity_failed"):
        instance.get_due(clock.ms)
    assert instance.list_batches()[0]["status"] == "pending"


@pytest.mark.parametrize("bad_proof", [
    {"cursor": 2, "fingerprint": "a" * 64},
    {"cursor": True, "fingerprint": "a" * 64},
    {"cursor": 1, "fingerprint": "a" * 65},
    {"cursor": 1, "fingerprint": None, "extra": "not permitted"},
])
def test_source_proof_validation_is_atomic(
    spool: tuple[DurableSpool, Clock], bad_proof: dict[str, Any],
) -> None:
    """Malformed or mismatched checkpoint cannot commit records or cursor."""
    instance, clock = spool
    before = instance.identity()
    with pytest.raises(ValueError, match="source_proof"):
        instance.observe([record(instance, 1)], 1, observed_at_ms=clock.ms, source_proof=bad_proof)
    assert instance.identity() == before
    assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 0


def test_source_proof_commits_and_rolls_back_with_cursor(
    spool: tuple[DurableSpool, Clock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Proof uses reserved bounded metadata and shares observation commit/rollback."""
    from telemetry_exporter.v2_source import proof_for_record

    instance, clock = spool
    row = record(instance, 1)
    proof = proof_for_record(row)
    assert instance.identity()["source_proof"] is None
    assert instance.status()["source_continuity"] == "unknown"
    check = instance._check_capacity

    def fail_commit(*, reserve: bool = False) -> None:
        """Reject only the transactional commit, not validation/preflight."""
        raise sqlite3.OperationalError("proof commit interrupted")

    monkeypatch.setattr(instance, "_check_capacity", fail_commit)
    with pytest.raises(sqlite3.OperationalError):
        instance.observe([row], 1, observed_at_ms=clock.ms, source_proof=proof)
    assert instance.identity()["source_cursor"] == 0
    assert instance.identity()["source_proof"] is None
    monkeypatch.setattr(instance, "_check_capacity", check)
    instance.observe([row], 1, observed_at_ms=clock.ms, source_proof=proof)
    assert instance.identity()["source_proof"] == proof
    assert instance.status()["source_continuity"] == "checkpoint_available"
    assert instance.status()["source_generation_guaranteed"] is False
    path = instance.path
    instance.close()
    with DurableSpool(path, now=clock) as reopened:
        assert reopened.identity()["source_proof"] == proof
        assert reopened.identity()["source_cursor"] == 1
        assert_ledger(reopened)


def test_observe_prefix_accepts_capacity_bound_without_skipping_suffix(tmp_path: Path) -> None:
    """A real low-budget spool retains a maximal ordered prefix and matching proof."""
    from telemetry_exporter.v2_source import proof_for_record

    clock = Clock()
    with DurableSpool(tmp_path / "prefix.sqlite3", max_bytes=500000,
                      reserve_bytes=65536, now=clock) as instance:
        instance.bootstrap(0, clock.ms)
        rows = [record(instance, i, model_id=str(i) + "m" * 7000,
                       model_name="n" * 7000) for i in range(1, 21)]
        count = instance.observe_prefix(rows, 20, observed_at_ms=clock.ms,
                                        source_proof=proof_for_record(rows[-1]))
        assert 0 < count < len(rows)
        assert instance.identity()["source_cursor"] == count
        assert instance.identity()["source_proof"] == proof_for_record(rows[count - 1])
        assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == count
        assert instance.status()["logical_bytes"] + 32768 <= instance.max_bytes - instance.reserve_bytes
        instance.max_bytes = 10 * 1024**2
        accepted = instance.observe_prefix(rows[count:], 20, observed_at_ms=clock.ms,
                                           source_proof=proof_for_record(rows[-1]))
        assert accepted == 20 - count
        assert instance.identity()["source_cursor"] == 20
        assert instance.identity()["source_proof"] == proof_for_record(rows[-1])
        assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 20
        assert_ledger(instance)
        seal(instance, clock)
        assert len(content(instance, 0)["payload"]["request_records"]) == 20


def test_observe_prefix_zero_and_oversize_do_not_advance_cursor(
    spool: tuple[DurableSpool, Clock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Zero records still observe snapshots; a single unfit row is an explicit error."""
    instance, clock = spool
    assert instance.observe_prefix([], 0, observed_at_ms=clock.ms,
                                   snapshot_metrics={"logs": {"error": 7}}) == 0
    assert json.loads(instance._db.execute("SELECT snapshot FROM windows").fetchone()[0]) == {
        "logs": {"error": 7},
    }
    before = instance.identity()
    preflight = instance._preflight

    def no_capacity(estimate: int = 32768, *, reserve: bool = False) -> None:
        """No source write fits; delivery reserve is not consumed."""
        raise SpoolCapacityError("synthetic capacity")

    monkeypatch.setattr(instance, "_preflight", no_capacity)
    with pytest.raises(SpoolCapacityError):
        instance.observe_prefix([record(instance, 1)], 1, observed_at_ms=clock.ms)
    assert instance.identity() == before
    monkeypatch.setattr(instance, "_preflight", preflight)
    assert instance._db.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 0
