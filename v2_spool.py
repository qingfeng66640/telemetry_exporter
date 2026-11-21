"""SQLite-backed, single-owner outbox for immutable five-minute v2 batches.

Every public method is synchronous. Callers must offload it to a worker thread
and await that worker's actual completion before closing the spool. Only
``identity`` and the explicit batch-read methods expose private delivery data.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import shutil
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, BinaryIO

from .v2_codec import (
    MAX_BATCH_BYTES,
    PROTOCOL,
    ProtocolError,
    WINDOW_SECONDS,
    aggregate_records,
    canonical_bytes,
    make_content,
    sha256_bytes,
    validate_content,
)
from .v2_recovery import (
    COMPATIBILITY_CODES, ERROR_CATEGORIES, RECOVERY_LIMIT, RECOVERY_MIN_MS,
    recovery_delay_ms, validate_recovery_batch,
)

_WINDOW_MS = WINDOW_SECONDS * 1000
_MAX_INTEGER = 2**53 - 1
_BUSY_TIMEOUT_MS = 2000
_METADATA_BYTES = 4096  # Includes the <=1 KiB checkpoint and bounded registration metadata.
_RECORD_BYTES = 192
_OPEN_WINDOW_BYTES = 4096  # Reserve the envelope before accepting its records.
_SEALED_WINDOW_BYTES = 192
_BATCH_BYTES = 1024  # Includes bounded recovery metadata and its partial indexes.
_WRITE_MARGIN = 32 * 1024
_CODE = re.compile(r"[a-z][a-z0-9_]{0,63}\Z")
_BATCH_COLUMNS = (
    "seq,batch_id,window_start,window_end,payload_sha256,content_size,status,"
    "attempts,created_at_ms,first_attempt_at_ms,last_attempt_at_ms,next_retry_at_ms,"
    "error_code,acked_at_ms,error_category,http_status,recovery_kind,recovery_state,"
    "recovery_attempts,next_recovery_at_ms,recovery_reason"
)
_LEGACY_RECOVERY_AT = """CASE WHEN status='held' AND error_code='http_422'
    AND error_category IS NULL AND (http_status IS NULL OR http_status=422) THEN
      CASE WHEN recovery_kind IS NULL AND recovery_state IS NULL THEN 0
           WHEN recovery_kind='legacy' AND recovery_state='waiting' THEN next_recovery_at_ms END
    END"""
_RECEIPT_KEYS = frozenset({
    "protocol", "stream_id", "seq", "batch_id", "payload_sha256", "status",
    "ordering_state", "applied_through_seq", "missing_expected_seq",
})


class SpoolError(RuntimeError):
    """Base error with a bounded, non-sensitive diagnostic code."""


class SpoolOwnershipError(SpoolError):
    """Another process already owns this local spool."""


class SpoolCapacityError(SpoolError):
    """Accepting more data would consume the protected delivery reserve."""


class SpoolStateError(SpoolError):
    """The local state or requested operation violates an invariant."""


class SourceResetRequired(SpoolStateError):
    """Source IDs regressed; explicit source/stream migration is required."""


class ClockRegressionError(SpoolStateError):
    """A whole-window wall-clock regression requires operator attention."""


class _PrefixFits(Exception):
    """Roll back a successful capacity probe before committing the chosen prefix."""


def _integer(value: Any, name: str, minimum: int = 0) -> int:
    """Require wire-compatible integers, explicitly excluding booleans."""
    if type(value) is not int or not minimum <= value <= _MAX_INTEGER:
        raise ValueError(name)
    return value


def _reasons(values: list[str] | None) -> list[str]:
    """Validate short reason codes, never retaining exception text."""
    if values is None:
        return []
    if not isinstance(values, list) or len(values) > 32:
        raise ValueError("coverage_reasons")
    if any(not isinstance(value, str) or not _CODE.fullmatch(value) for value in values):
        raise ValueError("coverage_reasons")
    return sorted(set(values))


def _merge_reasons(existing: bytes, incoming: list[str]) -> bytes:
    """Keep an explicitly bounded coverage history without accepting raw text."""
    merged = sorted(set(json.loads(existing)) | set(incoming))
    if len(merged) > 32:
        merged = sorted(set(merged[:31]) | {"additional_coverage_gaps"})
    return canonical_bytes(merged)


class _ProcessLock:
    """Hold a non-blocking OS lock; never unlink its permanent lock file."""

    def __init__(self, path: Path) -> None:
        """Lock byte zero on Windows, or the whole file with POSIX flock."""
        self._file: BinaryIO | None = path.open("a+b")
        try:
            if os.fstat(self._file.fileno()).st_size == 0:
                self._file.write(b"\0")
                self._file.flush()
                os.fsync(self._file.fileno())
            self._file.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self._file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            self._file.close()
            self._file = None
            raise SpoolOwnershipError("spool_already_owned") from exc

    def close(self) -> None:
        """Release the lock and descriptor, including repeated cleanup calls."""
        if self._file is None:
            return
        handle = self._file
        try:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            handle.close()
            self._file = None


class DurableSpool:
    """Own one SQLite file and serialize observations, sealing and receipts.

    ``path`` is a database filename, not a directory. The companion ``.lock``
    remains on disk after close. Source identity and the bootstrap baseline
    survive ordinary restarts; writer IDs deliberately do not live here.
    """

    def __init__(
        self,
        path: Path,
        *,
        max_bytes: int = 512 * 1024**2,
        reserve_bytes: int = 16 * 1024**2,
        now: Callable[[], float] = time.time,
    ) -> None:
        """Open or create a WAL/FULL spool while holding exclusive ownership."""
        _integer(max_bytes, "max_bytes", 1)
        _integer(reserve_bytes, "reserve_bytes", 1)
        if reserve_bytes >= max_bytes:
            raise ValueError("reserve_bytes")
        self.path = Path(path).resolve()
        self.max_bytes = max_bytes
        self.reserve_bytes = reserve_bytes
        self._now = now
        self._mutex = threading.RLock()
        self._closed = False
        self._capacity_blocked = False
        self._clock_regressed = False
        self._recovery_seq: int | None = None
        self._connection: sqlite3.Connection | None = None
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._owner = _ProcessLock(self.path.with_name(self.path.name + ".lock"))
        try:
            fresh = not self.path.exists()
            if fresh:
                descriptor = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
                os.close(descriptor)
            elif self.path.stat().st_size == 0:
                raise SpoolStateError("existing_spool_empty")
            self._connection = sqlite3.connect(
                str(self.path), timeout=_BUSY_TIMEOUT_MS / 1000,
                isolation_level=None, check_same_thread=False,
            )
            self._connection.row_factory = sqlite3.Row
            self._configure()
            if fresh:
                self._create_schema()
            self._validate_database()
            self._recover()
        except BaseException:
            self.close()
            raise

    @property
    def _db(self) -> sqlite3.Connection:
        """Reject use-after-close before touching a released SQLite handle."""
        if self._closed or self._connection is None:
            raise SpoolStateError("spool_closed")
        return self._connection

    def _configure(self) -> None:
        """Set and verify durability settings on the actual writing connection."""
        db = self._db
        db.execute(f"PRAGMA busy_timeout={_BUSY_TIMEOUT_MS}")
        db.execute("PRAGMA foreign_keys=ON")
        journal = db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA wal_autocheckpoint=256")
        db.execute(f"PRAGMA journal_size_limit={min(self.reserve_bytes, 4 * 1024**2)}")
        if (
            journal != "wal"
            or db.execute("PRAGMA synchronous").fetchone()[0] != 2
            or db.execute("PRAGMA foreign_keys").fetchone()[0] != 1
        ):
            raise SpoolStateError("durability_settings_unavailable")

    def _create_schema(self) -> None:
        """Create state and accounting triggers in one recoverable transaction."""
        statements = (
            """CREATE TABLE state (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                stream_id TEXT NOT NULL, source_epoch TEXT NOT NULL,
                owner_token TEXT NOT NULL, anchor INTEGER,
                next_seq INTEGER NOT NULL DEFAULT 0,
                source_cursor INTEGER, baseline_cursor INTEGER, source_proof BLOB,
                source_reset_required INTEGER NOT NULL DEFAULT 0
                    CHECK(source_reset_required IN (0,1)),
                last_observed_at_ms INTEGER, last_clock_ms INTEGER,
                last_new_dispatch_window INTEGER,
                applied_through_seq INTEGER NOT NULL DEFAULT -1,
                logical_bytes INTEGER NOT NULL
            )""",
            """CREATE TABLE windows (
                seq INTEGER PRIMARY KEY, observations INTEGER NOT NULL DEFAULT 0,
                first_observed_at_ms INTEGER, last_observed_at_ms INTEGER,
                reasons BLOB NOT NULL, snapshot BLOB, aggregate_json BLOB,
                sealed INTEGER NOT NULL DEFAULT 0, logical_bytes INTEGER NOT NULL
            )""",
            """CREATE TABLE records (
                source_epoch TEXT NOT NULL, source_record_id INTEGER NOT NULL,
                seq INTEGER NOT NULL REFERENCES windows(seq),
                fingerprint TEXT NOT NULL, body BLOB, logical_bytes INTEGER NOT NULL,
                PRIMARY KEY(source_epoch, source_record_id)
            )""",
            "CREATE INDEX records_window ON records(seq, source_record_id)",
            """CREATE TABLE batches (
                seq INTEGER PRIMARY KEY REFERENCES windows(seq),
                batch_id TEXT NOT NULL UNIQUE, window_start INTEGER NOT NULL,
                window_end INTEGER NOT NULL, payload_sha256 TEXT NOT NULL,
                content BLOB, content_size INTEGER NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('pending','inflight','held','acked')),
                attempts INTEGER NOT NULL DEFAULT 0, created_at_ms INTEGER NOT NULL,
                first_attempt_at_ms INTEGER, last_attempt_at_ms INTEGER,
                next_retry_at_ms INTEGER NOT NULL, error_code TEXT,
                acked_at_ms INTEGER, receipt BLOB, logical_bytes INTEGER NOT NULL
            )""",
            "CREATE INDEX batches_retry ON batches(status, next_retry_at_ms, seq)",
        )
        with self._transaction():
            for statement in statements:
                self._db.execute(statement)
            self._db.execute(
                """INSERT INTO state(singleton,stream_id,source_epoch,owner_token,logical_bytes)
                   VALUES(1,?,?,?,?)""",
                (str(uuid.uuid4()), str(uuid.uuid4()), secrets.token_hex(32), _METADATA_BYTES),
            )
            for table in ("windows", "records", "batches"):
                for operation, delta in (
                    ("INSERT", "NEW.logical_bytes"),
                    ("DELETE", "-OLD.logical_bytes"),
                    ("UPDATE OF logical_bytes", "NEW.logical_bytes-OLD.logical_bytes"),
                ):
                    suffix = operation.split()[0].lower()
                    self._db.execute(
                        f"CREATE TRIGGER {table}_{suffix}_account AFTER {operation} ON {table} "
                        f"BEGIN UPDATE state SET logical_bytes=logical_bytes+({delta}) "
                        "WHERE singleton=1; END"
                    )
            self._db.execute("PRAGMA user_version=4")

    def _validate_database(self) -> None:
        """Migrate v2/v3 metadata only; never rewrite frozen batches or identities."""
        version = self._db.execute("PRAGMA user_version").fetchone()[0]
        if version not in (2, 3, 4, 5):
            raise SpoolStateError("unsupported_spool_schema")
        if self._db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise SpoolStateError("spool_integrity_failed")
        state = self._state()
        if state["anchor"] is None and (
            state["source_cursor"] is not None or state["next_seq"] != 0
        ):
            raise SpoolStateError("invalid_bootstrap_state")
        if (state["source_cursor"] is None) != (state["baseline_cursor"] is None):
            raise SpoolStateError("invalid_source_baseline")
        if state["anchor"] is not None and state["anchor"] % WINDOW_SECONDS:
            raise SpoolStateError("invalid_anchor")
        for key in ("stream_id", "source_epoch"):
            if str(uuid.UUID(state[key])) != state[key]:
                raise SpoolStateError("invalid_spool_identity")
        if not re.fullmatch(r"[0-9a-f]{64}", state["owner_token"]):
            raise SpoolStateError("invalid_owner_token")
        if version == 2:
            self._preflight(reserve=True)
            with self._transaction():
                self._db.execute(
                    "ALTER TABLE state ADD COLUMN source_reset_required INTEGER "
                    "NOT NULL DEFAULT 0 CHECK(source_reset_required IN (0,1))"
                )
                # Earlier runtimes persisted this reason but lacked a latch.
                # Preserve that evidence instead of allowing an upgrade to clear it.
                reset_seen = any(
                    "source_reset" in json.loads(window["reasons"])
                    for window in self._db.execute("SELECT reasons FROM windows")
                )
                self._db.execute(
                    "UPDATE state SET source_reset_required=? WHERE singleton=1",
                    (int(reset_seen),),
                )
                self._db.execute("PRAGMA user_version=3")
            state = self._state()
        if state["source_reset_required"] not in (0, 1):
            raise SpoolStateError("invalid_source_reset_state")
        if version < 4:
            self._preflight(reserve=True)
            with self._transaction():
                self._db.execute("ALTER TABLE state ADD COLUMN source_proof BLOB")
                self._db.execute("PRAGMA user_version=4")
            state = self._state()
        if version < 5:
            self._migrate_recovery()
        self._ensure_registration_schema()
        if state["source_proof"] is not None:
            if len(state["source_proof"]) > 1024:
                raise SpoolStateError("source_proof_too_large")
            self._encode_source_proof(json.loads(state["source_proof"]), state["source_cursor"])

    def _migrate_recovery(self) -> None:
        """Schema 5 adds bounded metadata only; original identities/hashes/bytes stay intact."""
        self._preflight(reserve=True)
        with self._transaction():
            for definition in (
                "error_category TEXT", "http_status INTEGER", "recovery_kind TEXT",
                "recovery_state TEXT", "recovery_attempts INTEGER NOT NULL DEFAULT 0",
                "next_recovery_at_ms INTEGER", "recovery_reason TEXT",
            ):
                self._db.execute("ALTER TABLE batches ADD COLUMN " + definition)
            self._db.execute("ALTER TABLE state ADD COLUMN recovery_gate_at_ms INTEGER NOT NULL DEFAULT 0")
            self._db.execute("ALTER TABLE state ADD COLUMN last_failure BLOB")
            self._db.execute("UPDATE batches SET logical_bytes=logical_bytes+384")
            self._db.execute(
                "CREATE INDEX batches_recovery ON batches(recovery_kind,recovery_state,"
                "next_recovery_at_ms,seq) WHERE status='held'"
            )
            self._db.execute(
                "CREATE INDEX batches_legacy_held ON batches(error_code,error_category,"
                "recovery_kind,seq) WHERE status='held'"
            )
            self._db.execute("PRAGMA user_version=5")
            self._check_capacity(reserve=True)

    def _ensure_registration_schema(self) -> None:
        """Complete schema-5 metadata for both fresh spools and earlier schema-5 candidates."""
        definitions = {
            "registration_state": "TEXT NOT NULL DEFAULT 'ready'",
            "registration_attempts": "INTEGER NOT NULL DEFAULT 0",
            "registration_next_retry_at_ms": "INTEGER NOT NULL DEFAULT 0",
            "registration_error_code": "TEXT", "registration_error_category": "TEXT",
            "registration_http_status": "INTEGER",
        }
        columns = {row[1] for row in self._db.execute("PRAGMA table_info(state)")}
        missing = set(definitions) - columns
        if missing and missing != set(definitions):
            raise SpoolStateError("incomplete_registration_schema")
        if missing:
            self._preflight(reserve=True)
            with self._transaction():
                for column, definition in definitions.items():
                    self._db.execute(f"ALTER TABLE state ADD COLUMN {column} {definition}")
                self._check_capacity(reserve=True)

    @staticmethod
    def _registration_metadata(state: sqlite3.Row) -> dict[str, Any]:
        """Expose bounded control-plane state without writer, owner or source identity."""
        return {key: state["registration_" + key] for key in (
            "state", "attempts", "next_retry_at_ms", "error_code", "error_category", "http_status",
        )}

    def reserve_registration(self, now_ms: int, *, resume_auth: bool = False) -> int | None:
        """Persist a single registration generation and conservative deadline before networking."""
        _integer(now_ms, "now_ms")
        with self._mutex:
            state = self._state()
            if (state["anchor"] is None or state["registration_state"] in ("held", "fenced")
                    or (state["registration_state"] == "auth" and not resume_auth)
                    or now_ms < state["registration_next_retry_at_ms"]):
                return None
            attempt = _integer(state["registration_attempts"] + 1, "registration_attempts", 1)
            deadline = min(_MAX_INTEGER, now_ms + recovery_delay_ms(attempt))
            self._preflight(reserve=True)
            with self._transaction():
                self._db.execute(
                    "UPDATE state SET registration_state='checking',registration_attempts=?,"
                    "registration_next_retry_at_ms=? WHERE singleton=1", (attempt, deadline),
                )
                self._check_capacity(reserve=True)
            return attempt

    def finish_registration(
        self, attempt: int, *, outcome: str, next_retry_at_ms: int,
        error_code: str | None = None, error_category: str | None = None,
        http_status: int | None = None,
    ) -> None:
        """CAS the reserved generation; only explicit credential retry may leave an auth pause."""
        _integer(attempt, "registration_attempt", 1)
        _integer(next_retry_at_ms, "next_retry_at_ms")
        if outcome not in ("ready", "compatibility", "retry", "auth", "fenced", "held"):
            raise ValueError("registration_outcome")
        if error_code is not None:
            _reasons([error_code])
        if error_category is not None and error_category not in ERROR_CATEGORIES:
            raise ValueError("error_category")
        if http_status is not None and (type(http_status) is not int or not 100 <= http_status <= 599):
            raise ValueError("http_status")
        if outcome == "compatibility" and (error_category != "compatibility" or error_code not in COMPATIBILITY_CODES):
            raise ValueError("registration_compatibility")
        with self._mutex:
            state = self._state()
            if state["registration_state"] != "checking" or state["registration_attempts"] != attempt:
                return
            if outcome == "compatibility":
                next_retry_at_ms = max(next_retry_at_ms, state["registration_next_retry_at_ms"])
            self._preflight(reserve=True)
            with self._transaction():
                self._db.execute(
                    "UPDATE state SET registration_state=?,registration_attempts=?,registration_next_retry_at_ms=?,"
                    "registration_error_code=?,registration_error_category=?,registration_http_status=? "
                    "WHERE singleton=1 AND registration_state='checking' AND registration_attempts=?",
                    (outcome, 0 if outcome == "ready" else attempt, next_retry_at_ms,
                     error_code, error_category, http_status, attempt),
                )
                self._check_capacity(reserve=True)

    def _recover(self) -> None:
        """Restore unconfirmed sends and mark open coverage as interrupted."""
        state = self._state()
        if state["anchor"] is None:
            return
        now_ms = self._wall_ms()
        previous = state["last_clock_ms"]
        self._clock_regressed = previous is not None and now_ms + _WINDOW_MS < previous
        with self._transaction():
            self._db.execute(
                """UPDATE batches SET status='pending',
                   next_retry_at_ms=MIN(next_retry_at_ms,?) WHERE status='inflight'""",
                (now_ms,),
            )
            for row in self._db.execute("SELECT seq FROM windows WHERE sealed=0").fetchall():
                self._update_window(row["seq"], reasons=["process_restart"])
            self._recovery_seq = max(
                state["next_seq"], (now_ms // 1000 - state["anchor"]) // WINDOW_SECONDS,
            )

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        """Rollback every failed mutation, including exceptions before COMMIT."""
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self._db.execute("COMMIT")
        except BaseException:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise

    def _state(self) -> sqlite3.Row:
        """Read the singleton without exposing private columns to status callers."""
        row = self._db.execute("SELECT * FROM state WHERE singleton=1").fetchone()
        if row is None:
            raise SpoolStateError("spool_state_missing")
        return row

    def _ready(self) -> sqlite3.Row:
        """Require an anchored stream; its source may still be unavailable."""
        row = self._state()
        if row["anchor"] is None:
            raise SpoolStateError("bootstrap_required")
        return row

    def _wall_ms(self) -> int:
        """Sample the injected wall clock only after obtaining the local lock."""
        return _integer(int(self._now() * 1000), "clock")

    def _observation_time(self, requested_ms: int, state: sqlite3.Row) -> int:
        """Linearize a delayed query in the current, never already sealed, window."""
        wall_ms = self._wall_ms()
        previous = state["last_clock_ms"]
        self._clock_regressed = previous is not None and wall_ms + _WINDOW_MS < previous
        if self._clock_regressed:
            raise ClockRegressionError("clock_regressed")
        return max(
            requested_ms, wall_ms, previous or 0,
            (state["anchor"] + state["next_seq"] * WINDOW_SECONDS) * 1000,
        )

    def _physical_bytes(self) -> int:
        """Include the database, WAL and shared-memory files in disk accounting."""
        total = 0
        for suffix in ("", "-wal", "-shm"):
            candidate = self.path.with_name(self.path.name + suffix)
            try:
                total += candidate.stat().st_size
            except FileNotFoundError:
                pass
        return total

    def _preflight(self, estimate: int = _WRITE_MARGIN, *, reserve: bool = False) -> None:
        """Bound physical growth and leave space for ACKs and WAL maintenance."""
        db = self._db
        # The lock also protects checkpointing from this owner's thread workers.
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        reusable = db.execute("PRAGMA freelist_count").fetchone()[0] * page_size
        growth = max(0, estimate - reusable)
        data_allowance = self.max_bytes if reserve else self.max_bytes - self.reserve_bytes
        free = shutil.disk_usage(self.path.parent).free
        required_free = estimate + (0 if reserve else self.reserve_bytes)
        # Freed SQLite pages are reusable without shrinking the database file;
        # the reserve covers WAL writes as well as the ACK/GC transactions.
        if (
            self.path.stat().st_size + growth > data_allowance
            or self._physical_bytes() + growth + estimate > self.max_bytes
            or free < required_free
        ):
            self._capacity_blocked = True
            raise SpoolCapacityError("spool_disk_capacity")

    def _check_capacity(self, *, reserve: bool = False) -> None:
        """Check the transactional logical ledger before a source cursor can commit."""
        allowance = self.max_bytes if reserve else self.max_bytes - self.reserve_bytes
        if self._state()["logical_bytes"] > allowance:
            self._capacity_blocked = True
            raise SpoolCapacityError("spool_logical_capacity")
        if self._physical_bytes() > self.max_bytes or (
            not reserve and shutil.disk_usage(self.path.parent).free < self.reserve_bytes
        ):
            self._capacity_blocked = True
            raise SpoolCapacityError("spool_disk_capacity")
        self._capacity_blocked = False

    def _ensure_window(self, seq: int, reasons: list[str] | None = None) -> None:
        """Create only an unsealed observation window with envelope capacity reserved."""
        _integer(seq, "seq")
        codes = list(reasons or [])
        if seq == self._recovery_seq:
            codes.append("process_restart")
        if self._state()["source_reset_required"]:
            codes.append("source_reset")
        reasons_blob = _merge_reasons(b"[]", codes)
        aggregate_blob = canonical_bytes(aggregate_records([]))
        self._db.execute(
            """INSERT OR IGNORE INTO windows
               (seq,reasons,snapshot,aggregate_json,logical_bytes) VALUES(?,?,?,?,?)""",
            (seq, reasons_blob, b"{}", aggregate_blob,
             _OPEN_WINDOW_BYTES + len(reasons_blob) + 2 + len(aggregate_blob)),
        )

    def _update_window(
        self, seq: int, *, reasons: list[str] | None = None,
        snapshot: bytes | None = None, aggregate: bytes | None = None,
        observed_at_ms: int | None = None,
    ) -> None:
        """Update coverage, aggregate and snapshot in the caller's transaction."""
        row = self._db.execute("SELECT * FROM windows WHERE seq=?", (seq,)).fetchone()
        if row is None or row["sealed"]:
            raise SpoolStateError("window_not_open")
        reasons_blob = _merge_reasons(row["reasons"], reasons or [])
        snapshot_blob = row["snapshot"] if snapshot is None else snapshot
        aggregate_blob = row["aggregate_json"] if aggregate is None else aggregate
        self._db.execute(
            """UPDATE windows SET reasons=?,snapshot=?,aggregate_json=?,logical_bytes=?,
               observations=observations+?,first_observed_at_ms=COALESCE(first_observed_at_ms,?),
               last_observed_at_ms=COALESCE(?,last_observed_at_ms) WHERE seq=?""",
            (reasons_blob, snapshot_blob, aggregate_blob,
             _OPEN_WINDOW_BYTES + len(reasons_blob) + len(snapshot_blob) + len(aggregate_blob),
             int(observed_at_ms is not None), observed_at_ms, observed_at_ms, seq),
        )

    def identity(self) -> dict[str, Any]:
        """Return private registration data; runtime must never log this mapping."""
        with self._mutex:
            row = self._state()
            return {
                "protocol": PROTOCOL, "stream_id": row["stream_id"],
                "source_epoch": row["source_epoch"], "owner_token": row["owner_token"],
                "anchor": row["anchor"], "window_seconds": WINDOW_SECONDS,
                "next_seq": row["next_seq"], "source_cursor": row["source_cursor"],
                "source_proof": None if row["source_proof"] is None else json.loads(row["source_proof"]),
                "ready": row["source_cursor"] is not None and not row["source_reset_required"],
                "source_reset_required": bool(row["source_reset_required"]),
            }

    def bootstrap(self, cursor: int | None, now_ms: int) -> None:
        """Anchor once and, when available, establish the source maximum once.

        ``None`` creates unavailable windows without inventing a source baseline.
        A later numeric baseline keeps the same stream, anchor, sequence and
        outbox, and excludes all history up to that newly observed maximum.
        """
        if cursor is not None:
            _integer(cursor, "cursor")
        _integer(now_ms, "now_ms")
        with self._mutex:
            state = self._state()
            if state["source_reset_required"]:
                raise SourceResetRequired("source_reset_required")
            if state["source_cursor"] is not None:
                if cursor is None or cursor == state["baseline_cursor"]:
                    return
                raise SpoolStateError("already_bootstrapped")
            if cursor is None and state["anchor"] is not None:
                return
            self._preflight(reserve=True)
            anchor = state["anchor"]
            effective_ms = now_ms
            if anchor is None:
                anchor = now_ms // _WINDOW_MS * WINDOW_SECONDS
            else:
                effective_ms = self._observation_time(now_ms, state)
            seq = (effective_ms // 1000 - anchor) // WINDOW_SECONDS
            with self._transaction():
                self._db.execute(
                    """UPDATE state SET anchor=?,source_cursor=?,baseline_cursor=?,
                       last_observed_at_ms=?,last_clock_ms=? WHERE singleton=1""",
                    (anchor, cursor, cursor, effective_ms if cursor is not None else None,
                     effective_ms),
                )
                self._ensure_window(seq)
                self._update_window(
                    seq, reasons=["partial_start"] if cursor is not None else ["source_unavailable"],
                    observed_at_ms=effective_ms if cursor is not None else None,
                )
                self._check_capacity(reserve=True)

    @staticmethod
    def _encode_source_proof(proof: dict[str, Any] | None, cursor: int) -> bytes | None:
        """Bound and validate the checkpoint stored atomically with this cursor."""
        if proof is None:
            return None
        if (
            not isinstance(proof, dict) or set(proof) != {"cursor", "fingerprint"}
            or type(proof["cursor"]) is not int or proof["cursor"] != cursor
            or not 0 <= proof["cursor"] <= _MAX_INTEGER
            or (proof["fingerprint"] is not None and (
                not isinstance(proof["fingerprint"], str)
                or re.fullmatch(r"[0-9a-f]{64}", proof["fingerprint"]) is None
            ))
        ):
            raise ValueError("source_proof")
        encoded = canonical_bytes(proof)
        if len(encoded) > 1024:
            raise ValueError("source_proof")
        return encoded

    def observe(
        self, records: list[dict[str, Any]], cursor: int, *, observed_at_ms: int,
        snapshot_metrics: dict[str, Any] | None = None,
        coverage_reasons: list[str] | None = None,
        source_proof: dict[str, Any] | None = None,
    ) -> None:
        """Atomically commit the complete observation and its optional source proof."""
        self._observe(records, cursor, observed_at_ms=observed_at_ms,
                      snapshot_metrics=snapshot_metrics, coverage_reasons=coverage_reasons,
                      source_proof=source_proof)

    def observe_prefix(
        self, records: list[dict[str, Any]], cursor: int, *, observed_at_ms: int,
        snapshot_metrics: dict[str, Any] | None = None,
        coverage_reasons: list[str] | None = None,
        source_proof: dict[str, Any] | None = None,
    ) -> int:
        """Commit the largest fitting ordered prefix, leaving every suffix ID unread.

        Probes run under the sole owner lock and always roll back. At most
        logarithmically many probes are needed; the selected prefix commits once.
        A single unfit record is an explicit capacity failure, never a skipped ID.
        """
        from .v2_source import proof_for_record

        self._encode_source_proof(source_proof, cursor)
        if not isinstance(records, list) or any(not isinstance(row, dict) for row in records):
            raise ValueError("records")
        ids = [_integer(row.get("source_record_id"), "source_record_id", 1) for row in records]
        if ids != sorted(set(ids)):
            raise SpoolStateError("source_prefix_order")

        def accept(count: int, *, probe: bool = False) -> None:
            """Use the actual accepted cursor/proof, never the page's unaccepted tail."""
            entire = count == len(records)
            accepted_cursor = cursor if entire else ids[count - 1]
            proof = source_proof if entire else proof_for_record(records[count - 1])
            try:
                self._observe(records[:count], accepted_cursor, observed_at_ms=observed_at_ms,
                              snapshot_metrics=snapshot_metrics, coverage_reasons=coverage_reasons,
                              source_proof=proof, probe=probe, sealing_headroom=True)
            except ProtocolError as exc:
                if str(exc) != "batch exceeds negotiated maximum":
                    raise
                raise SpoolCapacityError("spool_batch_capacity") from exc

        with self._mutex:
            try:
                accept(len(records))
                return len(records)
            except SpoolCapacityError:
                if len(records) <= 1:
                    raise
            low, high = 0, len(records) - 1
            while low < high:
                middle = (low + high + 1) // 2
                try:
                    accept(middle, probe=True)
                except _PrefixFits:
                    low = middle
                except SpoolCapacityError:
                    high = middle - 1
            if low == 0:
                raise SpoolCapacityError("spool_record_capacity")
            accept(low)
            return low

    def _observe(
        self, records: list[dict[str, Any]], cursor: int, *, observed_at_ms: int,
        snapshot_metrics: dict[str, Any] | None = None,
        coverage_reasons: list[str] | None = None,
        source_proof: dict[str, Any] | None = None,
        probe: bool = False, sealing_headroom: bool = False,
    ) -> None:
        """Atomically accept ready source records, aggregate and source high-water.

        A duplicate ID with identical source fields is harmless and never moves
        windows; different source fields fail the complete transaction. A source
        cursor regression never silently changes epoch or discards pending data.
        """
        _integer(cursor, "cursor")
        _integer(observed_at_ms, "observed_at_ms")
        if not isinstance(records, list) or any(not isinstance(row, dict) for row in records):
            raise ValueError("records")
        proof_blob = self._encode_source_proof(source_proof, cursor)
        reasons = _reasons(coverage_reasons)
        snapshot_blob = None if snapshot_metrics is None else canonical_bytes(snapshot_metrics)
        estimate = 4 * len(canonical_bytes(records)) + len(snapshot_blob or b"") + _WRITE_MARGIN
        with self._mutex:
            state = self._ready()
            if state["source_reset_required"]:
                raise SourceResetRequired("source_reset_required")
            if state["source_cursor"] is None:
                raise SpoolStateError("source_baseline_required")
            if cursor < state["source_cursor"]:
                raise SourceResetRequired("source_cursor_regressed")
            ids = [_integer(row.get("source_record_id"), "source_record_id", 1) for row in records]
            observed_cursor = max([state["source_cursor"], *ids])
            if cursor < observed_cursor or (
                cursor > observed_cursor and "source_gap" not in reasons
            ):
                raise SpoolStateError("source_cursor_mismatch")
            prior_window_bytes = self._db.execute(
                "SELECT COALESCE(SUM(length(aggregate_json)+length(snapshot)),0) "
                "FROM windows WHERE sealed=0"
            ).fetchone()[0]
            self._preflight(estimate + prior_window_bytes)
            with self._transaction():
                effective_ms = self._observation_time(observed_at_ms, state)
                seq = (effective_ms // 1000 - state["anchor"]) // WINDOW_SECONDS
                self._ensure_window(seq)
                for record, source_id in zip(records, ids):
                    if record.get("record_id") != f"{state['source_epoch']}:{source_id}":
                        raise SpoolStateError("source_record_identity_mismatch")
                    normalized = dict(record)
                    normalized["observed_at_ms"] = effective_ms
                    fingerprint = sha256_bytes(canonical_bytes({
                        key: value for key, value in normalized.items() if key != "observed_at_ms"
                    }))
                    existing = self._db.execute(
                        "SELECT fingerprint FROM records WHERE source_epoch=? AND source_record_id=?",
                        (state["source_epoch"], source_id),
                    ).fetchone()
                    if existing is not None:
                        if existing["fingerprint"] != fingerprint:
                            raise SpoolStateError("source_record_conflict")
                        continue
                    if source_id <= state["source_cursor"]:
                        # The baseline and committed high-water forbid history replay.
                        continue
                    body = canonical_bytes(normalized)
                    self._db.execute(
                        """INSERT INTO records
                           (source_epoch,source_record_id,seq,fingerprint,body,logical_bytes)
                           VALUES(?,?,?,?,?,?)""",
                        (state["source_epoch"], source_id, seq, fingerprint, body, _RECORD_BYTES + len(body)),
                    )
                all_records = self._window_records(seq)
                self._update_window(
                    seq, reasons=reasons, snapshot=snapshot_blob,
                    aggregate=canonical_bytes(aggregate_records(all_records)),
                    observed_at_ms=effective_ms,
                )
                window = self._db.execute("SELECT * FROM windows WHERE seq=?", (seq,)).fetchone()
                # Validate what sealing will actually see, including prior reasons
                # such as partial_start. Failure rolls back records and window alike.
                content = make_content(
                    state["stream_id"], state["source_epoch"], seq, state["anchor"],
                    all_records, self._coverage(window), json.loads(window["snapshot"]),
                )
                validate_content(content)
                self._db.execute(
                    """UPDATE state SET source_cursor=?,source_proof=?,last_observed_at_ms=?,last_clock_ms=?
                       WHERE singleton=1""", (cursor, proof_blob, effective_ms, effective_ms),
                )
                self._check_capacity()
                if sealing_headroom and (
                    self._state()["logical_bytes"] + _WRITE_MARGIN > self.max_bytes - self.reserve_bytes
                ):
                    self._capacity_blocked = True
                    raise SpoolCapacityError("spool_sealing_headroom")
                if probe:
                    raise _PrefixFits

    def mark_unavailable(self, now_ms: int, reason: str = "source_unavailable") -> None:
        """Persist a failed source observation without advancing its cursor."""
        _integer(now_ms, "now_ms")
        reasons = _reasons([reason])
        with self._mutex:
            state = self._ready()
            self._preflight(reserve=True)
            with self._transaction():
                effective_ms = self._observation_time(now_ms, state)
                seq = (effective_ms // 1000 - state["anchor"]) // WINDOW_SECONDS
                self._ensure_window(seq)
                self._update_window(seq, reasons=reasons)
                self._db.execute("UPDATE state SET last_clock_ms=? WHERE singleton=1", (effective_ms,))
                self._check_capacity(reserve=True)

    def mark_source_reset(self, now_ms: int) -> None:
        """Latch a detected source reset until an explicit external migration.

        This is idempotent and never changes the epoch, cursor, baseline or
        frozen batches. A clock rollback must not prevent retaining reset
        evidence; its coverage marker stays in the latest unsealed window.
        """
        _integer(now_ms, "now_ms")
        with self._mutex:
            state = self._ready()
            if state["source_reset_required"]:
                return
            self._preflight(reserve=True)
            with self._transaction():
                effective_ms = max(
                    now_ms, self._wall_ms(), state["last_clock_ms"] or 0,
                    (state["anchor"] + state["next_seq"] * WINDOW_SECONDS) * 1000,
                )
                seq = (effective_ms // 1000 - state["anchor"]) // WINDOW_SECONDS
                self._db.execute(
                    "UPDATE state SET source_reset_required=1 WHERE singleton=1"
                )
                self._ensure_window(seq)
                self._update_window(seq, reasons=["source_reset"])
                self._check_capacity(reserve=True)

    def _window_records(self, seq: int) -> list[dict[str, Any]]:
        """Read every record in an open window; there is no Top-N truncation."""
        return [json.loads(row[0]) for row in self._db.execute(
            "SELECT body FROM records WHERE seq=? AND body IS NOT NULL ORDER BY source_record_id",
            (seq,),
        )]

    @staticmethod
    def _coverage(window: sqlite3.Row) -> dict[str, Any]:
        """Distinguish observed zero, interrupted observation and complete absence."""
        reasons = json.loads(window["reasons"])
        if not window["observations"]:
            reasons = json.loads(_merge_reasons(window["reasons"], ["no_observations"]))
            status = "unavailable"
        else:
            status = "partial" if reasons else "complete"
        return {"status": status, "reasons": reasons}

    def seal_due(self, now_ms: int) -> list[dict[str, Any]]:
        """Freeze all ended windows and allocate their sequence numbers atomically."""
        _integer(now_ms, "now_ms")
        with self._mutex:
            state = self._ready()
            effective_ms = self._observation_time(now_ms, state)
            end_seq = (effective_ms // 1000 - state["anchor"]) // WINDOW_SECONDS
            if end_seq <= state["next_seq"]:
                return []
            _integer(end_seq, "seq")
            record_bytes = self._db.execute(
                "SELECT COALESCE(SUM(length(body)),0) FROM records WHERE seq>=? AND seq<?",
                (state["next_seq"], end_seq),
            ).fetchone()[0]
            window_bytes = self._db.execute(
                "SELECT COALESCE(SUM(length(aggregate_json)+length(snapshot)),0) "
                "FROM windows WHERE seq>=? AND seq<?", (state["next_seq"], end_seq),
            ).fetchone()[0]
            self._preflight(
                max(_WRITE_MARGIN, record_bytes + window_bytes
                    + (end_seq - state["next_seq"]) * _OPEN_WINDOW_BYTES),
            )
            sealed: list[dict[str, Any]] = []
            with self._transaction():
                for seq in range(state["next_seq"], end_seq):
                    self._ensure_window(seq)
                    window = self._db.execute("SELECT * FROM windows WHERE seq=?", (seq,)).fetchone()
                    records = self._window_records(seq)
                    content = make_content(
                        state["stream_id"], state["source_epoch"], seq, state["anchor"],
                        records, self._coverage(window), json.loads(window["snapshot"]),
                        enforce_size=False,
                    )
                    # Accepted records must always have a durable destination.
                    # Coverage can grow after observe; oversized bytes are kept
                    # locally as HELD, never passed to the upload scheduler.
                    validate_content(content, enforce_size=False)
                    if content["payload"]["aggregate_rows"] != json.loads(window["aggregate_json"]):
                        raise SpoolStateError("window_aggregate_mismatch")
                    frozen = canonical_bytes(content)
                    digest = sha256_bytes(frozen)
                    held = len(frozen) > MAX_BATCH_BYTES
                    # Reuse the open-window pages within this same transaction;
                    # rollback restores them if inserting the frozen batch fails.
                    self._db.execute(
                        "UPDATE records SET body=NULL,logical_bytes=? WHERE seq=?",
                        (_RECORD_BYTES, seq),
                    )
                    self._db.execute(
                        """UPDATE windows SET sealed=1,snapshot=NULL,aggregate_json=NULL,
                           logical_bytes=? WHERE seq=?""",
                        (_SEALED_WINDOW_BYTES + len(window["reasons"]), seq),
                    )
                    self._db.execute(
                        """INSERT INTO batches(seq,batch_id,window_start,window_end,
                           payload_sha256,content,content_size,status,created_at_ms,
                           next_retry_at_ms,error_code,logical_bytes) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (seq, content["batch_id"], content["window_start"], content["window_end"],
                         digest, frozen, len(frozen), "held" if held else "pending", effective_ms,
                         effective_ms, "batch_too_large" if held else None, _BATCH_BYTES + len(frozen)),
                    )
                    row = self._db.execute(
                        f"SELECT {_BATCH_COLUMNS} FROM batches WHERE seq=?", (seq,),
                    ).fetchone()
                    sealed.append(self._batch_metadata(row, state))
                self._db.execute(
                    "UPDATE state SET next_seq=?,last_clock_ms=? WHERE singleton=1",
                    (end_seq, effective_ms),
                )
                self._check_capacity()
            return sealed

    @staticmethod
    def _batch_metadata(row: sqlite3.Row, state: sqlite3.Row) -> dict[str, Any]:
        """Project only bounded delivery metadata, with no source or model detail."""
        keys = (
            "seq", "batch_id", "window_start", "window_end", "payload_sha256",
            "content_size", "status", "attempts", "created_at_ms", "first_attempt_at_ms",
            "last_attempt_at_ms", "next_retry_at_ms", "error_code", "acked_at_ms",
            "error_category", "http_status", "recovery_kind", "recovery_state",
            "recovery_attempts", "next_recovery_at_ms", "recovery_reason",
        )
        return {"protocol": PROTOCOL, "stream_id": state["stream_id"],
                **{key: row[key] for key in keys}}

    def _read_batch(self, row: sqlite3.Row, state: sqlite3.Row) -> dict[str, Any]:
        """Return frozen delivery bytes, never reconstruct them for a retry."""
        result = self._batch_metadata(row, state)
        frozen = bytes(row["content"]) if row["content"] is not None else None
        if row["status"] != "acked" and (
            frozen is None or len(frozen) != row["content_size"]
            or sha256_bytes(frozen) != row["payload_sha256"]
        ):
            raise SpoolStateError("batch_integrity_failed")
        result["content_bytes"] = frozen
        return result

    def get_batch(self, batch_id: str) -> dict[str, Any] | None:
        """Read a single private batch; ACKed batches retain metadata but no payload."""
        with self._mutex:
            row = self._db.execute("SELECT * FROM batches WHERE batch_id=?", (batch_id,)).fetchone()
            return None if row is None else self._read_batch(row, self._state())

    def get_due(self, now_ms: int, *, lane: str | None = None) -> dict[str, Any] | None:
        """Atomically claim at most one batch per first-send/retry lane.

        Pending attempts=0 belongs to first_send; attempts>0 belongs to retry.
        Claims increment attempts, so their inflight forms are respectively
        attempts=1 and attempts>1. Recovery already returns interrupted claims
        to pending, preserving attempts and therefore routing them to retry.
        The no-lane compatibility call retains global single-inflight scheduling.
        """
        _integer(now_ms, "now_ms")
        if lane not in (None, "first_send", "retry"):
            raise ValueError("upload_lane")
        with self._mutex:
            state = self._ready()
            inflight_filter = {
                None: "", "first_send": " AND attempts=1", "retry": " AND attempts>1",
            }[lane]
            if self._db.execute(
                "SELECT 1 FROM batches WHERE status='inflight'" + inflight_filter + " LIMIT 1",
            ).fetchone():
                return None
            self._preflight(reserve=True)
            with self._transaction():
                row = self._select_due(now_ms, lane, state)
                if row is None:
                    return None
                if row["attempts"] == 0:
                    self._db.execute(
                        "UPDATE state SET last_new_dispatch_window=? WHERE singleton=1",
                        (now_ms // _WINDOW_MS,),
                    )
                self._db.execute(
                    """UPDATE batches SET status='inflight',attempts=attempts+1,
                       first_attempt_at_ms=COALESCE(first_attempt_at_ms,?),last_attempt_at_ms=?
                       WHERE seq=? AND status='pending'""", (now_ms, now_ms, row["seq"]),
                )
                claimed = self._db.execute("SELECT * FROM batches WHERE seq=?", (row["seq"],)).fetchone()
                return self._read_batch(claimed, state)

    def _select_due(self, now_ms: int, lane: str | None, state: sqlite3.Row) -> sqlite3.Row | None:
        """Choose within a lane, preserving the legacy one-step scheduler when omitted."""
        if lane == "retry":
            return self._db.execute(
                """SELECT * FROM batches WHERE status='pending' AND attempts>0
                   AND next_retry_at_ms<=? ORDER BY seq LIMIT 1""", (now_ms,),
            ).fetchone()
        if state["last_new_dispatch_window"] != now_ms // _WINDOW_MS:
            row = self._db.execute(
                """SELECT * FROM batches WHERE status='pending' AND attempts=0
                   AND next_retry_at_ms<=? ORDER BY seq DESC LIMIT 1""", (now_ms,),
            ).fetchone()
            if row is not None:
                return row
        first_filter = " AND attempts=0" if lane == "first_send" else ""
        return self._db.execute(
            "SELECT * FROM batches WHERE status='pending' AND next_retry_at_ms<=?"
            + first_filter + " ORDER BY seq LIMIT 1", (now_ms,),
        ).fetchone()

    def record_attempt(
        self, batch_id: str, *, now_ms: int, next_retry_at_ms: int,
        error_code: str | None, held: bool = False, expected_attempt: int | None = None,
        error_category: str | None = None, http_status: int | None = None,
    ) -> None:
        """CAS one claim; old or already settled attempts are harmless no-ops.

        Runtime always supplies the claim generation. The legacy synchronous
        entrypoint may omit it, but can only finish the current inflight claim.
        """
        _integer(now_ms, "now_ms")
        _integer(next_retry_at_ms, "next_retry_at_ms")
        if error_code is not None:
            _reasons([error_code])
        if error_category is not None and error_category not in ERROR_CATEGORIES:
            raise ValueError("error_category")
        if http_status is not None and (type(http_status) is not int or not 100 <= http_status <= 599):
            raise ValueError("http_status")
        if type(held) is not bool:
            raise ValueError("held")
        if expected_attempt is not None:
            _integer(expected_attempt, "expected_attempt", 1)
        with self._mutex:
            row = self._db.execute(
                "SELECT status,attempts,seq,recovery_kind,recovery_attempts,next_recovery_at_ms,next_retry_at_ms "
                "FROM batches WHERE batch_id=?", (batch_id,),
            ).fetchone()
            if row is None:
                raise SpoolStateError("batch_not_found")
            if expected_attempt is not None and expected_attempt > row["attempts"]:
                raise SpoolStateError("attempt_not_claimed")
            if expected_attempt is None and row["status"] == "held" and not held:
                raise SpoolStateError("held_requires_manual_review")
            if (
                row["status"] != "inflight"
                or (expected_attempt is not None and expected_attempt != row["attempts"])
            ):
                return
            self._preflight(reserve=True)
            with self._transaction():
                self._db.execute(
                    """UPDATE batches SET status=?,next_retry_at_ms=MAX(next_retry_at_ms,?),
                       error_code=?,last_attempt_at_ms=MAX(last_attempt_at_ms,?)
                       WHERE batch_id=? AND status='inflight' AND attempts=?""",
                    ("held" if held else "pending", next_retry_at_ms, error_code, now_ms,
                     batch_id, row["attempts"]),
                )
                self._db.execute(
                    "UPDATE batches SET error_category=?,http_status=? WHERE batch_id=?",
                    (error_category, http_status, batch_id),
                )
                if error_code is not None:
                    failure = {"code": error_code, "category": error_category,
                               "http_status": http_status, "at_ms": now_ms, "seq": row["seq"]}
                    self._db.execute("UPDATE state SET last_failure=? WHERE singleton=1",
                                     (canonical_bytes(failure),))
                if held:
                    compatibility = error_category == "compatibility" and error_code in COMPATIBILITY_CODES
                    legacy = (error_category is None and error_code == "http_422"
                              and row["recovery_kind"] is None)
                    next_check = max(row["next_recovery_at_ms"] or 0, row["next_retry_at_ms"],
                                     next_retry_at_ms, now_ms + recovery_delay_ms(row["recovery_attempts"] + 1))
                    self._db.execute(
                        "UPDATE batches SET recovery_kind=?,recovery_state=?,"
                        "next_recovery_at_ms=?,recovery_reason=? WHERE batch_id=?",
                        ("compatibility" if compatibility else row["recovery_kind"],
                         "waiting" if compatibility else None if legacy else "stopped",
                         next_check if compatibility else None, error_code, batch_id),
                    )

    def reserve_recovery(
        self, now_ms: int, *, limit: int = 1, legacy: bool = False, head_only: bool = False,
    ) -> list[dict[str, Any]]:
        """Reserve bounded probes; automatic legacy recovery may only touch the unacked head."""
        _integer(now_ms, "now_ms")
        _integer(limit, "limit", 1)
        if (limit > RECOVERY_LIMIT or type(legacy) is not bool or type(head_only) is not bool
                or (head_only and (not legacy or limit != 1))):
            raise ValueError("recovery_limit")
        with self._mutex:
            state = self._state()
            if (state["source_reset_required"] or state["anchor"] is None
                    or state["recovery_gate_at_ms"] > now_ms):
                return []
            condition = (
                f"({_LEGACY_RECOVERY_AT})<=?" if legacy else
                "recovery_kind='compatibility' AND recovery_state='waiting' "
                "AND next_recovery_at_ms<=? AND next_retry_at_ms<=?"
            )
            if head_only:
                condition += " AND seq=(SELECT seq FROM batches WHERE status!='acked' ORDER BY seq LIMIT 1)"
            bounds = (now_ms, limit) if legacy else (now_ms, now_ms, limit)
            rows = self._db.execute(
                f"SELECT {_BATCH_COLUMNS} FROM batches WHERE status='held' AND " + condition
                + " ORDER BY seq LIMIT ?", bounds,
            ).fetchall()
            if not rows:
                return []
            self._preflight(reserve=True)
            tickets = []
            byte_budget = MAX_BATCH_BYTES
            with self._transaction():
                for row in rows:
                    # At most one maximum-size payload in aggregate per recovery pass.
                    if row["content_size"] <= MAX_BATCH_BYTES:
                        if row["content_size"] > byte_budget:
                            break
                        byte_budget -= row["content_size"]
                    attempt = row["recovery_attempts"] + 1
                    self._db.execute(
                        "UPDATE batches SET recovery_kind=?,recovery_state='waiting',"
                        "recovery_attempts=?,next_recovery_at_ms=?,recovery_reason='check_reserved' "
                        "WHERE seq=? AND status='held' AND recovery_attempts=?",
                        ("legacy" if legacy else "compatibility", attempt,
                         now_ms + recovery_delay_ms(attempt), row["seq"], row["recovery_attempts"]),
                    )
                    tickets.append({**self._batch_metadata(row, state), "recovery_attempts": attempt})
                self._db.execute("UPDATE state SET recovery_gate_at_ms=? WHERE singleton=1",
                                 (now_ms + RECOVERY_MIN_MS,))
                self._check_capacity(reserve=True)
            return tickets

    def defer_recovery(self, tickets: list[dict[str, Any]], not_before_ms: int) -> None:
        """Persist a server Retry-After floor globally and for this bounded reservation group."""
        _integer(not_before_ms, "not_before_ms")
        if not 1 <= len(tickets) <= RECOVERY_LIMIT:
            raise ValueError("recovery_limit")
        with self._mutex:
            self._preflight(reserve=True)
            with self._transaction():
                # The endpoint cooldown still applies if an ACK settled a ticket during HTTP.
                self._db.execute(
                    "UPDATE state SET recovery_gate_at_ms=MAX(recovery_gate_at_ms,?) WHERE singleton=1",
                    (not_before_ms,),
                )
                for ticket in tickets:
                    self._db.execute(
                        "UPDATE batches SET next_recovery_at_ms=MAX(next_recovery_at_ms,?) "
                        "WHERE batch_id=? AND payload_sha256=? AND status='held' "
                        "AND recovery_state='waiting' AND attempts=? AND recovery_attempts=?",
                        (not_before_ms, ticket["batch_id"], ticket["payload_sha256"],
                         ticket["attempts"], ticket["recovery_attempts"]),
                    )
                self._check_capacity(reserve=True)

    def _recovery_matches(self, ticket: dict[str, Any]) -> bool:
        """CAS identity includes both upload and recovery generations, excluding settled rows."""
        return self._db.execute(
            "SELECT 1 FROM batches WHERE batch_id=? AND payload_sha256=? AND status='held' "
            "AND recovery_state='waiting' AND attempts=? AND recovery_attempts=?",
            (ticket["batch_id"], ticket["payload_sha256"], ticket["attempts"], ticket["recovery_attempts"]),
        ).fetchone() is not None

    def recovery_requirements(self, ticket: dict[str, Any]) -> dict[str, int] | None:
        """Read only a reserved row, validating hash/schema/identity off the event loop."""
        with self._mutex:
            if not self._recovery_matches(ticket):
                return None
            actual_size = self._db.execute("SELECT length(content) FROM batches WHERE batch_id=?",
                                           (ticket["batch_id"],)).fetchone()[0]
            if actual_size != ticket["content_size"] or not 0 < actual_size <= MAX_BATCH_BYTES:
                raise ValueError("local_batch_invalid")
            raw = self._db.execute("SELECT content FROM batches WHERE batch_id=?",
                                   (ticket["batch_id"],)).fetchone()[0]
            try:
                return validate_recovery_batch({**ticket, "content_bytes": bytes(raw)}, self.identity())
            except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
                raise ValueError("local_batch_invalid") from None

    def finish_recovery(
        self, ticket: dict[str, Any], now_ms: int, *, schedule: bool = False,
        reason: str = "capabilities_ready", compatibility: bool = False, terminal: bool = False,
    ) -> bool:
        """Schedule unchanged bytes by CAS; this operation never ACKs or owns an upload."""
        _integer(now_ms, "now_ms")
        _reasons([reason])
        if any(type(flag) is not bool for flag in (schedule, compatibility, terminal)):
            raise ValueError("recovery_outcome")
        with self._mutex:
            if not self._recovery_matches(ticket):
                return False
            self._preflight(reserve=True)
            with self._transaction():
                self._db.execute(
                    "UPDATE batches SET status=?,recovery_state=?,recovery_reason=?,"
                    "recovery_kind=CASE WHEN ? THEN 'compatibility' ELSE recovery_kind END,"
                    "next_recovery_at_ms=CASE WHEN ? THEN NULL ELSE next_recovery_at_ms END,"
                    "next_retry_at_ms=CASE WHEN ? THEN MAX(next_retry_at_ms,?) ELSE next_retry_at_ms END "
                    "WHERE batch_id=? AND status='held' AND attempts=? AND recovery_attempts=?",
                    ("pending" if schedule else "held", "scheduled" if schedule else "stopped" if terminal else "waiting",
                     reason, int(compatibility), int(terminal), int(schedule), now_ms,
                     ticket["batch_id"], ticket["attempts"], ticket["recovery_attempts"]),
                )
                self._check_capacity(reserve=True)
            return True

    @staticmethod
    def _valid_receipt(receipt: dict[str, Any]) -> bool:
        """Reject malformed and non-durable replies before any storage mutation."""
        if not isinstance(receipt, dict) or set(receipt) != _RECEIPT_KEYS:
            return False
        if receipt["protocol"] != PROTOCOL or receipt["status"] not in ("stored", "already_stored"):
            return False
        if receipt["ordering_state"] not in ("applied", "waiting_predecessor", "pending_apply"):
            return False
        try:
            _integer(receipt["seq"], "seq")
            _integer(receipt["applied_through_seq"], "applied_through_seq", -1)
            if receipt["missing_expected_seq"] is not None:
                _integer(receipt["missing_expected_seq"], "missing_expected_seq")
        except ValueError:
            return False
        return all(isinstance(receipt[key], str) for key in (
            "stream_id", "batch_id", "payload_sha256",
        ))

    def acknowledge(self, receipt: dict[str, Any]) -> bool:
        """Validate a durable receipt and atomically ACK/reclaim its exact payload.

        Runtime must additionally require HTTP 200/201 from its authenticated,
        non-redirecting transport before passing a receipt to this method.
        """
        if not self._valid_receipt(receipt):
            return False
        with self._mutex:
            state = self._ready()
            row = self._db.execute("SELECT * FROM batches WHERE batch_id=?", (receipt["batch_id"],)).fetchone()
            if (
                row is None or receipt["stream_id"] != state["stream_id"]
                or receipt["seq"] != row["seq"]
                or receipt["payload_sha256"] != row["payload_sha256"]
                or receipt["applied_through_seq"] >= state["next_seq"]
            ):
                return False
            self._preflight(reserve=True)
            with self._transaction():
                encoded = canonical_bytes(receipt)
                self._db.execute(
                    """UPDATE batches SET status='acked',content=NULL,error_code=NULL,
                       recovery_state='completed',next_recovery_at_ms=NULL,
                       acked_at_ms=COALESCE(acked_at_ms,?),receipt=?,logical_bytes=? WHERE batch_id=?""",
                    (self._wall_ms(), encoded, _BATCH_BYTES + len(encoded), receipt["batch_id"]),
                )
                self._db.execute(
                    "UPDATE state SET applied_through_seq=MAX(applied_through_seq,?) WHERE singleton=1",
                    (receipt["applied_through_seq"],),
                )
                self._check_capacity(reserve=True)
            return True

    def list_batches(
        self, *, after_seq: int = -1, limit: int = 100, include_acked: bool = False,
    ) -> list[dict[str, Any]]:
        """Page safe metadata by exclusive sequence cursor, at most 200 rows."""
        _integer(after_seq, "after_seq", -1)
        _integer(limit, "limit", 1)
        if limit > 200 or type(include_acked) is not bool:
            raise ValueError("batch_page")
        with self._mutex:
            state = self._state()
            rows = self._db.execute(
                f"SELECT {_BATCH_COLUMNS} FROM batches WHERE seq>? AND (? OR status!='acked') "
                "ORDER BY seq LIMIT ?", (after_seq, int(include_acked), limit),
            ).fetchall()
            return [self._batch_metadata(row, state) for row in rows]

    def status(self) -> dict[str, Any]:
        """Return delivery health without owner secrets, source/model data or paths."""
        with self._mutex:
            state = self._state()
            counts = self._db.execute(
                """SELECT COUNT(*) AS count,COALESCE(SUM(content_size),0) AS bytes,
                   MIN(created_at_ms) AS oldest,
                   SUM(status='held') AS held,SUM(status='inflight') AS inflight,
                   SUM(status='pending' AND attempts=0) AS first_send_pending,
                   SUM(status='pending' AND attempts>0) AS retry_pending,
                   SUM(status='inflight' AND attempts=1) AS first_send_inflight,
                   SUM(status='inflight' AND attempts>1) AS retry_inflight
                   FROM batches WHERE status!='acked'"""
            ).fetchone()
            blocker = self._db.execute(
                f"SELECT seq,status,error_code,recovery_reason,({_LEGACY_RECOVERY_AT}) AS legacy_at "
                "FROM batches WHERE status!='acked' ORDER BY seq LIMIT 1",
            ).fetchone()
            legacy_at = None if blocker is None else blocker["legacy_at"]
            if legacy_at is not None:
                legacy_at = max(legacy_at, state["recovery_gate_at_ms"])
            recovery_at = self._db.execute(
                "SELECT MIN(CASE WHEN recovery_kind='compatibility' AND recovery_state='waiting' "
                f"THEN MAX(next_recovery_at_ms,next_retry_at_ms) ELSE ({_LEGACY_RECOVERY_AT}) END) "
                "FROM batches WHERE status='held'",
            ).fetchone()[0]
            if recovery_at is not None:
                recovery_at = max(recovery_at, state["recovery_gate_at_ms"])
            registration = self._registration_metadata(state)
            if registration["state"] in ("checking", "compatibility", "retry"):
                deadline = registration["next_retry_at_ms"]
                recovery_at = deadline if recovery_at is None else min(recovery_at, deadline)
            stored = self._db.execute(
                "SELECT COUNT(*),COALESCE(SUM(seq<=?),0) FROM batches WHERE status='acked'",
                (state["applied_through_seq"],),
            ).fetchone()
            last = state["last_observed_at_ms"]
            last_end = None if last is None else (last // _WINDOW_MS + 1) * WINDOW_SECONDS
            return {
                "ready": state["source_cursor"] is not None and not state["source_reset_required"],
                "source_reset_required": bool(state["source_reset_required"]),
                "source_continuity": "checkpoint_available" if (
                    state["source_proof"] is not None
                    and json.loads(state["source_proof"])["fingerprint"] is not None
                ) else "unknown",
                "source_generation_guaranteed": False,
                "window_seconds": WINDOW_SECONDS, "next_seq": state["next_seq"],
                "outbox_batches": counts["count"], "outbox_bytes": counts["bytes"],
                "oldest_unacked_at_ms": counts["oldest"],
                "held_batches": counts["held"] or 0, "inflight_batches": counts["inflight"] or 0,
                "pending_batches": (counts["first_send_pending"] or 0) + (counts["retry_pending"] or 0),
                "stored_batches": stored[0], "applied_batches": stored[1],
                "stored_waiting_apply_batches": stored[0] - stored[1],
                "earliest_blocking_seq": None if blocker is None else blocker["seq"],
                "earliest_blocking_reason": None if blocker is None else blocker["error_code"] or blocker["status"],
                "earliest_blocking_recovery_reason": None if blocker is None else blocker["recovery_reason"],
                "next_automatic_legacy_recovery_at_ms": legacy_at,
                "last_failure": None if state["last_failure"] is None else json.loads(state["last_failure"]),
                "next_recovery_at_ms": recovery_at, "registration": registration,
                "first_send_pending_batches": counts["first_send_pending"] or 0,
                "retry_pending_batches": counts["retry_pending"] or 0,
                "first_send_inflight_batches": counts["first_send_inflight"] or 0,
                "retry_inflight_batches": counts["retry_inflight"] or 0,
                "last_observed_window_end": last_end,
                "applied_through_seq": state["applied_through_seq"],
                "last_observed_applied_through_seq": state["applied_through_seq"],
                "applied_watermark_source": "last_durable_receipt",
                "applied_watermark_freshness": "unknown",
                "logical_bytes": state["logical_bytes"], "physical_bytes": self._physical_bytes(),
                "max_bytes": self.max_bytes, "reserve_bytes": self.reserve_bytes,
                "overcapacity": self._capacity_blocked or (
                    state["logical_bytes"] >= self.max_bytes - self.reserve_bytes
                ),
                "clock_regressed": self._clock_regressed,
            }

    def close(self) -> None:
        """Close after outstanding thread workers finish; repeated close is harmless."""
        with self._mutex:
            if self._closed:
                return
            # Do not release exclusive ownership while SQLite may still be open.
            if self._connection is not None:
                self._connection.close()
                self._connection = None
            self._owner.close()
            self._closed = True

    def __enter__(self) -> DurableSpool:
        """Permit context-managed ownership without opening a second connection."""
        with self._mutex:
            self._db
            return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
        """Always release ownership, preserving any exception from the body."""
        self.close()
