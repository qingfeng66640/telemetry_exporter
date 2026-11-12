"""An independent, bounded SQLite observation outbox; never opens the facts spool."""
from __future__ import annotations

import base64
import binascii
import json
import math
import os
import re
import sqlite3
import threading
from pathlib import Path
from typing import Any, BinaryIO

from .observation_codec import (
    KINDS, count, freeze_observation, restore_observation, validate_receipt,
)
from .v2_codec import MAX_INTEGER, ProtocolError, canonical_bytes, parse_json

PAGE_BYTES = 4 * 1024 * 1024
MAX_LOG_ANCHOR_EPOCHS = 64
_CODES = frozenset({
    "delivery_error", "network_error", "request_timeout", "receipt_mismatch",
    "credentials_rejected", "credentials_invalid", "server_fenced", "writer_fenced",
    "unsupported_receiver", "observations_unsupported", "local_store_error",
    "invalid_observation", "observation_capacity", "http_409", "http_410",
    "http_413", "http_422", "http_429", "http_500", "http_502", "http_503", "http_504",
})


def safe_code(value: Any) -> str:
    """Diagnostic strings are a fixed vocabulary, never response/exception text."""
    return value if type(value) is str and value in _CODES else "delivery_error"


class ObservationStoreError(RuntimeError):
    """Bounded local storage diagnostic, without paths or exception text."""


def _encode_cursor(kind: str | None, after: int, upper: int) -> str:
    """Bind keyset position and fixed insertion boundary to the exact kind filter."""
    raw = canonical_bytes({"version": 1, "kind": kind, "after": after, "upper": upper})
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str, kind: str | None) -> tuple[int, int]:
    """Accept only short canonical base64 JSON; this is not an authentication token."""
    if type(cursor) is not str or not 1 <= len(cursor) <= 512 or not re.fullmatch(r"[A-Za-z0-9_-]+", cursor):
        raise ObservationStoreError("invalid_observation_cursor")
    try:
        raw = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
        value = parse_json(raw)
        if (
            type(value) is not dict or set(value) != {"version", "kind", "after", "upper"}
            or type(value["version"]) is not int or value["version"] != 1
            or value["kind"] != kind
            or count(value["after"]) is None or count(value["upper"]) is None
            or not 0 < value["after"] <= value["upper"]
            or _encode_cursor(kind, value["after"], value["upper"]) != cursor
        ):
            raise ValueError
        return value["after"], value["upper"]
    except (ValueError, TypeError, binascii.Error, ProtocolError):
        raise ObservationStoreError("invalid_observation_cursor") from None


def _page_size(item_bytes: int, item_count: int, next_cursor: str | None) -> int:
    """Include the complete envelope, cursor and default JSON separator overhead.

    ensure_ascii=True with default separators also bounds the parent's compact
    UTF-8 JSON response; no fixed guessed envelope reserve is used.
    """
    empty = {"items": [], "next_cursor": next_cursor, "billing": False}
    return len(json.dumps(empty, ensure_ascii=True).encode("utf-8")) + item_bytes + max(0, item_count - 1) * 2


class _Ownership:
    """Hold a nonblocking platform lock for this separate SQLite filename."""

    def __init__(self, path: Path) -> None:
        """Use the same OS locking convention as the plugin's other outboxes."""
        self.handle: BinaryIO | None = None
        handle = path.open("a+b")
        try:
            if os.fstat(handle.fileno()).st_size == 0:
                handle.write(b"0")
                handle.flush()
                os.fsync(handle.fileno())
            handle.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            handle.close()
            raise ObservationStoreError("observation_already_owned") from None
        self.handle = handle

    def close(self) -> None:
        """Closing the owning descriptor releases its OS lock; do not unlink it."""
        if self.handle is not None:
            self.handle.close()
            self.handle = None


class ObservationStore:
    """Synchronous serial outbox; ObservationRuntime calls it only off the event loop.

    maxbytes bounds DB/WAL/SHM plus a conservative transaction reserve. Records
    that cannot be admitted are counted only for this store instance, explicitly
    not durable losses. No unacknowledged row is automatically evicted.
    """

    def __init__(self, path: str | Path, maxbytes: int) -> None:
        """Open only the caller-owned file and refuse unknown database schemas."""
        if type(maxbytes) is not int or not 256 * 1024 <= maxbytes <= MAX_INTEGER:
            raise ObservationStoreError("invalid_observation_maxbytes")
        self.path = Path(path)
        self.maxbytes = maxbytes
        self._anchor_limit = min(MAX_LOG_ANCHOR_EPOCHS, max(1, (maxbytes - 128 * 1024) // (3 * 16 * 1024)))
        self._mutex = threading.RLock()
        self._db: sqlite3.Connection | None = None
        self._owner: _Ownership | None = None
        self._not_admitted = {"capacity": 0, "invalid": 0, "write_failed": 0}
        try:
            # Recognition must not create a lock, WAL or SHM beside an unknown file.
            if self.path.exists():
                self._recognize_existing()
            self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            self._owner = _Ownership(self.path.with_name(self.path.name + ".lock"))
            fresh = not self.path.exists()
            if not fresh:
                self._recognize_existing()
            if self._physical_bytes() > self.maxbytes:
                raise ObservationStoreError("observation_capacity")
            if fresh:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                os.close(fd)
            self._db = sqlite3.connect(self.path, timeout=5, check_same_thread=False)
            self._db.row_factory = sqlite3.Row
            db = self._connection
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if not fresh and (
                db.execute("PRAGMA application_id").fetchone()[0] != 0x4F425356
                or version not in (1, 2)
            ):
                raise ObservationStoreError("unsupported_observation_schema")
            if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise ObservationStoreError("observation_durability_unavailable")
            db.execute("PRAGMA synchronous=FULL")
            if db.execute("PRAGMA synchronous").fetchone()[0] != 2:
                raise ObservationStoreError("observation_durability_unavailable")
            db.execute("PRAGMA wal_autocheckpoint=1")
            db.execute("PRAGMA journal_size_limit=0")
            page_size = db.execute("PRAGMA page_size").fetchone()[0]
            # Reserve enough space for a full database rewrite in WAL and SHM.
            pages = (maxbytes - 128 * 1024) // (3 * page_size)
            if pages < 8 or db.execute("PRAGMA page_count").fetchone()[0] > pages:
                raise ObservationStoreError("observation_capacity")
            db.execute(f"PRAGMA max_page_count={pages}")
            if fresh or version == 1:
                with db:
                    # Keep the known-v1 migration atomic even if the process exits.
                    db.execute("BEGIN IMMEDIATE")
                    if fresh:
                        db.execute("""CREATE TABLE observations (
                            seq INTEGER PRIMARY KEY AUTOINCREMENT,
                            observation_id TEXT NOT NULL UNIQUE,
                            record_bytes BLOB NOT NULL, payload_sha256 TEXT NOT NULL,
                            state TEXT NOT NULL CHECK(state IN ('pending','retry','held','invalid')),
                            attempts INTEGER NOT NULL DEFAULT 0,
                            next_attempt REAL NOT NULL DEFAULT 0, last_error TEXT
                        )""")
                    db.execute("""CREATE TABLE log_anchors (
                        counter_epoch TEXT PRIMARY KEY, source_seq INTEGER NOT NULL,
                        record_bytes BLOB NOT NULL, payload_sha256 TEXT NOT NULL,
                        acknowledged INTEGER NOT NULL CHECK(acknowledged IN (0,1))
                    )""")
                    db.execute("PRAGMA application_id=1329746774")
                    db.execute("PRAGMA user_version=2")
            if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise ObservationStoreError("observation_integrity_failed")
            self._recover()
            self._checkpoint()
        except BaseException as exc:
            self.close()
            if isinstance(exc, (ObservationStoreError, KeyboardInterrupt, SystemExit)):
                raise
            raise ObservationStoreError("local_store_error") from None

    def _recognize_existing(self) -> None:
        """Read the checkpointed schema without changing any file or reading WAL.

        Initialization checkpoints the schema before reporting success. An empty
        or interrupted, unrecognized initialization is refused, never reclaimed.
        Valid stores are subsequently opened normally to recover their WAL.
        """
        reader: sqlite3.Connection | None = None
        try:
            reader = sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
            tables = {row[0] for row in reader.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            columns = {row[1] for row in reader.execute("PRAGMA table_info(observations)")}
            version = reader.execute("PRAGMA user_version").fetchone()[0]
            expected_tables = {"observations", "sqlite_sequence"}
            if version == 2:
                expected_tables.add("log_anchors")
                anchor_columns = {row[1] for row in reader.execute("PRAGMA table_info(log_anchors)")}
                if anchor_columns != {"counter_epoch", "source_seq", "record_bytes", "payload_sha256", "acknowledged"}:
                    raise ObservationStoreError("unsupported_observation_schema")
            if (
                reader.execute("PRAGMA application_id").fetchone()[0] != 0x4F425356
                or version not in (1, 2) or tables != expected_tables
                or columns != {"seq", "observation_id", "record_bytes", "payload_sha256", "state", "attempts", "next_attempt", "last_error"}
            ):
                raise ObservationStoreError("unsupported_observation_schema")
        except (sqlite3.Error, OSError):
            raise ObservationStoreError("unsupported_observation_schema") from None
        finally:
            if reader is not None:
                reader.close()

    @property
    def _connection(self) -> sqlite3.Connection:
        """Reject operations after close without reopening an unowned file."""
        if self._db is None:
            raise ObservationStoreError("observation_store_closed")
        return self._db

    def _checkpoint(self) -> None:
        """Keep WAL finite; no external reader may pin this private outbox."""
        if self._connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]:
            raise ObservationStoreError("observation_checkpoint_busy")

    def _physical_bytes(self) -> int:
        """Inspect only this store's explicit DB and sidecar filenames."""
        total = 0
        for suffix in ("", "-wal", "-shm", ".lock"):
            try:
                total += self.path.with_name(self.path.name + suffix).stat().st_size
            except FileNotFoundError:
                pass
        return total

    def _record(self, row: sqlite3.Row) -> dict[str, Any]:
        """Validate identities and frozen bytes before any local or remote exposure."""
        record = restore_observation(row["record_bytes"], row["payload_sha256"])
        if record["observation_id"] != row["observation_id"]:
            raise ProtocolError("observation_identity_mismatch")
        return record

    def _remember_log(self, record: dict[str, Any], raw: bytes, digest: str, seq: int) -> None:
        """Remember only the last accepted sample per bounded epoch, in the caller's transaction."""
        if record["kind"] != "log_counts":
            return
        epoch = record["data"]["counter_epoch"]
        db = self._connection
        current = db.execute(
            "SELECT source_seq FROM log_anchors WHERE counter_epoch=?", (epoch,),
        ).fetchone()
        if current is not None and current[0] >= seq:
            return
        cutoff = db.execute(
            "SELECT source_seq FROM log_anchors ORDER BY source_seq DESC LIMIT 1 OFFSET ?",
            (self._anchor_limit - 1,),
        ).fetchone()
        if current is None and cutoff is not None and seq <= cutoff[0]:
            # Recovering an evicted old pending row must not displace newer ACK evidence.
            return
        db.execute(
            """DELETE FROM log_anchors WHERE counter_epoch IN (
                SELECT counter_epoch FROM log_anchors WHERE counter_epoch!=?
                ORDER BY source_seq DESC LIMIT -1 OFFSET ?
            )""", (epoch, self._anchor_limit - 1),
        )
        db.execute(
            """INSERT INTO log_anchors(counter_epoch,source_seq,record_bytes,payload_sha256,acknowledged)
               VALUES(?,?,?,?,0) ON CONFLICT(counter_epoch) DO UPDATE SET
               source_seq=excluded.source_seq,record_bytes=excluded.record_bytes,
               payload_sha256=excluded.payload_sha256,acknowledged=0
               WHERE excluded.source_seq>log_anchors.source_seq""",
            (epoch, seq, raw, digest),
        )

    def _duplicate_log(self, record: dict[str, Any]) -> dict[str, Any] | None:
        """Reuse complete first-committed bytes, including after ACK and restart."""
        if record["kind"] != "log_counts":
            return None
        epoch = record["data"]["counter_epoch"]
        db = self._connection
        anchor = db.execute("SELECT * FROM log_anchors WHERE counter_epoch=?", (epoch,)).fetchone()
        if anchor is None:
            return None
        frozen = restore_observation(anchor["record_bytes"], anchor["payload_sha256"])
        if (
            frozen["kind"] != "log_counts" or frozen["data"]["counter_epoch"] != epoch
            or type(anchor["acknowledged"]) is not int or anchor["acknowledged"] not in (0, 1)
            or count(anchor["source_seq"]) is None or anchor["source_seq"] < 1
        ):
            raise ProtocolError("invalid_log_anchor")
        if canonical_bytes(frozen["data"]) != canonical_bytes(record["data"]):
            return None
        state = "already_stored"
        if not anchor["acknowledged"]:
            pending = db.execute("SELECT * FROM observations WHERE seq=?", (anchor["source_seq"],)).fetchone()
            if pending is None or pending["state"] == "invalid" or pending["record_bytes"] != anchor["record_bytes"]:
                raise ProtocolError("invalid_log_anchor")
            self._record(pending)
            state = pending["state"]
        return {
            "admitted": True, "durable": True, "duplicate": True,
            "observation_id": frozen["observation_id"],
            "payload_sha256": anchor["payload_sha256"], "status": state,
        }

    def _recover(self) -> None:
        """Scan only this bounded table; preserve corrupted rows as invalid evidence."""
        db = self._connection
        with db:
            for row in db.execute("SELECT * FROM observations"):
                try:
                    record = self._record(row)
                    if type(row["attempts"]) is not int or not 0 <= row["attempts"] <= MAX_INTEGER:
                        raise ProtocolError("invalid_observation_attempts")
                    if not math.isfinite(row["next_attempt"]) or row["next_attempt"] < 0:
                        raise ProtocolError("invalid_observation_retry")
                    self._remember_log(record, row["record_bytes"], row["payload_sha256"], row["seq"])
                except (ProtocolError, TypeError, ValueError):
                    db.execute("UPDATE observations SET state='invalid',last_error='invalid_observation' WHERE seq=?", (row["seq"],))

    def admit(self, record: dict[str, Any]) -> dict[str, Any]:
        """Commit the frozen record or report not-admitted; never claim RAM is durable."""
        with self._mutex:
            try:
                raw, digest, _ = freeze_observation(record)
            except ProtocolError:
                self._not_admitted["invalid"] += 1
                return {"admitted": False, "durable": False, "reason": "invalid_observation"}
            try:
                for anchor in self._connection.execute(
                    """SELECT record_bytes,payload_sha256 FROM log_anchors WHERE
                       CASE WHEN json_valid(record_bytes) THEN
                       json_extract(record_bytes, '$.observation_id')=? ELSE 0 END""",
                    (record["observation_id"],),
                ):
                    if anchor["record_bytes"] != raw or anchor["payload_sha256"] != digest:
                        raise ProtocolError("observation_identity_mismatch")
                existing = self._connection.execute(
                    "SELECT * FROM observations WHERE observation_id=?", (record["observation_id"],),
                ).fetchone()
                if existing is not None:
                    frozen = self._record(existing)
                    if existing["state"] == "invalid" or raw != existing["record_bytes"]:
                        self._not_admitted["invalid"] += 1
                        return {"admitted": False, "durable": False, "reason": "invalid_observation"}
                    # Keep the first committed timestamp/hash and any Retry-After unchanged.
                    return {
                        "admitted": True, "durable": True, "duplicate": True,
                        "observation_id": frozen["observation_id"],
                        "payload_sha256": existing["payload_sha256"], "status": existing["state"],
                    }
                duplicate = self._duplicate_log(record)
                if duplicate is not None:
                    return duplicate
                self._checkpoint()
                # Log anchors are admitted atomically and count against the same budget.
                record_bytes = len(raw) * (2 if record["kind"] == "log_counts" else 1)
                if self._physical_bytes() + 3 * (record_bytes + 8192) + 65536 > self.maxbytes:
                    self._not_admitted["capacity"] += 1
                    return {"admitted": False, "durable": False, "reason": "observation_capacity"}
                with self._connection:
                    inserted = self._connection.execute(
                        "INSERT INTO observations(observation_id,record_bytes,payload_sha256,state) VALUES(?,?,?,'pending')",
                        (record["observation_id"], raw, digest),
                    )
                    assert inserted.lastrowid is not None
                    self._remember_log(record, raw, digest, inserted.lastrowid)
            except ProtocolError:
                self._not_admitted["invalid"] += 1
                return {"admitted": False, "durable": False, "reason": "invalid_observation"}
            except sqlite3.Error as exc:
                key = "capacity" if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL else "write_failed"
                self._not_admitted[key] += 1
                return {"admitted": False, "durable": False, "reason": "observation_capacity" if key == "capacity" else "local_store_error"}
            except (OSError, ObservationStoreError):
                self._not_admitted["write_failed"] += 1
                return {"admitted": False, "durable": False, "reason": "local_store_error"}
            return {"admitted": True, "durable": True, "observation_id": record["observation_id"], "payload_sha256": digest, "status": "pending"}

    def next_due(self, now: float) -> dict[str, Any] | None:
        """Return at most one validated frozen POST body, without holding a network lock."""
        with self._mutex:
            db = self._connection
            while True:
                row = db.execute("SELECT * FROM observations WHERE state IN ('pending','retry') AND next_attempt<=? ORDER BY seq LIMIT 1", (now,)).fetchone()
                if row is None:
                    return None
                try:
                    record = self._record(row)
                except ProtocolError:
                    with db:
                        db.execute("UPDATE observations SET state='invalid',last_error='invalid_observation' WHERE seq=?", (row["seq"],))
                    continue
                return {
                    "observation_id": row["observation_id"], "payload_sha256": row["payload_sha256"],
                    "body": freeze_observation(record)[2], "attempts": row["attempts"],
                }

    def acknowledge(self, observation_id: str, digest: str, status: int, receipt: Any) -> bool:
        """Reclaim only a validated ACK matching the still-frozen durable row."""
        if not validate_receipt(status, receipt, observation_id, digest):
            return False
        with self._mutex:
            db = self._connection
            with db:
                row = db.execute("SELECT * FROM observations WHERE observation_id=?", (observation_id,)).fetchone()
                if row is None or row["payload_sha256"] != digest or row["state"] == "invalid":
                    return False
                self._record(row)
                db.execute(
                    "UPDATE log_anchors SET acknowledged=1 WHERE source_seq=? AND payload_sha256=?",
                    (row["seq"], digest),
                )
                db.execute("DELETE FROM observations WHERE observation_id=?", (observation_id,))
            self._checkpoint()
            return True

    def failed(self, observation_id: str, code: str, next_attempt: float, *, held: bool = False) -> None:
        """Persist retry scheduling or held state without altering bytes or identity."""
        if type(next_attempt) not in (int, float) or not math.isfinite(next_attempt) or not 0 <= next_attempt <= MAX_INTEGER:
            raise ObservationStoreError("invalid_observation_retry")
        with self._mutex:
            self._checkpoint()
            with self._connection:
                self._connection.execute(
                    "UPDATE observations SET state=?,attempts=MIN(attempts+1,?),next_attempt=?,last_error=? WHERE observation_id=? AND state!='invalid'",
                    ("held" if held else "retry", MAX_INTEGER, next_attempt, safe_code(code), observation_id),
                )

    def retry(self, observation_id: str | None = None) -> int:
        """Release held records explicitly, but never bypass a stored Retry-After."""
        with self._mutex:
            query = "UPDATE observations SET state='pending',last_error=NULL WHERE state IN ('held','retry')"
            args: tuple[str, ...] = ()
            if observation_id is not None:
                query += " AND observation_id=?"
                args = (observation_id,)
            self._checkpoint()
            with self._connection:
                return self._connection.execute(query, args).rowcount

    def status(self) -> dict[str, Any]:
        """Report durable state separately from instance-local admission failures."""
        with self._mutex:
            counts = {key: 0 for key in ("pending", "retry", "held", "invalid")}
            for row in self._connection.execute("SELECT state,COUNT(*) FROM observations GROUP BY state"):
                counts[row[0]] = row[1]
            logical = self._connection.execute("SELECT COALESCE(SUM(length(record_bytes)),0) FROM observations").fetchone()[0]
            anchors = self._connection.execute(
                "SELECT COUNT(*),COALESCE(SUM(acknowledged),0),COALESCE(SUM(length(record_bytes)),0) FROM log_anchors",
            ).fetchone()
            logical += anchors[2]
            return {
                **counts, "durable_records": sum(counts.values()), "logical_bytes": logical,
                "physical_bytes": self._physical_bytes(), "maxbytes": self.maxbytes,
                "not_admitted": dict(self._not_admitted), "not_admitted_scope": "store_instance",
                "capacity_dropped_durable": 0, "billing": False,
                "log_dedup_epochs": anchors[0], "log_dedup_acknowledged": anchors[1],
                "log_dedup_epoch_limit": self._anchor_limit,
            }

    def list_observations(
        self, limit: int = 20, cursor: str | None = None, kind: str | None = None,
    ) -> dict[str, Any]:
        """Bound a traversal to its initial upper sequence and exact kind filter."""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ObservationStoreError("invalid_observation_limit")
        if kind is not None and (type(kind) is not str or kind not in KINDS):
            raise ObservationStoreError("invalid_observation_kind")
        position = _decode_cursor(cursor, kind) if cursor is not None else None
        with self._mutex:
            db = self._connection
            start, upper = position if position is not None else (
                0, db.execute("SELECT COALESCE(MAX(seq),0) FROM observations").fetchone()[0],
            )
            query = "SELECT * FROM observations WHERE seq>? AND seq<=?"
            args: list[Any] = [start, upper]
            if kind is not None:
                # CASE avoids calling JSON extraction on corrupt local blobs.
                query += " AND CASE WHEN json_valid(record_bytes) THEN json_extract(record_bytes, '$.kind')=? ELSE 0 END"
                args.append(kind)
            query += " ORDER BY seq LIMIT ?"
            args.append(limit + 1)
            rows = db.execute(query, args)
            items: list[dict[str, Any]] = []
            used, last, more = 0, start, False
            row = rows.fetchone()
            while row is not None:
                if len(items) == limit:
                    more = True
                    break
                next_row = rows.fetchone()
                item_cursor = _encode_cursor(kind, row["seq"], upper)
                item: dict[str, Any] = {
                    "cursor": item_cursor, "status": row["state"],
                    "attempts": count(row["attempts"]),
                    "last_error": safe_code(row["last_error"]) if row["last_error"] else None,
                }
                try:
                    record = self._record(row)
                    item.update(observation=record, payload_sha256=row["payload_sha256"])
                except ProtocolError:
                    item.update(status="invalid", last_error="invalid_observation")
                size = len(json.dumps(item, ensure_ascii=True).encode("utf-8"))
                next_cursor = item_cursor if next_row is not None else None
                if _page_size(used + size, len(items) + 1, next_cursor) > PAGE_BYTES:
                    if not items:
                        raise ObservationStoreError("observation_page_capacity")
                    more = True
                    break
                items.append(item)
                used += size
                last = row["seq"]
                row = next_row
            next_cursor = _encode_cursor(kind, last, upper) if more else None
            return {"items": items, "next_cursor": next_cursor, "billing": False}

    def close(self) -> None:
        """Close SQLite before releasing ownership, including failed initialization."""
        with self._mutex:
            try:
                if self._db is not None:
                    self._db.close()
                    self._db = None
                # A failed SQLite close must retain the owner for a later retry.
                if self._owner is not None:
                    self._owner.close()
                    self._owner = None
            except (sqlite3.Error, OSError):
                raise ObservationStoreError("local_store_error") from None
