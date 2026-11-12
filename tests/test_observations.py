"""Independent non-billing observations: projection, durability and lifecycle regressions."""
from __future__ import annotations

import asyncio
import base64
import json
import sqlite3
import threading
from pathlib import Path
from typing import Any, Awaitable, Callable

import pytest

from src.kernel.concurrency import get_task_manager
from src.kernel.event import EventDecision
from telemetry_exporter.log_counter import LogLevelCounter
from telemetry_exporter.observation_codec import (
    LOG_LEVELS, MAX_REQUEST_BYTES, USAGE_FIELDS, freeze_observation,
    make_observation, validate_observation, validate_receipt,
)
from telemetry_exporter.observation_store import ObservationStore, ObservationStoreError
from telemetry_exporter.observations import ObservationRuntime, _Serial
from telemetry_exporter.v2_codec import PROTOCOL, ProtocolError, canonical_bytes, sha256_bytes
from telemetry_exporter.v2_transport import DeliveryError


class Poison:
    """Fail if telemetry inspects, stringifies or copies private event content."""

    def __str__(self) -> str:
        """Never stringify private content."""
        raise AssertionError("secret accessed")

    def __deepcopy__(self, memo: dict) -> Any:
        """Never copy arbitrary event content."""
        raise AssertionError("secret copied")

    def __iter__(self) -> Any:
        """Never traverse private content."""
        raise AssertionError("secret traversed")

    def __eq__(self, other: object) -> bool:
        """Unknown objects must not be compared or coerced."""
        raise AssertionError("secret compared")


class GuardedDict(dict):
    """Even dict subclasses cannot induce telemetry to enumerate secret slots."""

    def get(self, key: str, default: Any = None) -> Any:
        """Projection must use explicit base-dict slot access."""
        raise AssertionError("custom accessor invoked")

    def items(self) -> Any:
        """Whole-object traversal is forbidden."""
        raise AssertionError("items inspected")

    def __iter__(self) -> Any:
        """Whole-object traversal is forbidden."""
        raise AssertionError("dict inspected")


class Events:
    """Isolated event API, without patching or broadcasting to the live core."""

    EventDecision = EventDecision

    def __init__(self) -> None:
        """Track isolated registrations and callbacks."""
        self.handlers: dict[str, tuple[list[str], Callable]] = {}
        self.created = 0
        self.fail_subscribe = False
        self.fail_unsubscribe = False

    async def create_temporary_handler(self, names: list[str], callback: Callable, priority: int = 0) -> str:
        """Mimic public temporary-handler registration."""
        if self.fail_subscribe:
            raise RuntimeError("SECRET registration error")
        self.created += 1
        identity = str(self.created)
        self.handlers[identity] = (names, callback)
        return identity

    async def unregister_temporary_handler(self, identity: str) -> bool:
        """Remove exactly one isolated handler."""
        if self.fail_unsubscribe:
            raise RuntimeError("SECRET unsubscribe error")
        return self.handlers.pop(identity, None) is not None

    async def publish_event(self, name: str, params: dict[str, Any]) -> dict[str, Any]:
        """Assert event decision and identity preservation at the API boundary."""
        for names, callback in list(self.handlers.values()):
            if name in names:
                decision, result = await callback(name, params)
                assert decision is EventDecision.PASS
                assert result is params
        return params


def task(operation: Awaitable[Any]) -> asyncio.Task[Any]:
    """Use the real TaskManager, including for controlled test cancellation."""
    return get_task_manager().create_task(operation, name="observation_test", daemon=True).task


def receipt(body: bytes, **changes: Any) -> tuple[int, dict[str, Any]]:
    """Make a matching durable receipt, optionally corrupting one field."""
    envelope = json.loads(body)
    return 201, {
        "protocol": PROTOCOL, "observation_id": envelope["observation"]["observation_id"],
        "payload_sha256": envelope["payload_sha256"], "status": "stored", "billing": False,
        **changes,
    }


def runtime(tmp_path: Path, **kwargs: Any) -> ObservationRuntime:
    """Create an isolated lane with a deterministic clock and no automatic network."""
    return ObservationRuntime(
        tmp_path / "observations.sqlite3", 16 * 1024**2, now=lambda: 1000.5,
        event_api=kwargs.pop("event_api", Events()), interval_seconds=3600, **kwargs,
    )


@pytest.mark.parametrize("kind", ["llm_before", "llm_after", "llm_failed"])
def test_secret_poison_is_never_accessed(kind: str) -> None:
    """Whitelist projection never deep-copies or accesses non-whitelisted secrets."""
    poison = Poison()
    params = GuardedDict(
        request_name="safe\nname", model_identifier="full-model", stream=True,
        usage=GuardedDict(prompt_tokens=0, reasoning_tokens=2, secret=poison),
        latency=1.25, retry_count=0, error_type="TimeoutError",
        message=poison, reasoning_content=poison, reasoning_parts=poison,
        error=poison, error_message=poison, payloads=poison, tools=poison,
        meta_data=poison, base_url=poison,
    )
    record = make_observation(kind, params, 1000)
    assert record["data"]["request_name"] == r"safe\u000aname"
    raw, digest, body = freeze_observation(record)
    assert sha256_bytes(raw) == digest
    assert set(json.loads(body)) == {"protocol", "observation", "payload_sha256"}
    assert b"SECRET" not in body
    assert dict.get(params, "message") is poison
    assert dict.get(params, "stream") is True


@pytest.mark.parametrize("stream,success,finality", [
    (True, None, "not_terminal"), (False, True, "nonstream_terminal"),
    (None, None, "unknown"), ("false", None, "unknown"), (Poison(), None, "unknown"),
])
def test_after_stream_semantics(stream: Any, success: bool | None, finality: str) -> None:
    """A stream-open event is not proof of successful completion."""
    data = make_observation("llm_after", {"stream": stream}, 1000)["data"]
    assert data["success"] is success
    assert data["finality"] == finality


def test_before_is_all_unknown_and_failed_source_reported() -> None:
    """Do not invent before usage or treat failed as an authoritative stream terminal."""
    params = {"stream": True, "success": True, "latency": 1, "retry_count": 9,
              "error_type": "Oops", "usage": {key: 9 for key in USAGE_FIELDS}}
    before = make_observation("llm_before", params, 0)["data"]
    for key in ("success", "latency_ms", "retry_count", "error_type"):
        assert before[key] is None
    assert all(value is None for value in before["usage"].values())
    failed = make_observation("llm_failed", params, 0)["data"]
    assert failed["success"] is False
    assert failed["finality"] == "source_reported"


@pytest.mark.parametrize("value", [True, -1, 1.0, 1.5, "1", float("nan"), float("inf"), 2**53, Poison()])
def test_bad_usage_stays_unknown(value: Any) -> None:
    """Invalid values never become fabricated zeros, including integral floats."""
    data = make_observation("llm_after", {"usage": {"prompt_tokens": value}}, 1000)["data"]
    assert data["usage"]["prompt_tokens"] is None
    assert data["usage"]["completion_tokens"] is None


def test_zero_and_reasoning_fields_are_preserved() -> None:
    """Reported zero differs from missing, and reasoning inclusion is not inferred."""
    data = make_observation("llm_after", {"usage": {
        "prompt_tokens": 0, "reasoning_tokens": 5, "completion_includes_reasoning": False,
    }}, 0)["data"]["usage"]
    assert data["prompt_tokens"] == 0
    assert data["reasoning_tokens"] == 5
    assert data["completion_includes_reasoning"] is False
    assert data["total_tokens"] is None


def test_long_model_is_original_not_truncated_or_hashed() -> None:
    """Model IDs retain the exact allowed 65536-character identity."""
    model = "😀" * 65536
    record = make_observation("llm_after", {"model_identifier": model}, 0)
    assert record["data"]["model_id"] == model
    assert len(freeze_observation(record)[2]) <= MAX_REQUEST_BYTES
    with pytest.raises(ProtocolError):
        make_observation("llm_after", {"model_identifier": model + "x"}, 0)


def test_request_name_and_error_are_safely_projected() -> None:
    """Request controls use the existing lowercase escape/256-unit convention."""
    params = {"request_name": "x" * 252 + "\n", "error_type": "SECRET/path"}
    data = make_observation("llm_failed", params, 0)["data"]
    assert data["request_name"] == "x" * 252
    assert data["error_type"] is None
    assert make_observation("llm_before", {"request_name": Poison()}, 0)["data"]["request_name"] is None


def test_log_projection_fixed_shape_and_decimal_identity() -> None:
    """Only named counter fields and seven fixed buckets enter log observations."""
    counter = LogLevelCounter()
    counter.record("ERROR", at=1.25)
    snapshot = counter.snapshot()
    snapshot["secret"] = Poison()
    snapshot["by_level"]["SECRET"] = Poison()
    data = make_observation("log_counts", snapshot, 0)["data"]
    assert data["counter_epoch"] == snapshot["counter_epoch"]
    assert data["last_event_at"] == "1.25"
    assert set(data["by_level"]) == set(LOG_LEVELS)
    assert data["by_level"]["ERROR"] == 1
    assert data["by_level"]["TRACE"] is None
    snapshot["total"] = -1
    with pytest.raises(ProtocolError):
        make_observation("log_counts", snapshot, 0)


@pytest.mark.parametrize("status,change", [
    (202, {}), (204, {}), (True, {}), (200, {"billing": True}), (200, {"billing": 0}),
    (200, {"payload_sha256": "0" * 64}), (200, {"observation_id": "other"}),
    (200, {"protocol": "v1"}), (200, {"status": "pending"}), (200, {"extra": "SECRET"}),
])
def test_ack_requires_every_identity_and_exact_shape(status: int, change: dict) -> None:
    """No partial, early, billable or mismatching ACK can reclaim evidence."""
    record = make_observation("llm_before", {}, 0)
    _, digest, body = freeze_observation(record)
    _, ack = receipt(body, **change)
    assert not validate_receipt(status, ack, record["observation_id"], digest)


def test_store_restart_keeps_frozen_identity(tmp_path: Path) -> None:
    """A locally admitted record survives an offline restart unchanged."""
    path = tmp_path / "observations.sqlite3"
    record = make_observation("llm_before", {}, 1000)
    store = ObservationStore(path, 4 * 1024**2)
    assert store.admit(record)["durable"] is True
    before = store.next_due(1)
    assert store._connection.execute("PRAGMA synchronous").fetchone()[0] == 2
    assert store._connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    with pytest.raises(ObservationStoreError, match="already_owned"):
        ObservationStore(path, 4 * 1024**2)
    store.close()
    recovered = ObservationStore(path, 4 * 1024**2)
    assert recovered.next_due(1) == before
    recovered.close()


def test_store_capacity_does_not_claim_durable_or_evict(tmp_path: Path) -> None:
    """Full capacity rejects future events explicitly and retains prior evidence."""
    store = ObservationStore(tmp_path / "limited.sqlite3", 256 * 1024)
    try:
        count = 0
        for _ in range(300):
            result = store.admit(make_observation("llm_before", {}, 0))
            if not result["admitted"]:
                assert result == {"admitted": False, "durable": False, "reason": "observation_capacity"}
                break
            count += 1
        else:
            pytest.fail("capacity never enforced")
        assert 0 < count == store.status()["durable_records"]
        assert store.status()["not_admitted"]["capacity"] == 1
        assert store.status()["capacity_dropped_durable"] == 0
        assert store.status()["physical_bytes"] <= store.maxbytes
    finally:
        store.close()


def test_failed_and_mismatched_ack_retain_row(tmp_path: Path) -> None:
    """Both retries and held records survive restarts until a verified ACK."""
    path = tmp_path / "outbox.sqlite3"
    store = ObservationStore(path, 4 * 1024**2)
    record = make_observation("llm_after", {}, 0)
    store.admit(record)
    item = store.next_due(0)
    assert item is not None
    code, bad = receipt(item["body"], payload_sha256="0" * 64)
    assert not store.acknowledge(item["observation_id"], item["payload_sha256"], code, bad)
    store.failed(item["observation_id"], "SECRET raw HTTP", 100, held=True)
    store.close()
    store = ObservationStore(path, 4 * 1024**2)
    try:
        assert store.status()["held"] == 1
        assert store.next_due(100) is None
        assert store.retry() == 1
        assert store.next_due(99) is None
        item2 = store.next_due(100)
        assert item2["body"] == item["body"]
        status, ack = receipt(item["body"])
        assert store.acknowledge(item["observation_id"], item["payload_sha256"], status, ack)
        assert store.status()["durable_records"] == 0
    finally:
        store.close()


def test_corrupted_row_is_invalid_not_deleted_or_exposed(tmp_path: Path) -> None:
    """A corrupted persisted blob becomes held evidence, never rendered as raw JSON."""
    path = tmp_path / "outbox.sqlite3"
    store = ObservationStore(path, 4 * 1024**2)
    store.admit(make_observation("llm_before", {}, 0))
    store.close()
    with sqlite3.connect(path) as db:
        db.execute("UPDATE observations SET record_bytes=?", (b'{"secret":"SECRET"}',))
    store = ObservationStore(path, 4 * 1024**2)
    try:
        assert store.status()["invalid"] == 1
        assert store.next_due(0) is None
        page = store.list_observations()
        assert page["items"][0]["status"] == "invalid"
        assert b"SECRET" not in canonical_bytes(page)
        assert store.retry() == 0
    finally:
        store.close()


def test_local_write_failure_never_claims_durable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A controlled plugin-local disk failure cannot turn into false admission."""
    store = ObservationStore(tmp_path / "outbox.sqlite3", 4 * 1024**2)

    def fail() -> None:
        """Inject only this plugin's local operation, not the running core."""
        raise OSError("SECRET path")

    monkeypatch.setattr(store, "_checkpoint", fail)
    try:
        result = store.admit(make_observation("llm_before", {}, 0))
        assert result == {"admitted": False, "durable": False, "reason": "local_store_error"}
        assert store.status()["durable_records"] == 0
        assert store.status()["not_admitted"]["write_failed"] == 1
    finally:
        store.close()


def test_pagination_and_response_bytes_are_bounded(tmp_path: Path) -> None:
    """High-Unicode model IDs cannot produce an unlimited admin response."""
    store = ObservationStore(tmp_path / "outbox.sqlite3", 64 * 1024**2)
    try:
        for _ in range(9):
            assert store.admit(make_observation("llm_before", {"model_identifier": "😀" * 65536}, 0))["admitted"]
        page = store.list_observations(100)
        assert 1 < len(page["items"]) < 9
        assert len(canonical_bytes(page)) <= 4 * 1024**2
        rest = store.list_observations(100, page["next_cursor"])
        assert len(rest["items"]) + len(page["items"]) == 9
        assert rest["next_cursor"] is None
        for bad in (0, 101, True):
            with pytest.raises(ObservationStoreError):
                store.list_observations(bad)
        with pytest.raises(ObservationStoreError):
            store.list_observations(cursor="SECRET")
    finally:
        store.close()


async def test_event_params_unchanged_and_subscription_reload_idempotent(tmp_path: Path) -> None:
    """Only a single live generation captures events, even after bus rebuilds."""
    api = Events()
    lane = runtime(tmp_path, event_api=api)
    try:
        assert await lane.start()
        assert await lane.start()
        assert api.created == 1
        params = {"request_name": "test", "stream": True, "message": Poison()}
        secret = params["message"]
        await api.publish_event("after_llm_request", params)
        assert params["message"] is secret and params["stream"] is True
        assert lane.status()["pending"] == 1
        api.handlers.clear()
        assert await lane.ensure_active()
        assert api.created == 2
        await api.publish_event("after_llm_request", params)
        page = await lane.list_observations()
        assert len(page["items"]) == 2
        assert all(item["observation"]["data"]["success"] is None for item in page["items"])
    finally:
        await lane.stop()
    assert not api.handlers


async def test_unsupported_offline_restart_then_verified_delivery(tmp_path: Path) -> None:
    """Capability false retains locally; restart sends the very same frozen payload."""
    sent: list[bytes] = []
    enabled = False

    async def send(envelope: dict[str, Any]) -> dict[str, Any]:
        """An isolated validated transport returns only 200/201 receipts."""
        body = canonical_bytes(envelope)
        sent.append(body)
        return receipt(body)[1]

    lane = runtime(tmp_path, sender=send, can_send=lambda: enabled)
    await lane.start()
    accepted = await lane.capture_event("llm_after", {"stream": False})
    assert accepted["durable"]
    assert not await lane.deliver_once()
    page = await lane.list_observations()
    original = page["items"][0]["observation"]
    await lane.stop()
    lane = runtime(tmp_path, sender=send, can_send=lambda: enabled)
    try:
        await lane.start()
        assert lane.status()["pending"] == 1
        enabled = True
        assert await lane.deliver_once()
        assert json.loads(sent[0])["observation"] == original
        assert lane.status()["durable_records"] == 0
    finally:
        await lane.stop()


async def test_retry_after_and_hash_mismatch_do_not_ack(tmp_path: Path) -> None:
    """Network retries retain immutable identity and respect server Retry-After."""
    clock = [1000.0]
    attempts = 0
    enabled = False

    async def send(envelope: dict[str, Any]) -> dict[str, Any]:
        """Fail transiently, then give a wrong hash, then a matching receipt."""
        body = canonical_bytes(envelope)
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise DeliveryError("http_429", retry_after_seconds=90)
        return receipt(body, **({"payload_sha256": "0" * 64} if attempts == 2 else {}))[1]

    lane = ObservationRuntime(tmp_path / "outbox.sqlite3", 4 * 1024**2, now=lambda: clock[0], sender=send, can_send=lambda: enabled, event_api=Events(), interval_seconds=3600)
    try:
        await lane.start()
        await lane.capture_event("llm_before", {})
        enabled = True
        assert not await lane.deliver_once()
        assert lane.status()["retry"] == 1
        clock[0] = 1089
        assert not await lane.deliver_once()
        assert attempts == 1
        clock[0] = 1090
        assert not await lane.deliver_once()
        assert lane.status()["last_error"] == "receipt_mismatch"
        clock[0] = 1200
        assert await lane.deliver_once()
    finally:
        await lane.stop()


async def test_serial_cancellation_waits_for_underlying_transaction() -> None:
    """Repeated cancellation cannot release executor ownership during a transaction."""
    worker = _Serial()
    entered, release = threading.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    ready = asyncio.Event()

    def block() -> int:
        """Hold the worker thread until the test explicitly releases it."""
        entered.set()
        loop.call_soon_threadsafe(ready.set)
        assert release.wait(5)
        return 42

    operation = task(worker.run(block))
    await ready.wait()
    operation.cancel()
    await asyncio.sleep(0)
    operation.cancel()
    await asyncio.sleep(0)
    assert entered.is_set() and not operation.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await operation
    assert await worker.run(lambda: 43) == 43
    await worker.close()


async def test_subscription_failure_is_explicit_and_local_capture_remains(tmp_path: Path) -> None:
    """Unavailable subscription is not reported healthy, and manual capture is durable."""
    api = Events()
    api.fail_subscribe = True
    lane = runtime(tmp_path, event_api=api)
    try:
        assert not await lane.start()
        assert not lane.status()["subscription_healthy"]
        assert "SECRET" not in json.dumps(lane.status())
        assert (await lane.capture_event("llm_before", {}))["durable"]
        api.fail_subscribe = False
        assert await lane.ensure_active()
    finally:
        await lane.stop()


async def test_stop_cancellation_releases_owner_after_inflight_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Shutdown waits accepted writes before close, including repeated caller cancel."""
    lane = runtime(tmp_path)
    await lane.start()
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    assert lane._store is not None
    original = lane._store.admit

    def slow(record: dict[str, Any]) -> dict[str, Any]:
        """Delay a plugin-local transaction, not core behavior."""
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(5)
        return original(record)

    monkeypatch.setattr(lane._store, "admit", slow)
    capturing = task(lane.capture_event("llm_before", {}))
    await entered.wait()
    stopping = task(lane.stop())
    await asyncio.sleep(0)
    stopping.cancel()
    await asyncio.sleep(0)
    stopping.cancel()
    release.set()
    assert (await capturing)["durable"]
    with pytest.raises(asyncio.CancelledError):
        await stopping
    store = ObservationStore(tmp_path / "observations.sqlite3", 16 * 1024**2)
    assert store.status()["pending"] == 1
    store.close()


def test_validation_rejects_extra_data_and_bad_decimal() -> None:
    """Frozen rows remain strict even if callers bypass the projection factory."""
    record = make_observation("llm_before", {}, 0)
    record["data"]["message"] = "SECRET"
    with pytest.raises(ProtocolError):
        validate_observation(record)
    record = make_observation("log_counts", LogLevelCounter().snapshot(), 0)
    record["data"]["counter_started_at"] = "1x25"
    with pytest.raises(ProtocolError):
        validate_observation(record)


@pytest.mark.parametrize("empty", [True, False])
def test_unknown_database_is_refused_without_any_file_change(tmp_path: Path, empty: bool) -> None:
    """Unknown source-like or empty files are recognized read-only, not initialized."""
    path = tmp_path / "not_our_database.sqlite3"
    if empty:
        path.write_bytes(b"")
    else:
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE source_private(value TEXT)")
            db.execute("INSERT INTO source_private VALUES('SECRET')")
    before = path.read_bytes()
    with pytest.raises(ObservationStoreError, match="unsupported_observation_schema"):
        ObservationStore(path, 4 * 1024**2)
    assert path.read_bytes() == before
    assert {item.name for item in tmp_path.iterdir()} == {path.name}


def test_real_sqlite_write_failure_does_not_admit(tmp_path: Path) -> None:
    """SQLite's actual read-only failure path cannot produce a durable admission."""
    store = ObservationStore(tmp_path / "outbox.sqlite3", 4 * 1024**2)
    try:
        store._connection.execute("PRAGMA query_only=ON")
        result = store.admit(make_observation("llm_before", {}, 0))
        assert not result["admitted"] and not result["durable"]
        assert result["reason"] == "local_store_error"
        assert store.status()["durable_records"] == 0
    finally:
        store.close()


def test_full_store_keeps_settlement_reserve(tmp_path: Path) -> None:
    """Capacity rejection cannot consume the reserved retry/ACK transaction space."""
    store = ObservationStore(tmp_path / "limited.sqlite3", 256 * 1024)
    try:
        for _ in range(300):
            if not store.admit(make_observation("llm_before", {}, 0))["admitted"]:
                break
        else:
            pytest.fail("store did not fill")
        count = store.status()["durable_records"]
        item = store.next_due(0)
        assert item is not None
        store.failed(item["observation_id"], "http_429", 30, held=True)
        assert store.status()["held"] == 1
        assert store.retry(item["observation_id"]) == 1
        status, ack = receipt(item["body"])
        assert store.acknowledge(item["observation_id"], item["payload_sha256"], status, ack)
        assert store.status()["durable_records"] == count - 1
        assert store.status()["physical_bytes"] <= store.maxbytes
    finally:
        store.close()


async def test_kind_filter_keyset_pagination(tmp_path: Path) -> None:
    """The parent admin API can paginate one exact observation kind safely."""
    lane = runtime(tmp_path)
    try:
        await lane.start()
        for _ in range(3):
            await lane.capture_event("llm_before", {})
            await lane.capture_event("llm_after", {"stream": True})
        first = await lane.list_observations(limit=2, kind="llm_after")
        assert len(first["items"]) == 2 and first["next_cursor"] is not None
        second = await lane.list_observations(limit=2, cursor=first["next_cursor"], kind="llm_after")
        assert len(second["items"]) == 1 and second["next_cursor"] is None
        assert all(item["observation"]["kind"] == "llm_after" for item in first["items"] + second["items"])
        with pytest.raises(ObservationStoreError, match="invalid_observation_kind"):
            await lane.list_observations(kind="SECRET")
    finally:
        await lane.stop()


async def test_status_read_failure_cannot_relabel_committed_record(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A metadata failure after commit is not an admission failure or a lost sample."""
    lane = runtime(tmp_path)
    await lane.start()
    assert lane._store is not None
    original = lane._store.status

    def fail_status() -> dict[str, Any]:
        """Inject an isolated metadata read error."""
        raise sqlite3.OperationalError("SECRET status path")

    monkeypatch.setattr(lane._store, "status", fail_status)
    result = await lane.capture_event("llm_before", {})
    assert result["admitted"] and result["durable"]
    assert lane.status()["capture_not_admitted"]["write_failed"] == 0
    assert not lane.status()["status_current"]
    monkeypatch.setattr(lane._store, "status", original)
    assert len((await lane.list_observations())["items"]) == 1
    await lane.stop()


async def test_close_failure_retains_runtime_and_owner_for_retry(tmp_path: Path) -> None:
    """A failed SQLite close cannot surrender the lock or discard retryable handles."""
    lane = runtime(tmp_path)
    await lane.start()
    await lane.capture_event("llm_before", {})
    assert lane._store is not None
    store = lane._store
    connection = store._connection

    class CloseOnce:
        """Proxy only the plugin's own temporary connection, not a live core DB."""

        def __init__(self) -> None:
            """Raise once while leaving the actual connection alive."""
            self.failed = False

        def __getattr__(self, name: str) -> Any:
            """Forward unaffected SQLite operations."""
            return getattr(connection, name)

        def close(self) -> None:
            """Keep the first close retryable and succeed the next time."""
            if not self.failed:
                self.failed = True
                raise sqlite3.OperationalError("SECRET close path")
            connection.close()

    store._db = CloseOnce()
    with pytest.raises(ObservationStoreError, match="local_store_error"):
        await lane.stop()
    assert lane._store is store and lane._serial is not None
    with pytest.raises(ObservationStoreError, match="already_owned"):
        ObservationStore(tmp_path / "observations.sqlite3", 16 * 1024**2)
    await lane.stop()
    recovered = ObservationStore(tmp_path / "observations.sqlite3", 16 * 1024**2)
    assert recovered.status()["pending"] == 1
    recovered.close()


async def test_unsubscribe_failure_preserves_retryable_resources(tmp_path: Path) -> None:
    """Do not forget a failing subscription ID or repeatedly create orphan handlers."""
    api = Events()
    lane = runtime(tmp_path, event_api=api)
    await lane.start()
    api.fail_unsubscribe = True
    with pytest.raises(ObservationStoreError, match="observation_unsubscribe_failed"):
        await lane.stop()
    assert lane._store is not None and lane._temporary_id is not None
    assert len(api.handlers) == 1
    await api.publish_event("after_llm_request", {"stream": False})
    assert lane.status()["durable_records"] == 0
    assert not await lane.start()
    assert api.created == 1
    api.fail_unsubscribe = False
    await lane.stop()
    assert not api.handlers
    assert await lane.start()
    assert api.created == 2
    await lane.stop()


async def test_busy_admission_is_bounded_and_not_durable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Backpressure counts non-admission rather than buffering unlimited event objects."""
    lane = runtime(tmp_path)
    await lane.start()
    assert lane._store is not None
    original = lane._store.admit
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()

    def slow(record: dict[str, Any]) -> dict[str, Any]:
        """Keep the first local store worker busy while testing the finite queue."""
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(5)
        return original(record)

    monkeypatch.setattr(lane._store, "admit", slow)
    first = task(lane.capture_event("llm_before", {}))
    await entered.wait()
    pending = [task(lane.capture_event("llm_before", {})) for _ in range(15)]
    await asyncio.sleep(0)
    result = await lane.capture_event("llm_before", {"message": Poison()})
    assert result == {"admitted": False, "durable": False, "reason": "observation_busy"}
    assert lane.status()["capture_not_admitted"]["busy"] == 1
    release.set()
    assert all(result["durable"] for result in await asyncio.gather(first, *pending))
    await lane.stop()


async def test_parent_deliveryerror_unsupported_stays_local(tmp_path: Path) -> None:
    """The parent's capability negotiation may refuse upload without losing data."""
    enabled = False

    async def sender(envelope: dict[str, Any]) -> dict[str, Any]:
        """Model the exact parent transport's unsupported-receiver exception."""
        raise DeliveryError("observations_unsupported", retry_after_seconds=60)

    lane = runtime(tmp_path, sender=sender, can_send=lambda: enabled)
    try:
        await lane.start()
        await lane.capture_event("llm_before", {})
        enabled = True
        assert not await lane.deliver_once()
        assert lane.status()["retry"] == 1
        assert lane.status()["last_error"] == "observations_unsupported"
        assert len((await lane.list_observations())["items"]) == 1
    finally:
        await lane.stop()


def encoded_cursor(payload: dict[str, Any], *, canonical: bool = True) -> str:
    """Build explicit malformed or valid opaque cursors for boundary tests."""
    raw = json.dumps(
        payload, ensure_ascii=True, sort_keys=True,
        separators=(",", ":") if canonical else None,
    ).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def test_cursor_binds_kind_and_initial_upper_boundary(tmp_path: Path) -> None:
    """A later insert or changed kind cannot drift an existing page traversal."""
    store = ObservationStore(tmp_path / "pages.sqlite3", 4 * 1024**2)
    try:
        for _ in range(3):
            store.admit(make_observation("llm_before", {}, 0))
            store.admit(make_observation("llm_after", {}, 0))
        first = store.list_observations(1, kind="llm_after")
        cursor = first["next_cursor"]
        with pytest.raises(ObservationStoreError, match="invalid_observation_cursor"):
            store.list_observations(2, cursor, kind="llm_before")
        with pytest.raises(ObservationStoreError, match="invalid_observation_cursor"):
            store.list_observations(2, cursor)
        inserted = store.admit(make_observation("llm_after", {}, 0))["observation_id"]
        second = store.list_observations(100, cursor, kind="llm_after")
        assert len(second["items"]) == 2 and second["next_cursor"] is None
        assert inserted not in {item["observation"]["observation_id"] for item in second["items"]}
        assert len(store.list_observations(100, kind="llm_after")["items"]) == 4
        assert store.list_observations(100, first["items"][0]["cursor"], kind="llm_after") == second
    finally:
        store.close()


@pytest.mark.parametrize("change", [
    {"version": True}, {"version": 2}, {"after": True}, {"after": -1},
    {"after": 4}, {"upper": 0}, {"upper": 2**53}, {"kind": "llm_after"},
    {"extra": "SECRET"},
])
def test_cursor_rejects_changed_or_invalid_shape(tmp_path: Path, change: dict[str, Any]) -> None:
    """Strict cursor fields/types/ranges bind the requested filter; no legacy seq."""
    store = ObservationStore(tmp_path / "pages.sqlite3", 4 * 1024**2)
    try:
        cursor = encoded_cursor({"version": 1, "kind": None, "after": 1, "upper": 3, **change})
        with pytest.raises(ObservationStoreError, match="invalid_observation_cursor"):
            store.list_observations(cursor=cursor)
    finally:
        store.close()


def test_cursor_rejects_noncanonical_or_unbounded_token(tmp_path: Path) -> None:
    """Whitespace, padding, raw sequence numbers and oversized tokens are rejected."""
    store = ObservationStore(tmp_path / "pages.sqlite3", 4 * 1024**2)
    payload = {"version": 1, "kind": None, "after": 1, "upper": 3}
    try:
        for token in ("1", "@", "x" * 513, encoded_cursor(payload) + "=", encoded_cursor(payload, canonical=False)):
            with pytest.raises(ObservationStoreError, match="invalid_observation_cursor"):
                store.list_observations(cursor=token)
    finally:
        store.close()


def test_page_budget_includes_complete_json_envelope(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The returned envelope and cursor bytes count, not just canonical item bytes."""
    from telemetry_exporter import observation_store

    store = ObservationStore(tmp_path / "pages.sqlite3", 4 * 1024**2)
    try:
        for _ in range(3):
            store.admit(make_observation("llm_before", {}, 0))
        items = store.list_observations(3)["items"]
        would_be_two = {"items": items[:2], "next_cursor": items[1]["cursor"], "billing": False}
        budget = len(json.dumps(would_be_two, ensure_ascii=True).encode("utf-8")) - 1
        monkeypatch.setattr(observation_store, "PAGE_BYTES", budget)
        page = store.list_observations(3)
        assert len(page["items"]) == 1
        assert page["next_cursor"] is not None
        assert len(json.dumps(page, ensure_ascii=True).encode("utf-8")) <= budget
    finally:
        store.close()


async def test_local_ack_failure_replays_same_uuid_and_frozen_bytes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Server dedup handles a failed local ACK settlement without an invented retry ID."""
    enabled = False
    bodies: list[bytes] = []
    stored: set[str] = set()

    async def sender(envelope: dict[str, Any]) -> dict[str, Any]:
        """Emulate durable, idempotent remote storage."""
        body = canonical_bytes(envelope)
        identity = envelope["observation"]["observation_id"]
        already = identity in stored
        stored.add(identity)
        bodies.append(body)
        return receipt(body, status="already_stored" if already else "stored")[1]

    lane = runtime(tmp_path, sender=sender, can_send=lambda: enabled)
    await lane.start()
    assert lane._store is not None
    original = lane._store.acknowledge

    def fail_ack(*args: Any) -> bool:
        """Fail only local settlement after the remote commit."""
        raise sqlite3.OperationalError("SECRET disk error")

    try:
        await lane.capture_event("llm_after", {"stream": False})
        monkeypatch.setattr(lane._store, "acknowledge", fail_ack)
        enabled = True
        assert not await lane.deliver_once()
        assert lane.status()["pending"] == 1
        assert (await lane.list_observations())["items"][0]["attempts"] == 0
        monkeypatch.setattr(lane._store, "acknowledge", original)
        assert await lane.deliver_once()
        assert len(stored) == 1 and len(bodies) == 2 and bodies[0] == bodies[1]
    finally:
        await lane.stop()


async def test_cancelled_send_keeps_identity_and_does_not_increment_attempts(tmp_path: Path) -> None:
    """Cancellation before a receipt is not a failed-attempt counter or new sample."""
    enabled = False
    entered = asyncio.Event()
    bodies: list[bytes] = []

    async def sender(envelope: dict[str, Any]) -> dict[str, Any]:
        """Suspend the first send after a possible remote commit."""
        body = canonical_bytes(envelope)
        bodies.append(body)
        if len(bodies) == 1:
            entered.set()
            await asyncio.Event().wait()
        return receipt(body, status="already_stored")[1]

    lane = runtime(tmp_path, sender=sender, can_send=lambda: enabled)
    try:
        await lane.start()
        await lane.capture_event("llm_before", {})
        enabled = True
        sending = task(lane.deliver_once())
        await entered.wait()
        sending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sending
        assert lane.status()["pending"] == 1 and lane.status()["retry"] == 0
        assert (await lane.list_observations())["items"][0]["attempts"] == 0
        assert await lane.deliver_once()
        assert bodies[0] == bodies[1]
    finally:
        await lane.stop()


def test_log_sample_dedup_covers_the_complete_projection(tmp_path: Path) -> None:
    """Only exact log samples deduplicate; changed counters or epoch remain distinct."""
    store = ObservationStore(tmp_path / "logs.sqlite3", 4 * 1024**2)
    counter = LogLevelCounter()
    counter.record("ERROR", at=1.25)
    sample = counter.snapshot()
    changes = [{field: sample[field] + 1} for field in (
        "total", "error", "warning", "critical", "other_levels", "bad_timestamps",
    )]
    changes.extend([
        {"by_level": {**sample["by_level"], "TRACE": 0}},
        {"last_event_at": 2.5}, {"counter_started_at": 42},
    ])
    counter.reset()
    changes.append({"counter_epoch": counter.snapshot()["counter_epoch"]})
    try:
        for change in changes:
            first = store.admit(make_observation("log_counts", sample, 1000))
            repeated = store.admit(make_observation("log_counts", sample, 2000))
            assert first["observation_id"] == repeated["observation_id"]
            changed = store.admit(make_observation("log_counts", {**sample, **change}, 2000))
            assert changed["observation_id"] != first["observation_id"]
            assert not changed.get("duplicate", False)
        assert make_observation("llm_before", {}, 0)["observation_id"] != make_observation("llm_before", {}, 0)["observation_id"]
    finally:
        store.close()


def test_duplicate_log_admission_keeps_frozen_bytes_and_retry_after(tmp_path: Path) -> None:
    """Repeated samples must not reset retry timing or add another durable row."""
    sample = LogLevelCounter().snapshot()
    path = tmp_path / "logs.sqlite3"
    store = ObservationStore(path, 4 * 1024**2)
    first = store.admit(make_observation("log_counts", sample, 1000))
    before = store.next_due(0)
    assert before is not None
    store.failed(first["observation_id"], "http_429", 100)
    store.close()
    store = ObservationStore(path, 4 * 1024**2)
    try:
        repeated = store.admit(make_observation("log_counts", sample, 2000))
        assert repeated["admitted"] and repeated["durable"] and repeated["duplicate"]
        assert repeated["payload_sha256"] == first["payload_sha256"]
        assert store.status()["durable_records"] == 1 and store.status()["retry"] == 1
        assert store.next_due(99) is None
        due = store.next_due(100)
        assert due is not None and due["body"] == before["body"] and due["attempts"] == 1
    finally:
        store.close()


def test_failed_log_admission_does_not_cache_false_success(tmp_path: Path) -> None:
    """The same stable ID can retry after an actual rolled-back SQLite write."""
    store = ObservationStore(tmp_path / "logs.sqlite3", 4 * 1024**2)
    sample = LogLevelCounter().snapshot()
    first = make_observation("log_counts", sample, 1000)
    retried = {**first, "observed_at_ms": 2000}
    try:
        store._connection.execute("PRAGMA query_only=ON")
        assert not store.admit(first)["durable"]
        assert store.status()["durable_records"] == 0
        store._connection.execute("PRAGMA query_only=OFF")
        result = store.admit(retried)
        assert first["observation_id"] == result["observation_id"]
        assert result["admitted"] and result["durable"] and not result.get("duplicate", False)
        assert store.status()["durable_records"] == 1
        item = store.next_due(0)
        assert item is not None
        assert json.loads(item["body"])["observation"]["observed_at_ms"] == 2000
    finally:
        store.close()


async def test_runtime_recapture_log_does_not_add_an_event(tmp_path: Path) -> None:
    """Periodic and stop captures of the same counter sample share one durable ID."""
    lane = runtime(tmp_path)
    sample = LogLevelCounter().snapshot()
    try:
        await lane.start()
        first = await lane.capture_log_snapshot(sample)
        lane._now = lambda: 2000.5
        second = await lane.capture_log_snapshot(sample)
        assert first["observation_id"] == second["observation_id"]
        assert first["payload_sha256"] == second["payload_sha256"]
        assert second["duplicate"] and lane.status()["pending"] == 1
    finally:
        await lane.stop()


def acknowledge_next(store: ObservationStore) -> dict[str, Any]:
    """Acknowledge one local test row with an exact verified receipt."""
    item = store.next_due(0)
    assert item is not None
    status, ack = receipt(item["body"])
    assert store.acknowledge(item["observation_id"], item["payload_sha256"], status, ack)
    return item


def test_acknowledged_log_anchor_reuses_first_frozen_record_after_restart(tmp_path: Path) -> None:
    """ACK cleanup retains the last sample's actual first observation timestamp."""
    path = tmp_path / "logs.sqlite3"
    sample = LogLevelCounter().snapshot()
    store = ObservationStore(path, 4 * 1024**2)
    admitted = store.admit(make_observation("log_counts", sample, 1000))
    original = acknowledge_next(store)
    store.close()
    store = ObservationStore(path, 4 * 1024**2)
    try:
        repeated = store.admit(make_observation("log_counts", sample, 9000))
        assert repeated["duplicate"] and repeated["durable"]
        assert repeated["status"] == "already_stored"
        assert repeated["observation_id"] == admitted["observation_id"]
        assert repeated["payload_sha256"] == admitted["payload_sha256"]
        anchor = store._connection.execute("SELECT * FROM log_anchors").fetchone()
        assert json.loads(anchor["record_bytes"])["observed_at_ms"] == 1000
        assert json.loads(original["body"])["observation"] == json.loads(anchor["record_bytes"])
        assert store.status()["durable_records"] == 0
        assert store.status()["log_dedup_acknowledged"] == 1
        assert store.next_due(0) is None
    finally:
        store.close()


def test_log_anchor_epoch_retention_is_bounded_and_eviction_uses_fresh_uuid(tmp_path: Path) -> None:
    """Evicted epochs may be observed anew, never with an old ID and a new hash."""
    store = ObservationStore(tmp_path / "logs.sqlite3", 256 * 1024)
    limit = store.status()["log_dedup_epoch_limit"]
    first_sample = LogLevelCounter().snapshot()
    first = store.admit(make_observation("log_counts", first_sample, 1000))
    acknowledge_next(store)
    try:
        for index in range(limit + 2):
            sample = LogLevelCounter().snapshot()
            assert store.admit(make_observation("log_counts", sample, 2000 + index))["durable"]
            acknowledge_next(store)
            assert store.status()["log_dedup_epochs"] <= limit
        refreshed = store.admit(make_observation("log_counts", first_sample, 9000))
        assert refreshed["durable"] and not refreshed.get("duplicate", False)
        assert refreshed["observation_id"] != first["observation_id"]
        assert store.status()["physical_bytes"] <= store.maxbytes
    finally:
        store.close()


def test_old_ack_and_restart_do_not_replace_newest_log_anchor(tmp_path: Path) -> None:
    """A delayed older receipt cannot roll the epoch's final frozen sample backwards."""
    path = tmp_path / "logs.sqlite3"
    counter = LogLevelCounter()
    store = ObservationStore(path, 4 * 1024**2)
    first = store.admit(make_observation("log_counts", counter.snapshot(), 1000))
    store.failed(first["observation_id"], "http_429", 10)
    counter.record("ERROR")
    latest = counter.snapshot()
    second = store.admit(make_observation("log_counts", latest, 2000))
    acknowledge_next(store)
    store.close()
    store = ObservationStore(path, 4 * 1024**2)
    try:
        old = store.next_due(10)
        assert old is not None
        status, ack = receipt(old["body"])
        assert store.acknowledge(old["observation_id"], old["payload_sha256"], status, ack)
        repeated = store.admit(make_observation("log_counts", latest, 3000))
        assert repeated["observation_id"] == second["observation_id"]
        assert repeated["status"] == "already_stored"
    finally:
        store.close()


def test_log_anchor_write_failure_rolls_back_admission(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Even failure after both INSERTs cannot leave a false dedup success marker."""
    store = ObservationStore(tmp_path / "logs.sqlite3", 4 * 1024**2)
    original = store._remember_log
    sample = make_observation("log_counts", LogLevelCounter().snapshot(), 1000)

    def fail_after_anchor(record: dict[str, Any], raw: bytes, digest: str, seq: int) -> None:
        """Raise only after the isolated transaction wrote its observation and anchor."""
        original(record, raw, digest, seq)
        raise sqlite3.OperationalError("SECRET commit failure")

    try:
        monkeypatch.setattr(store, "_remember_log", fail_after_anchor)
        assert not store.admit(sample)["durable"]
        assert store.status()["durable_records"] == 0
        assert store.status()["log_dedup_epochs"] == 0
        monkeypatch.setattr(store, "_remember_log", original)
        result = store.admit(sample)
        assert result["durable"] and result["observation_id"] == sample["observation_id"]
        assert not result.get("duplicate", False)
    finally:
        store.close()


def test_known_v1_store_migrates_without_changing_pending_log_bytes(tmp_path: Path) -> None:
    """Only the recognized private v1 schema upgrades; its pending records remain frozen."""
    path = tmp_path / "logs.sqlite3"
    sample = LogLevelCounter().snapshot()
    store = ObservationStore(path, 4 * 1024**2)
    first = store.admit(make_observation("log_counts", sample, 1000))
    before = store.next_due(0)
    with store._connection:
        store._connection.execute("DROP TABLE log_anchors")
        store._connection.execute("PRAGMA user_version=1")
    store.close()
    store = ObservationStore(path, 4 * 1024**2)
    try:
        assert store._connection.execute("PRAGMA user_version").fetchone()[0] == 2
        assert store.next_due(0) == before
        repeated = store.admit(make_observation("log_counts", sample, 2000))
        assert repeated["duplicate"] and repeated["observation_id"] == first["observation_id"]
    finally:
        store.close()


async def test_cancelled_log_ack_settles_before_recapture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cancellation waits the ACK transaction; recapture observes its single committed result."""
    enabled = False
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()

    async def sender(envelope: dict[str, Any]) -> dict[str, Any]:
        """Return an exact receipt without external traffic."""
        return receipt(canonical_bytes(envelope))[1]

    lane = runtime(tmp_path, sender=sender, can_send=lambda: enabled)
    await lane.start()
    assert lane._store is not None
    original = lane._store.acknowledge

    def slow_ack(*args: Any) -> bool:
        """Hold only this plugin's isolated transaction worker."""
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(5)
        return original(*args)

    sample = LogLevelCounter().snapshot()
    try:
        first = await lane.capture_log_snapshot(sample)
        monkeypatch.setattr(lane._store, "acknowledge", slow_ack)
        enabled = True
        delivering = task(lane.deliver_once())
        await entered.wait()
        delivering.cancel()
        await asyncio.sleep(0)
        delivering.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await delivering
        lane._now = lambda: 9000
        repeated = await lane.capture_log_snapshot(sample)
        assert repeated["observation_id"] == first["observation_id"]
        assert repeated["payload_sha256"] == first["payload_sha256"]
        assert repeated["status"] == "already_stored"
        assert lane.status()["durable_records"] == 0 and lane.status()["retry"] == 0
    finally:
        release.set()
        await lane.stop()


async def test_cancellation_while_retry_write_is_queued_preserves_retry_after(tmp_path: Path) -> None:
    """A received 429 must settle even if cancellation hits the SQLite queue wait."""
    enabled = False
    entered, response_ready = asyncio.Event(), asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    blockers: list[asyncio.Task[Any]] = []

    def occupy_worker() -> None:
        """Hold the isolated store thread after the send has begun."""
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(5)

    async def sender(envelope: dict[str, Any]) -> dict[str, Any]:
        """Return Retry-After while an independent local write owns the queue."""
        assert lane._serial is not None
        blockers.append(task(lane._serial.run(occupy_worker)))
        await entered.wait()
        response_ready.set()
        raise DeliveryError("http_429", retry_after_seconds=90)

    lane = runtime(tmp_path, sender=sender, can_send=lambda: enabled)
    try:
        await lane.start()
        await lane.capture_event("llm_before", {})
        enabled = True
        sending = task(lane.deliver_once())
        await response_ready.wait()
        sending.cancel()
        await asyncio.sleep(0)
        sending.cancel()
        release.set()
        await asyncio.gather(*blockers)
        with pytest.raises(asyncio.CancelledError):
            await sending
        assert lane.status()["retry"] == 1
        assert await lane._db(lambda store: store.next_due(1090)) is None
        due = await lane._db(lambda store: store.next_due(1090.5))
        assert due is not None and due["attempts"] == 1
        await lane.retry()
        assert await lane._db(lambda store: store.next_due(1090)) is None
    finally:
        release.set()
        await lane.stop()


def test_recovery_old_pending_cannot_evict_newer_acknowledged_epoch(tmp_path: Path) -> None:
    """Independent acceptance: restoring epoch 1 must not displace retained epoch 2."""
    path = tmp_path / "epochs.sqlite3"
    store = ObservationStore(path, 64 * 1024**2)
    samples: list[dict[str, Any]] = []
    admitted: list[dict[str, Any]] = []
    try:
        assert store.status()["log_dedup_epoch_limit"] == 64
        for index in range(65):
            sample = LogLevelCounter().snapshot()
            samples.append(sample)
            record = make_observation("log_counts", sample, 1000 + index)
            item = store.admit(record)
            assert item["durable"]
            admitted.append(item)
            if index:
                status, ack = receipt(freeze_observation(record)[2])
                assert store.acknowledge(item["observation_id"], item["payload_sha256"], status, ack)
        before = {row[0] for row in store._connection.execute("SELECT counter_epoch FROM log_anchors")}
        assert samples[0]["counter_epoch"] not in before
        assert samples[1]["counter_epoch"] in before
        store.close()
        store = ObservationStore(path, 64 * 1024**2)
        after = {row[0] for row in store._connection.execute("SELECT counter_epoch FROM log_anchors")}
        assert after == before
        repeated = store.admit(make_observation("log_counts", samples[1], 9000))
        assert repeated["duplicate"] and repeated["status"] == "already_stored"
        assert repeated["observation_id"] == admitted[1]["observation_id"]
        assert repeated["payload_sha256"] == admitted[1]["payload_sha256"]
        assert store.status()["durable_records"] == 1
    finally:
        store.close()


@pytest.mark.parametrize("acknowledged", [False, True])
@pytest.mark.parametrize("change", ["timestamp", "counts", "epoch", "kind"])
def test_retained_uuid_rejects_different_frozen_payload(
    tmp_path: Path, acknowledged: bool, change: str,
) -> None:
    """Same UUID must mean identical bytes/hash in pending rows and retained ACK anchors."""
    store = ObservationStore(tmp_path / "identity.sqlite3", 4 * 1024**2)
    original = make_observation("log_counts", LogLevelCounter().snapshot(), 1000)
    first = store.admit(original)
    if acknowledged:
        acknowledge_next(store)
    try:
        anchor_before = tuple(store._connection.execute(
            "SELECT record_bytes,payload_sha256,acknowledged FROM log_anchors",
        ).fetchone())
        changed = {**original, "data": dict(original["data"])}
        if change == "timestamp":
            changed["observed_at_ms"] = 2000
        elif change == "counts":
            changed["data"]["total"] += 1
        elif change == "epoch":
            changed["data"]["counter_epoch"] = LogLevelCounter().snapshot()["counter_epoch"]
        else:
            changed = make_observation("llm_before", {}, 2000)
            changed["observation_id"] = original["observation_id"]
        result = store.admit(changed)
        assert result == {"admitted": False, "durable": False, "reason": "invalid_observation"}
        assert store.status()["durable_records"] == (0 if acknowledged else 1)
        assert tuple(store._connection.execute(
            "SELECT record_bytes,payload_sha256,acknowledged FROM log_anchors",
        ).fetchone()) == anchor_before
        duplicate = store.admit(original)
        assert duplicate["durable"] and duplicate["duplicate"]
        assert duplicate["observation_id"] == first["observation_id"]
        assert duplicate["payload_sha256"] == first["payload_sha256"]
    finally:
        store.close()
