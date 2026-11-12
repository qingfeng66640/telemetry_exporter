"""不改核心的源一致视图、持久锚点与身份边界回归。"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from src.kernel.llm.stats.collector import LLMRequestRecord, LLMStatsCollector
from src.kernel.llm.stats.config import LLMStatsConfig
from src.kernel.llm.stats.database import LLMStatsDatabase
from telemetry_exporter import v2_source
from telemetry_exporter.v2_codec import ProtocolError, canonical_bytes, validate_record
from telemetry_exporter.v2_source import SourceResetError, SourceUnavailable, V2SourceReader, record_from_source

EPOCH = "22222222-2222-4222-8222-222222222222"


def source_row(**changes: Any) -> dict[str, Any]:
    """仅构造统计字段；秘密字段用于确认不会进入锚点。"""
    return {"id": 1, "timestamp": 100, "model_name": "original", "model_identifier": "m",
            "request_name": "chat", "prompt_tokens": 2, "completion_tokens": 3,
            "total_tokens": 5, "cache_hit_tokens": 0, "cache_miss_tokens": 2,
            "cache_write_tokens": 0, "cost": 0, "latency": 0.1, "success": 1,
            "error_type": None, "stream": 0, "retry_count": 0, **changes}


@pytest.mark.parametrize("field,length", [("model_name", 257), ("model_name", 65536), ("model_identifier", 65536)])
def test_long_model_identity_is_lossless_within_extended_contract(field: str, length: int) -> None:
    """原始模型身份不得截断或以哈希替换来消除阻塞。"""
    value = "模" * length
    record = record_from_source(source_row(**{field: value}), EPOCH, 100000)
    assert record["model_id" if field == "model_identifier" else field] == value
    validate_record(record, EPOCH)


@pytest.mark.parametrize("field", ["model_name", "model_identifier"])
def test_identity_above_resource_budget_is_explicitly_rejected(field: str) -> None:
    """有限资源边界明确失败，不静默截断已观察身份。"""
    with pytest.raises(ProtocolError):
        record_from_source(source_row(**{field: "x" * 65537}), EPOCH, 100000)


async def test_reader_uses_one_statement_and_checkpoint_proof_survives_new_reader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """页的上界、锚点及记录来自同一SQLite statement视图。"""
    db = LLMStatsDatabase(LLMStatsConfig(db_path=str(tmp_path / "stats.sqlite3")))
    await db.initialize()
    collector = LLMStatsCollector(db)
    monkeypatch.setattr(v2_source, "_get_collector", lambda: collector)
    try:
        await collector.record(LLMRequestRecord(timestamp=100, model_name="first", total_tokens=5))
        original = db.execute_read
        calls: list[str] = []

        async def tracked(sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
            """统计语句数，不改变源查询行为。"""
            calls.append(sql)
            return await original(sql, params)

        monkeypatch.setattr(db, "execute_read", tracked)
        reader = V2SourceReader()
        page = await reader.read_after(0, EPOCH, 100000)
        assert len(calls) == 1
        assert page.source_proof == v2_source.proof_for_record(page.records[-1])
        assert page.source_proof["cursor"] == 1
        assert set(page.source_proof) == {"cursor", "fingerprint"}
        newer = V2SourceReader()
        newer.set_checkpoint(page.source_proof)
        calls.clear()
        empty = await newer.read_after(1, EPOCH, 200000)
        assert len(calls) == 1 and empty.records == []
        assert empty.source_proof == page.source_proof
        assert b"timestamp" not in canonical_bytes(page.source_proof)
    finally:
        await db.close()


async def test_checkpoint_detects_recreated_rows_even_when_ids_catch_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ID追平不足以认同一源，仍存在但内容变化的锚点必须暂停。"""
    db = LLMStatsDatabase(LLMStatsConfig(db_path=str(tmp_path / "stats.sqlite3")))
    await db.initialize()
    collector = LLMStatsCollector(db)
    monkeypatch.setattr(v2_source, "_get_collector", lambda: collector)
    try:
        await collector.record(LLMRequestRecord(timestamp=100, model_name="old"))
        reader = V2SourceReader()
        page = await reader.read_after(0, EPOCH, 100000)
        reader.set_checkpoint(page.source_proof)
        await db.execute_write("UPDATE llm_requests SET model_name=? WHERE id=1", ("replacement",))
        await collector.record(LLMRequestRecord(timestamp=101, model_name="new-after"))
        with pytest.raises(SourceResetError):
            await reader.read_after(1, EPOCH, 200000)
    finally:
        await db.close()


async def test_missing_checkpoint_anchor_is_unverifiable_not_a_new_baseline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """锚点被清理只能报告无法验证，不能制造代次或偷偷跳游标。"""
    db = LLMStatsDatabase(LLMStatsConfig(db_path=str(tmp_path / "stats.sqlite3")))
    await db.initialize()
    collector = LLMStatsCollector(db)
    monkeypatch.setattr(v2_source, "_get_collector", lambda: collector)
    try:
        await collector.record(LLMRequestRecord(timestamp=100, model_name="old"))
        reader = V2SourceReader()
        page = await reader.read_after(0, EPOCH, 100000)
        reader.set_checkpoint(page.source_proof)
        await db.execute_write("DELETE FROM llm_requests WHERE id=1")
        await collector.record(LLMRequestRecord(timestamp=101, model_name="new-after"))
        with pytest.raises(SourceUnavailable, match="source_anchor_unverifiable"):
            await reader.read_after(1, EPOCH, 200000)
    finally:
        await db.close()
