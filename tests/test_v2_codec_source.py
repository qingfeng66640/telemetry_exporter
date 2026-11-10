"""可靠v2 codec和真实SQLite源读取测试，不启动公网请求。"""
from __future__ import annotations

import asyncio
import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from src.kernel.llm.stats.collector import LLMRequestRecord, LLMStatsCollector
from src.kernel.llm.stats.config import LLMStatsConfig
from src.kernel.llm.stats.database import LLMStatsDatabase
from telemetry_exporter import v2_source
from telemetry_exporter.v2_codec import (
    MAX_BATCH_BYTES, PROTOCOL, ProtocolError, aggregate_records, canonical_bytes,
    content_digest, decimal_text, make_content, make_manifest, parse_json,
    sha256_bytes, validate_content, validate_receipt, validate_record,
)
from telemetry_exporter.v2_source import SourceResetError, V2SourceReader, record_from_source, safe_snapshot

STREAM = '11111111-1111-4111-8111-111111111111'
EPOCH = '22222222-2222-4222-8222-222222222222'
ANCHOR = 1800000000


def source_record(row_id: int = 1, **kwargs: Any) -> dict[str, Any]:
    """构造旧源schema记录，包含禁止透传的供应商URL与未知metadata。"""
    return {
        'id': row_id, 'timestamp': ANCHOR - 100, 'model_name': '模型α',
        'model_identifier': 'provider:model-1', 'api_provider': 'https://private.invalid/key',
        'request_name': 'chat', 'prompt_tokens': 80, 'completion_tokens': 20,
        'total_tokens': 100, 'cache_hit_tokens': 40, 'cache_miss_tokens': 40,
        'cache_write_tokens': 0, 'cost': .01, 'latency': .125,
        'success': 1, 'error_type': None, 'stream': 0, 'retry_count': 0,
        'plugin_name': 'must-not-infer', 'prompt': 'secret-prompt', **kwargs,
    }


def batch() -> dict[str, Any]:
    """合法单明细批次。"""
    record = record_from_source(source_record(), EPOCH, ANCHOR * 1000 + 1000)
    return make_content(STREAM, EPOCH, 0, ANCHOR, [record], {'status': 'complete', 'reasons': []}, {})


def test_canonical_ascii_roundtrip_and_stable_hash() -> None:
    """顺序和Unicode表示不改变确定性摘要。"""
    content = batch()
    raw = canonical_bytes(content)
    assert raw.isascii() and b'\\u6a21' in raw
    assert b' ' not in raw and not raw.endswith(b'\n')
    assert parse_json(raw) == content
    assert content_digest(dict(reversed(list(content.items())))) == content_digest(content)


@pytest.mark.parametrize('raw', [b'{"x":1,"x":2}', b'{"x":NaN}', b'{"x":Infinity}', b'{"x":1.0}', b'\xff'])
def test_parser_rejects_ambiguous_json(raw: bytes) -> None:
    """两端不能因重复键或浮点解析差异算出不同摘要。"""
    with pytest.raises(ProtocolError):
        parse_json(raw)


@pytest.mark.parametrize('value', [True, -1, float('nan'), float('inf'), 'not-a-cost'])
def test_bad_costs_rejected(value: Any) -> None:
    """金额不能由异常源值伪造有效统计。"""
    with pytest.raises(ProtocolError):
        decimal_text(value)


def test_cost_canonicalization() -> None:
    """同值金额没有多余零或指数差异。"""
    assert decimal_text('1.2000') == '1.2'
    assert decimal_text('1e-6') == '0.000001'
    assert decimal_text('-0.0') == '0'
    assert decimal_text(None) is None


def test_source_preserves_model_identity_and_request_name_without_guessing_origin() -> None:
    """v2 preserves the request source verbatim without inferring component origin."""
    row = source_record()
    row['request_name'] = 'plugin:feature:alice'
    record = record_from_source(row, EPOCH, ANCHOR * 1000)
    assert record['model_id'] == 'provider:model-1' and record['model_name'] == '模型α'
    assert record['request_name'] == 'plugin:feature:alice'
    assert record['identity_mode'] == 'plain'
    assert record['provider_id'] is None
    assert record['origin_plugin'] is record['origin_service'] is record['origin_component'] is None
    assert record['attribution_status'] == 'unknown'
    assert record['cache_usage_status'] == 'legacy_ambiguous'
    assert record['cache_read_tokens'] == record['cache_miss_tokens'] == 40
    assert record['latency_ms'] == 125 and record['cost'] == '0.01'
    text = canonical_bytes(record).decode()
    assert all(value not in text for value in ('private.invalid', 'secret-prompt', 'must-not-infer'))


@pytest.mark.parametrize('request_name', ['r' * 256, 'r' * 257, 'r' * 300, '请求来源' * 80])
def test_request_name_is_bounded_by_wire_limit(request_name: str) -> None:
    """Request sources preserve valid-length text and clip longer values by character."""
    row = source_record(request_name=request_name)

    record = record_from_source(row, EPOCH, ANCHOR * 1000)

    assert record['request_name'] == request_name[:256]
    assert len(record['request_name']) == 256
    validate_record(record, EPOCH)


def test_request_name_control_characters_are_escaped_for_wire() -> None:
    """Control characters remain attributable without violating the v2 label contract."""
    row = source_record(request_name='plugin:feature\nnext')

    record = record_from_source(row, EPOCH, ANCHOR * 1000)

    assert record['request_name'] == r'plugin:feature\u000anext'
    validate_record(record, EPOCH)


def test_aggregate_matches_complete_records_and_unknown_stays_unknown() -> None:
    """聚合与明细是同一事实集，unknown分量不可填0。"""
    first = record_from_source(source_record(), EPOCH, ANCHOR * 1000)
    second = record_from_source(source_record(2, prompt_tokens=None, success=0, cost=None), EPOCH, ANCHOR * 1000 + 1)
    aggregates = aggregate_records([first, second])
    assert len(aggregates) == 3
    for row in aggregates:
        assert row['request_count'] == 2 and row['success_count'] == row['error_count'] == 1
        assert row['input_tokens'] is None and row['cost'] is None
        assert row['total_tokens'] == 200 and row['latency_total_ms'] == 250
        assert row['cache_read_tokens'] == row['cache_miss_tokens'] == 80


@pytest.mark.parametrize('change', ['duplicate', 'wrong_epoch', 'bool_id', 'outside_window', 'bad_aggregate', 'unknown_field', 'url', 'fake_origin'])
def test_invalid_record_or_aggregate_rejects_batch(change: str) -> None:
    """单条非法也不能被整批ACK掩盖。"""
    content = batch()
    record = content['payload']['request_records'][0]
    if change == 'duplicate':
        content['payload']['request_records'].append(deepcopy(record))
    elif change == 'wrong_epoch':
        record['record_id'] = STREAM + ':1'
    elif change == 'bool_id':
        record['source_record_id'] = True
    elif change == 'outside_window':
        record['observed_at_ms'] = (ANCHOR + 300) * 1000
    elif change == 'bad_aggregate':
        content['payload']['aggregate_rows'][0]['total_tokens'] = 101
    elif change == 'unknown_field':
        record['prompt'] = 'private'
    elif change == 'url':
        record['provider_id'] = 'https://private.invalid'
    elif change == 'fake_origin':
        record['origin_plugin'] = 'invented'
    with pytest.raises(ProtocolError):
        validate_content(content)


def test_zero_batch_and_partial_are_distinct() -> None:
    """完整零窗和不可用窗在coverage上不同。"""
    complete = make_content(STREAM, EPOCH, 0, ANCHOR, [], {'status': 'complete', 'reasons': []}, {})
    absent = make_content(STREAM, EPOCH, 1, ANCHOR, [], {'status': 'unavailable', 'reasons': ['source_disabled']}, {})
    assert complete['payload']['aggregate_rows'][0]['request_count'] == 0
    assert complete['payload']['coverage'] != absent['payload']['coverage']
    bad = deepcopy(complete)
    bad['payload']['coverage']['reasons'] = ['source_disabled']
    with pytest.raises(ProtocolError):
        validate_content(bad)


def test_part_hashes_reconstruct_frozen_content() -> None:
    """分片只改变传输形态，不改变完整batch摘要。"""
    content = batch()
    manifest, parts = make_manifest(content, 128)
    assert len(parts) > 1
    assert b''.join(parts) == canonical_bytes(content)
    assert manifest['payload_sha256'] == content_digest(content)
    assert manifest['part_sha256'] == [sha256_bytes(part) for part in parts]
    assert manifest['content_bytes'] == sum(manifest['part_bytes']) <= MAX_BATCH_BYTES


def test_only_matching_durable_receipt_acknowledges() -> None:
    """processing、分片回执及身份不符不能删除本地数据。"""
    content = batch()
    receipt = {key: content[key] for key in ('protocol', 'stream_id', 'seq', 'batch_id')}
    receipt.update(payload_sha256=content_digest(content), status='stored')
    assert validate_receipt(receipt, content)
    assert validate_receipt(dict(receipt, status='already_stored'), content)
    assert not validate_receipt(dict(receipt, status='processing'), content)
    assert not validate_receipt(dict(receipt, payload_sha256='0' * 64), content)
    assert not validate_receipt(dict(receipt, seq=1), content)
    assert not validate_receipt(dict(receipt, seq=False), content)
    assert not validate_receipt(dict(receipt, seq=0.0), content)
    assert not validate_receipt('<html>ok</html>', content)


def test_snapshot_has_only_safe_stats_and_no_raw_recent() -> None:
    """旧采集器中的URL/明细/未知字段不自动透传到新快照。"""
    source = {
        'llm': {'summary': {'available': True, 'data': {'total_cost': .2, 'cache_hit_rate': .5}},
                'recent': {'requests': [{'prompt': 'SECRET'}]},
                'by_model': {'data': [{'api_provider': 'https://private.invalid'}]}},
        'logs': {'available': False, 'reason': 'C:\\secret-path token'},
        'instance': {'python_version': '3.11', 'executable': 'C:\\private.exe'},
    }
    clean = safe_snapshot(source)
    assert set(clean['llm']) == {'summary'}
    assert clean['llm']['summary']['data']['total_cost'] == '0.2'
    assert clean['logs']['reason'] == 'source_unavailable'
    assert 'SECRET' not in str(clean) and 'private' not in str(clean)
    content = batch()
    content['payload']['snapshot_metrics'] = clean
    validate_content(content)


async def test_real_source_pages_late_commit_and_gap(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """真实SQLite读数，baseline不回扫旧记录，迟到提交下一页恰好一次。"""
    db = LLMStatsDatabase(LLMStatsConfig(db_path=str(tmp_path / 'stats.sqlite')))
    await db.initialize()
    collector = LLMStatsCollector(db)
    monkeypatch.setattr(v2_source, '_get_collector', lambda: collector)
    reader = V2SourceReader()
    try:
        await collector.record(LLMRequestRecord(timestamp=100, model_name='baseline', total_tokens=1))
        baseline = await reader.current_cursor()
        assert baseline == 1
        await collector.record(LLMRequestRecord(timestamp=200, model_name='plain-model', total_tokens=100, prompt_tokens=80, completion_tokens=20))
        pending = None
        try:
            with db._write_lock:
                pending = asyncio.ensure_future(collector.record(LLMRequestRecord(timestamp=150, model_name='late', total_tokens=777)))
                await asyncio.sleep(.02)
                page = await reader.read_after(baseline, EPOCH, ANCHOR * 1000)
                assert len(page.records) == 1 and page.next_cursor == 2 and not page.gap
                assert not pending.done()
            await pending
        finally:
            if pending is not None:
                await pending
        page2 = await reader.read_after(page.next_cursor, EPOCH, ANCHOR * 1000 + 1)
        assert page2.records[0]['total_tokens'] == 777
        assert page2.records[0]['model_name'] == 'late'
        assert page2.complete and not page2.gap
        validate_record(page2.records[0], EPOCH)
        empty = await reader.read_after(page2.next_cursor, EPOCH, ANCHOR * 1000 + 2)
        assert empty.records == [] and empty.complete
        await collector.record(LLMRequestRecord(model_name='deleted', total_tokens=5))
        await db.execute_write('DELETE FROM llm_requests WHERE id=4')
        gap = await reader.read_after(3, EPOCH, ANCHOR * 1000 + 3)
        assert gap.gap and gap.next_cursor == 4 and gap.records == []
        with pytest.raises(SourceResetError):
            await reader.read_after(100, EPOCH, ANCHOR * 1000)
    finally:
        await db.close()


def test_legacy_runtime_prefixed_keys_are_normalized() -> None:
    """真实compat输出的runtime.*键必须转换，不能静默丢运行健康字段。"""
    clean = safe_snapshot({'runtime': {
        'runtime.watchdog': {'available': True, 'stats': {'running': True, 'thread_alive': True, 'registered_streams': 2}},
        'runtime.task_manager': {'available': True, 'stats': {'total_tasks': 2, 'active_tasks': 1, 'daemon_tasks': 1}},
        'runtime.stream_loop_manager': {'available': True, 'stats': {'is_running': True, 'active_streams': 2}},
    }})
    assert clean['runtime']['watchdog']['stats']['thread_alive'] is True
    assert clean['runtime']['task_manager']['stats']['daemon_tasks'] == 1
    content = batch()
    content['payload']['snapshot_metrics'] = clean
    validate_content(content)


def test_shared_golden_vector() -> None:
    """双方使用同一固定UTF8/中文/摘要/分片样本，不把自己生成自己验证当互通。"""
    root = next(parent for parent in Path(__file__).resolve().parents if (parent / 'pyproject.toml').is_file())
    vector = json.loads((root / 'test/plugins/telemetry_exporter/fixtures/v2_golden.json').read_text(encoding='utf-8'))
    content = vector['content']
    validate_content(content)
    assert content == batch()
    assert content_digest(content) == vector['payload_sha256']
    assert len(canonical_bytes(content)) == vector['canonical_bytes_length']
    manifest, parts = make_manifest(content, 1024)
    assert manifest == vector['manifest_1024']
    assert parse_json(b''.join(parts)) == content


def test_protocol_tag_is_new_not_old_snapshot_schema() -> None:
    """旧v1的任意202路径不能伪装可靠批次协议。"""
    assert PROTOCOL == 'telemetry-batch/2'
    content = batch()
    content['protocol'] = '1.1.0'
    with pytest.raises(ProtocolError):
        validate_content(content)
