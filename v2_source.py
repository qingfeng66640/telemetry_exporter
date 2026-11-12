"""从框架已提交统计读取完整v2明细；游标只有Spool事务成功后才可推进。

来源plugin/service没有当前核心字段，明确unknown；不通过request_name猜测来源。
框架内部访问登记沿用llm.delta_queries，禁止修改src来补字段。
"""
from __future__ import annotations

from dataclasses import dataclass
import math
import re
from typing import Any

from .v2_codec import (
    MAX_INTEGER, MAX_STRING_LENGTH, ProtocolError, canonical_bytes, decimal_text,
    sha256_bytes, validate_record,
)

PAGE_SIZE = 1000
_COLUMNS = (
    'id,timestamp,model_name,model_identifier,request_name,prompt_tokens,completion_tokens,'
    'total_tokens,cache_hit_tokens,cache_miss_tokens,cache_write_tokens,cost,latency,'
    'success,error_type,stream,retry_count'
)


class SourceUnavailable(RuntimeError):
    """源尚未启用或无法读取；不是有效零用量。"""


class SourceResetError(RuntimeError):
    """源序号倒退，必须明确重新建立源代次，不可沿用旧身份重计。"""


@dataclass(frozen=True)
class SourcePage:
    """完整的源分页结果；返回本身不提交持久游标。"""

    records: list[dict[str, Any]]
    upper_id: int
    next_cursor: int
    complete: bool
    gap: bool
    source_proof: dict[str, Any] | None = None


def proof_for_record(record: dict[str, Any]) -> dict[str, Any]:
    """仅散列已规范化统计字段；观察时间变化不改变已采源锚点。"""
    return {
        "cursor": record["source_record_id"],
        "fingerprint": sha256_bytes(canonical_bytes({
            key: value for key, value in record.items() if key != "observed_at_ms"
        })),
    }


def _get_collector() -> Any:
    """已登记的框架统计入口，当前公共API没有ID分页和源水位。"""
    from src.kernel.llm import get_llm_stats_collector

    return get_llm_stats_collector()


def _count(value: Any) -> int | None:
    """保留null，拒绝非整数、bool、负值和无限值。"""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ProtocolError('invalid source count')
    if not math.isfinite(value) or value < 0 or int(value) != value or value > MAX_INTEGER:
        raise ProtocolError('invalid source count')
    return int(value)


def _milliseconds(value: Any) -> int | None:
    """源秒数转换为非负整毫秒，约定使用四舍五入至最近整数。"""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise ProtocolError('invalid source time')
    milliseconds = round(value * 1000)
    if milliseconds > MAX_INTEGER:
        raise ProtocolError('source time outside safe range')
    return milliseconds


def _wire_request_name(value: Any) -> str | None:
    """Escape protocol-forbidden controls and clip request labels to wire length."""
    if value is None or value == '':
        return None
    if not isinstance(value, str):
        raise ProtocolError('invalid source request name')

    chunks: list[str] = []
    length = 0
    for character in value:
        codepoint = ord(character)
        chunk = f'\\u{codepoint:04x}' if codepoint < 32 or codepoint == 127 else character
        if length + len(chunk) > MAX_STRING_LENGTH:
            break
        chunks.append(chunk)
        length += len(chunk)
    return ''.join(chunks) or None


def record_from_source(
    row: dict[str, Any], source_epoch: str, observed_at_ms: int,
) -> dict[str, Any]:
    """只构造白名单统计，保留模型身份与请求名原值，不包含base URL或正文。"""
    source_id = _count(row['id'])
    if source_id is None or source_id < 1:
        raise ProtocolError('invalid source row id')
    error = row.get('error_type')
    if error is not None and (not isinstance(error, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_.]{0,127}', error)):
        error = 'UnknownError'
    success, streaming = row.get('success'), row.get('stream')
    if success not in (0, 1, False, True) or streaming not in (0, 1, False, True):
        raise ProtocolError('invalid source result flag')
    request_name = _wire_request_name(row.get('request_name'))
    record = {
        'record_id': f'{source_epoch}:{source_id}', 'source_record_id': source_id,
        'request_recorded_at_ms': _milliseconds(row['timestamp']),
        'observed_at_ms': observed_at_ms,
        'model_id': row.get('model_identifier') or None,
        'model_name': row.get('model_name') or None,
        'provider_id': None,  # 现有api_provider实际存base_url，不能拿它冒充安全别名。
        'identity_mode': 'plain',
        'input_tokens': _count(row.get('prompt_tokens')),
        'output_tokens': _count(row.get('completion_tokens')),
        'total_tokens': _count(row.get('total_tokens')),
        'cache_read_tokens': _count(row.get('cache_hit_tokens')),
        'cache_miss_tokens': _count(row.get('cache_miss_tokens')),
        'cache_write_tokens': _count(row.get('cache_write_tokens')),
        'cache_metric_basis': 'read_plus_miss', 'cache_usage_status': 'legacy_ambiguous',
        'origin_plugin': None, 'origin_service': None, 'origin_component': None,
        'attribution_status': 'unknown',
        'request_name': request_name or None,
        'success': bool(success), 'error_type': error,
        'latency_ms': _milliseconds(row.get('latency')),
        'retry_count': _count(row.get('retry_count', 0)), 'is_streaming': bool(streaming),
        'cost': decimal_text(row.get('cost')), 'currency': None,
        'usage_status': 'legacy_ambiguous', 'source_record_granularity': 'source_record',
    }
    validate_record(record, source_epoch)
    return record


class V2SourceReader:
    """单语句读取上界、锚点与页；锚点是风险检测，不冒充源generation。"""

    def __init__(self) -> None:
        """仅持有Spool交付的锚点；不打开或写入源数据库。"""
        self._checkpoint: dict[str, Any] | None = None

    def set_checkpoint(self, proof: dict[str, Any] | None) -> None:
        """接受与持久游标一起提交的有界锚点，不凭本地文件名制造源身份。"""
        if proof is not None:
            if (
                not isinstance(proof, dict) or set(proof) != {"cursor", "fingerprint"}
                or type(proof["cursor"]) is not int or not 0 <= proof["cursor"] <= MAX_INTEGER
                or (proof["fingerprint"] is not None and (
                    not isinstance(proof["fingerprint"], str)
                    or not re.fullmatch(r"[0-9a-f]{64}", proof["fingerprint"])
                ))
            ):
                raise ProtocolError("invalid source proof")
        self._checkpoint = None if proof is None else dict(proof)

    async def current_cursor(self) -> int | None:
        """首次建立已存在记录基线；禁用返回None，绝不伪装空库0。"""
        collector = _get_collector()
        if collector is None or not collector.enabled:
            return None
        rows = await collector._db.execute_read(
            "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='llm_requests'),0) AS record_id"
        )
        cursor = _count(rows[0]['record_id'])
        if cursor is None:
            raise SourceUnavailable('missing committed cursor')
        return cursor

    async def read_after(self, cursor: int, source_epoch: str, observed_at_ms: int, limit: int = PAGE_SIZE) -> SourcePage:
        """有界分页，已删ID间隙显式标gap；晚提交更大ID由后续读取拾取。"""
        if type(cursor) is not int or not 0 <= cursor <= MAX_INTEGER:
            raise ProtocolError('invalid cursor')
        if type(limit) is not int or not 1 <= limit <= PAGE_SIZE:
            raise ProtocolError('invalid page limit')
        collector = _get_collector()
        if collector is None or not collector.enabled:
            raise SourceUnavailable('statistics disabled')
        # 单statement共享SQLite读视图，不更改核心连接/锁，也不持有源写事务。
        view = await collector._db.execute_read(
            f"""WITH boundary AS (
                SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='llm_requests'),0) AS upper_id
            ), selected AS (
                SELECT {_COLUMNS} FROM llm_requests
                WHERE id=? OR (id>? AND id<=(SELECT upper_id FROM boundary))
                ORDER BY id LIMIT ?
            )
            SELECT boundary.upper_id AS _source_upper, selected.*
            FROM boundary LEFT JOIN selected ON 1 ORDER BY selected.id
            """, (cursor, cursor, limit + 1),
        )
        if not view:
            raise SourceUnavailable('missing committed cursor')
        upper = _count(view[0]['_source_upper'])
        if upper is None:
            raise SourceUnavailable('missing committed cursor')
        if upper < cursor:
            raise SourceResetError('statistics source cursor moved backwards')
        anchor = next((row for row in view if row.get('id') == cursor), None)
        expected = self._checkpoint
        if expected is not None and expected['cursor'] != cursor:
            raise ProtocolError('source proof cursor mismatch')
        if expected is not None and expected['fingerprint'] is not None:
            if anchor is None:
                # 无法区分清理与源替换，停止推进而非伪造新基线。
                raise SourceUnavailable('source_anchor_unverifiable')
            actual = proof_for_record(record_from_source(anchor, source_epoch, observed_at_ms))
            if actual != expected:
                raise SourceResetError('statistics source anchor changed')
        rows = [row for row in view if row.get('id') is not None and row['id'] > cursor][:limit]
        next_cursor = cursor
        gap = False
        records = []
        for row in rows:
            record = record_from_source(row, source_epoch, observed_at_ms)
            source_id = record['source_record_id']
            if not next_cursor < source_id <= upper:
                raise ProtocolError('source row order invalid')
            gap |= source_id != next_cursor + 1
            next_cursor = source_id
            records.append(record)
        complete = next_cursor == upper or len(rows) < limit
        if complete and next_cursor < upper:
            gap = True
            next_cursor = upper
        proof: dict[str, Any] = {'cursor': next_cursor, 'fingerprint': None}
        if records and records[-1]['source_record_id'] == next_cursor:
            proof = proof_for_record(records[-1])
        elif anchor is not None and next_cursor == cursor:
            proof = proof_for_record(record_from_source(anchor, source_epoch, observed_at_ms))
        return SourcePage(records, upper, next_cursor, complete, gap, proof)


def safe_snapshot(snapshot: dict[str, Any]) -> dict[str, Any]:
    """从既有采集快照提取受限状态；拒绝明细、模型URL和任意异常文本透传。"""
    # 与codec共享白名单常量，无未知key的通用兜底。
    from .v2_codec import _SNAPSHOT_KEYS, _SNAPSHOT_LOG_LEVELS, _SNAPSHOT_SECTIONS

    def clean(value: Any, key: str, depth: int = 0) -> Any:
        """丢弃未知结构及不安全字符串；不可用标记不包含异常原文。"""
        if depth > 12:
            return None
        if key == 'other_levels':
            return value if type(value) is int and 0 <= value <= MAX_INTEGER else None
        if key == 'by_level':
            if not isinstance(value, dict):
                return {}
            return {
                level: count if type(count) is int and 0 <= count <= MAX_INTEGER else None
                for level, count in value.items() if level in _SNAPSHOT_LOG_LEVELS
            }
        if isinstance(value, dict):
            return {child: clean(item, child, depth + 1) for child, item in value.items() if child in _SNAPSHOT_KEYS}
        if isinstance(value, list):
            if key != 'names':
                return None
            return [item for item in value[:1000] if isinstance(item, str) and re.fullmatch(r'[A-Za-z0-9_.-]{1,256}', item)]
        if isinstance(value, float):
            return decimal_text(value) if math.isfinite(value) and value >= 0 else None
        if type(value) is int:
            return value if abs(value) <= MAX_INTEGER else None
        if value is None or type(value) is bool:
            return value
        if isinstance(value, str):
            if key == 'reason':
                return 'source_unavailable'
            if len(value) > 256 or any(mark in value for mark in ('://', '/', '\\', '\n', '\r')):
                return None
            return value
        return None

    normalized = dict(snapshot)
    logs = snapshot.get('logs')
    if isinstance(logs, dict) and isinstance(logs.get('data'), dict):
        data = logs['data']
        levels = data.get('by_level')
        if isinstance(levels, dict):
            excluded = [count for level, count in levels.items() if level not in _SNAPSHOT_LOG_LEVELS]
            if excluded:
                # 协议外级别只保留数量；未知或溢出不补零，也不外传动态标签。
                counts = [data.get('other_levels', 0), *excluded]
                other = None
                if all(type(count) is int and 0 <= count <= MAX_INTEGER for count in counts):
                    total = sum(counts)
                    if total <= MAX_INTEGER:
                        other = total
                normalized['logs'] = {**logs, 'data': {**data, 'other_levels': other}}
    runtime = snapshot.get('runtime')
    if isinstance(runtime, dict):
        # 现有compat公开形状是runtime.*键；v2明确规范化一层，非猜测字段。
        normalized['runtime'] = {
            key.removeprefix('runtime.'): value for key, value in runtime.items()
            if key.removeprefix('runtime.') in {'watchdog', 'task_manager', 'stream_loop_manager'}
        }
    result = {key: clean(value, key) for key, value in normalized.items() if key in _SNAPSHOT_SECTIONS}
    if isinstance(result.get('llm'), dict):
        result['llm'] = {key: value for key, value in result['llm'].items() if key == 'summary'}
    return result
