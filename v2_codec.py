"""可靠批次v2的确定性编码、明细校验与聚合；不执行网络或数据库操作。"""
from __future__ import annotations

from collections import defaultdict
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import json
import re
from typing import Any
from uuid import UUID

PROTOCOL = 'telemetry-batch/2'
SEMANTIC = 'committed_records_since_observation'
WINDOW_SECONDS = 300
MAX_INTEGER = 2**53 - 1
MAX_STRING_LENGTH = 256
# 模型身份独立于短标签；仍受整批编码预算限制，绝不截断身份。
MAX_MODEL_IDENTITY_LENGTH = 65536
MAX_BATCH_BYTES = 64 * 1024 * 1024
MAX_PART_BYTES = 256 * 1024
MAX_PARTS = 256
SMALL_REQUEST_BYTES = 1024 * 1024
_HASH_RE = re.compile(r'^[0-9a-f]{64}$')
_COST_RE = re.compile(r'^(?:0|[1-9][0-9]*)(?:\.[0-9]*[1-9])?$')
TOKEN_FIELDS = (
    'input_tokens', 'output_tokens', 'total_tokens', 'cache_read_tokens',
    'cache_miss_tokens', 'cache_write_tokens',
)
RECORD_FIELDS = frozenset({
    'record_id', 'source_record_id', 'request_recorded_at_ms', 'observed_at_ms',
    'model_id', 'model_name', 'provider_id', 'identity_mode', *TOKEN_FIELDS,
    'cache_metric_basis', 'cache_usage_status', 'origin_plugin', 'origin_service',
    'origin_component', 'attribution_status', 'request_name', 'success',
    'error_type', 'latency_ms', 'retry_count', 'is_streaming', 'cost', 'currency',
    'usage_status', 'source_record_granularity',
})
CONTENT_FIELDS = frozenset({
    'protocol', 'stream_id', 'source_epoch', 'seq', 'batch_id',
    'window_start', 'window_end', 'payload',
})
PAYLOAD_FIELDS = frozenset({
    'semantic', 'records_complete', 'coverage', 'request_records',
    'aggregate_rows', 'snapshot_metrics',
})
_SNAPSHOT_SECTIONS = frozenset({'runtime', 'streams', 'logs', 'plugins', 'events', 'instance', 'llm'})
_SNAPSHOT_LOG_LEVELS = frozenset({'TRACE', 'DEBUG', 'INFO', 'SUCCESS', 'WARNING', 'ERROR', 'CRITICAL'})
# 仅允许明确的统计结构键，禁止未知JSON文本藏在snapshot里。
_SNAPSHOT_KEYS = frozenset({
    *_SNAPSHOT_SECTIONS, 'available', 'reason', 'data', 'stats', 'summary',
    'watchdog', 'task_manager', 'stream_loop_manager', 'running', 'bound_chatters',
    'known_streams', 'count', 'names', 'enabled', 'thread_alive', 'is_running',
    'total_tasks', 'active_tasks', 'daemon_tasks', 'registered_streams', 'tick_interval',
    'total_process_cycles', 'max_concurrent_streams', 'total_loops', 'total_failures', 'uptime',
    'active_streams', 'handler_count', 'temporary_handler_count', 'event_type_count',
    'total_subscriptions', 'error', 'warning', 'critical', 'total', 'last_event_at',
    'other_levels', 'bad_timestamps', 'counter_epoch', 'counter_started_at', 'by_level',
    'semantic', 'scope', 'python_version',
    'platform', 'python_executable_name', 'window_hours', 'total_requests',
    'success_count', 'error_count', 'success_rate', 'total_prompt_tokens',
    'total_completion_tokens', 'total_tokens', 'total_cache_hit_tokens',
    'total_cache_miss_tokens', 'total_cost', 'avg_latency', 'cache_hit_rate',
})


class ProtocolError(ValueError):
    """报文不符合v2契约；异常文本只含字段说明，不回显原始值。"""


def _integer(value: Any, name: str, minimum: int = 0) -> int:
    """拒绝bool、浮点和不能精确跨语言表示的整数。"""
    if type(value) is not int or not minimum <= value <= MAX_INTEGER:
        raise ProtocolError(f'invalid integer: {name}')
    return value


def _uuid(value: Any, name: str) -> str:
    """身份格式固定，不能用路径或任意字符串代替UUID。"""
    try:
        if type(value) is not str or str(UUID(value)) != value:
            raise ValueError
    except (ValueError, AttributeError, TypeError) as exc:
        raise ProtocolError(f'invalid UUID: {name}') from exc
    return value


def _string(value: Any, name: str, *, nullable: bool = False, limit: int = MAX_STRING_LENGTH) -> None:
    """限制标签长度与控制字符，null表示真实未知。"""
    if value is None and nullable:
        return
    if not isinstance(value, str) or not value or len(value) > limit:
        raise ProtocolError(f'invalid string: {name}')
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ProtocolError(f'invalid control character: {name}')


def _json_value(value: Any, depth: int = 0) -> None:
    """确定性JSON不使用浮点、非字符串键或非JSON容器。"""
    if depth > 32:
        raise ProtocolError('JSON nesting too deep')
    if value is None or type(value) in (str, bool):
        return
    if type(value) is int:
        if abs(value) > MAX_INTEGER:
            raise ProtocolError('integer outside JSON safe range')
        return
    if isinstance(value, list):
        for item in value:
            _json_value(item, depth + 1)
        return
    if isinstance(value, dict) and all(type(key) is str for key in value):
        for item in value.values():
            _json_value(item, depth + 1)
        return
    raise ProtocolError('unsupported JSON value')


def canonical_bytes(value: Any) -> bytes:
    """双方约定的ASCII转义、排序、无空白JSON字节。"""
    _json_value(value)
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')


def parse_json(raw: bytes) -> Any:
    """拒绝重复键与特殊浮点，避免双方解析到不同内容。"""
    def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        """每个对象的同名键只允许出现一次。"""
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ProtocolError('duplicate JSON key')
            result[key] = value
        return result

    try:
        value = json.loads(raw.decode('utf-8'), object_pairs_hook=unique)
        _json_value(value)
        return value
    except (UnicodeError, json.JSONDecodeError, RecursionError) as exc:
        raise ProtocolError('invalid JSON') from exc


def sha256_bytes(raw: bytes) -> str:
    """摘要只依赖冻结字节，不依赖传输重试次数。"""
    return hashlib.sha256(raw).hexdigest()


def decimal_text(value: Any) -> str | None:
    """有限非负金额统一为无指数且无多余末尾0的十进制字符串。"""
    if value is None:
        return None
    if isinstance(value, bool) or len(str(value)) > 1024:
        raise ProtocolError('invalid cost')
    try:
        decimal = Decimal(str(value))
        if not decimal.is_finite() or decimal < 0:
            raise InvalidOperation
        if not decimal:
            return '0'
        # 先限规范化展开宽度，不能先format一个巨大指数消耗无界内存。
        if decimal.adjusted() > 1023 or decimal.as_tuple().exponent < -1022:
            raise InvalidOperation
        result = format(decimal, 'f')
        if '.' in result:
            result = result.rstrip('0').rstrip('.')
        if len(result) > 1024:
            raise InvalidOperation
        return result
    except (InvalidOperation, ValueError) as exc:
        raise ProtocolError('invalid cost') from exc


def validate_record(record: dict[str, Any], source_epoch: str) -> None:
    """逐条白名单校验，不能让正文/密钥字段随意透传。"""
    if not isinstance(record, dict) or set(record) != RECORD_FIELDS:
        raise ProtocolError('record fields mismatch')
    source_id = _integer(record['source_record_id'], 'source_record_id', 1)
    if record['record_id'] != f'{source_epoch}:{source_id}':
        raise ProtocolError('record identity mismatch')
    for name in ('request_recorded_at_ms', 'observed_at_ms', 'retry_count'):
        _integer(record[name], name)
    for name in (*TOKEN_FIELDS, 'latency_ms'):
        if record[name] is not None:
            _integer(record[name], name)
    _string(record['model_id'], 'model_id', nullable=True, limit=MAX_MODEL_IDENTITY_LENGTH)
    _string(record['model_name'], 'model_name', nullable=True, limit=MAX_MODEL_IDENTITY_LENGTH)
    for name in ('provider_id', 'origin_plugin', 'origin_service', 'origin_component', 'error_type', 'currency'):
        _string(record[name], name, nullable=True)
    provider = record['provider_id']
    if provider is not None and any(mark in provider for mark in ('://', '/', '\\', '@', '?')):
        raise ProtocolError('provider_id must be an alias, not URL')
    if record['error_type'] is not None and not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_.]{0,127}', record['error_type']):
        raise ProtocolError('invalid error type')
    _string(record['request_name'], 'request_name', nullable=True)
    for name in ('success', 'is_streaming'):
        if type(record[name]) is not bool:
            raise ProtocolError(f'invalid boolean: {name}')
    if record['identity_mode'] != 'plain' or record['cache_metric_basis'] != 'read_plus_miss':
        raise ProtocolError('identity or cache basis mismatch')
    if record['cache_usage_status'] not in ('reported', 'legacy_ambiguous', 'unavailable'):
        raise ProtocolError('cache status invalid')
    if record['usage_status'] != 'legacy_ambiguous':
        raise ProtocolError('usage status invalid')
    if record['source_record_granularity'] != 'source_record':
        raise ProtocolError('unsupported source record granularity')
    if record['attribution_status'] not in ('unknown', 'explicit'):
        raise ProtocolError('attribution status invalid')
    if record['attribution_status'] == 'unknown' and any(record[name] is not None for name in ('origin_plugin', 'origin_service', 'origin_component')):
        raise ProtocolError('unknown attribution must not invent origin')
    if record['attribution_status'] == 'explicit' and not any(record[name] for name in ('origin_plugin', 'origin_service', 'origin_component')):
        raise ProtocolError('explicit attribution requires origin')
    cost = record['cost']
    if cost is not None and (type(cost) is not str or len(cost) > 1024 or not _COST_RE.fullmatch(cost) or decimal_text(cost) != cost):
        raise ProtocolError('cost is not canonical decimal')
    canonical_bytes(record)


def aggregate_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """从同一明细集合产生完整三维校验行，unknown不自动变零。"""
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    groups[('window', 'all')] = []
    for record in records:
        groups[('window', 'all')].append(record)
        model = canonical_bytes([record['model_id'], record['model_name'], record['provider_id']]).decode('ascii')
        origin = canonical_bytes([record['origin_plugin'], record['origin_service'], record['origin_component']]).decode('ascii')
        groups[('model', model)].append(record)
        groups[('origin', origin)].append(record)
    rows: list[dict[str, Any]] = []
    for (dimension, key), items in groups.items():
        row: dict[str, Any] = {
            'row_id': sha256_bytes(canonical_bytes([dimension, key])),
            'dimension': dimension, 'key': key, 'request_count': len(items),
            'success_count': sum(item['success'] for item in items),
            'error_count': sum(not item['success'] for item in items),
        }
        for source, target in [(key, key) for key in TOKEN_FIELDS] + [('latency_ms', 'latency_total_ms')]:
            values = [item[source] for item in items]
            row[target] = None if any(value is None for value in values) else sum(values)
        costs = [item['cost'] for item in items]
        with localcontext() as context:
            context.prec = 2 * max((len(value) for value in costs if value is not None), default=1) + len(str(len(costs))) + 2
            row['cost'] = None if any(value is None for value in costs) else decimal_text(sum((Decimal(value) for value in costs), Decimal(0)))
        rows.append(row)
    return sorted(rows, key=lambda row: row['row_id'])


def _validate_snapshot(value: Any, key: str = '', depth: int = 0) -> None:
    """快照只保留统计结构；新协议不允许任意对象藏敏感正文。"""
    if depth > 12:
        raise ProtocolError('snapshot nesting too deep')
    if key == 'other_levels':
        if value is not None:
            _integer(value, 'other_levels')
        return
    if key == 'by_level':
        if not isinstance(value, dict) or not set(value) <= _SNAPSHOT_LOG_LEVELS:
            raise ProtocolError('invalid log level breakdown')
        for count in value.values():
            if count is not None:
                _integer(count, 'log_level_count')
        return
    if key == 'counter_epoch':
        _uuid(value, key)
        return
    if key == 'counter_started_at':
        if not isinstance(value, str) or not _COST_RE.fullmatch(value):
            raise ProtocolError('invalid log counter timestamp')
        return
    if isinstance(value, dict):
        if ('counter_epoch' in value) != ('counter_started_at' in value):
            raise ProtocolError('incomplete log counter identity')
        for child, item in value.items():
            if child not in _SNAPSHOT_KEYS:
                raise ProtocolError('unknown snapshot key')
            _validate_snapshot(item, child, depth + 1)
    elif isinstance(value, list):
        if key != 'names' or len(value) > 1000:
            raise ProtocolError('unsupported snapshot list')
        for item in value:
            _string(item, 'plugin_name')
    elif isinstance(value, str):
        if len(value) > 256 or any(ch in value for ch in ('://', '\\', '\n', '\r')):
            raise ProtocolError('unsafe snapshot string')
    elif value is not None and type(value) not in (int, bool):
        raise ProtocolError('invalid snapshot scalar')


def validate_content(content: dict[str, Any], *, enforce_size: bool = True) -> None:
    """整批身份、窗口、明细和聚合必须一致，禁止部分成功确认。"""
    if not isinstance(content, dict) or set(content) != CONTENT_FIELDS or content['protocol'] != PROTOCOL:
        raise ProtocolError('content fields mismatch')
    stream = _uuid(content['stream_id'], 'stream_id')
    epoch = _uuid(content['source_epoch'], 'source_epoch')
    seq = _integer(content['seq'], 'seq')
    start = _integer(content['window_start'], 'window_start')
    end = _integer(content['window_end'], 'window_end')
    if start % WINDOW_SECONDS or end != start + WINDOW_SECONDS or start < seq * WINDOW_SECONDS:
        raise ProtocolError('invalid batch window')
    if content['batch_id'] != f'{stream}:{seq}':
        raise ProtocolError('batch identity mismatch')
    payload = content['payload']
    if not isinstance(payload, dict) or set(payload) != PAYLOAD_FIELDS or payload['semantic'] != SEMANTIC or payload['records_complete'] is not True:
        raise ProtocolError('payload fields mismatch')
    coverage = payload['coverage']
    if not isinstance(coverage, dict) or set(coverage) != {'status', 'reasons'}:
        raise ProtocolError('coverage shape invalid')
    reasons = coverage['reasons']
    if coverage['status'] not in ('complete', 'partial', 'unavailable') or not isinstance(reasons, list) or len(reasons) > 32 or len(set(reasons)) != len(reasons):
        raise ProtocolError('coverage status invalid')
    if any(not isinstance(reason, str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', reason) for reason in reasons):
        raise ProtocolError('invalid coverage reason')
    if (coverage['status'] == 'complete') != (not reasons):
        raise ProtocolError('coverage reasons inconsistent')
    records = payload['request_records']
    if not isinstance(records, list):
        raise ProtocolError('request_records must be a list')
    previous = 0
    for record in records:
        validate_record(record, epoch)
        if record['source_record_id'] <= previous:
            raise ProtocolError('records must be strictly ID ordered')
        previous = record['source_record_id']
        if not start * 1000 <= record['observed_at_ms'] < end * 1000:
            raise ProtocolError('record observation outside batch window')
    if canonical_bytes(payload['aggregate_rows']) != canonical_bytes(aggregate_records(records)):
        raise ProtocolError('aggregate mismatch')
    snapshots = payload['snapshot_metrics']
    if not isinstance(snapshots, dict) or not set(snapshots) <= _SNAPSHOT_SECTIONS:
        raise ProtocolError('snapshot sections invalid')
    _validate_snapshot(snapshots)
    raw = canonical_bytes(content)
    if enforce_size and len(raw) > MAX_BATCH_BYTES:
        raise ProtocolError('batch exceeds negotiated maximum')


def make_content(
    stream_id: str, source_epoch: str, seq: int, anchor: int,
    records: list[dict[str, Any]], coverage: dict[str, Any], snapshot_metrics: dict[str, Any],
    *, enforce_size: bool = True,
) -> dict[str, Any]:
    """由封存事务调用；返回与seq/anchor唯一绑定的内容。"""
    start = anchor + seq * WINDOW_SECONDS
    content = {
        'protocol': PROTOCOL, 'stream_id': stream_id, 'source_epoch': source_epoch,
        'seq': seq, 'batch_id': f'{stream_id}:{seq}',
        'window_start': start, 'window_end': start + WINDOW_SECONDS,
        'payload': {
            'semantic': SEMANTIC, 'records_complete': True, 'coverage': coverage,
            'request_records': sorted(records, key=lambda record: record['source_record_id']),
            'aggregate_rows': aggregate_records(records), 'snapshot_metrics': snapshot_metrics,
        },
    }
    validate_content(content, enforce_size=enforce_size)
    return content


def content_digest(content: dict[str, Any]) -> str:
    """完整content摘要不包括摘要字段自身。"""
    return sha256_bytes(canonical_bytes(content))


def make_manifest(content: dict[str, Any], part_bytes: int = MAX_PART_BYTES) -> tuple[dict[str, Any], list[bytes]]:
    """将同一冻结content分片，不改变逻辑内容与批次身份。"""
    validate_content(content)
    _integer(part_bytes, 'part_bytes', 1)
    if part_bytes > MAX_PART_BYTES:
        raise ProtocolError('part size exceeds maximum')
    raw = canonical_bytes(content)
    parts = [raw[start:start + part_bytes] for start in range(0, len(raw), part_bytes)]
    if len(parts) > MAX_PARTS:
        raise ProtocolError('too many parts')
    return ({
        'protocol': PROTOCOL, 'stream_id': content['stream_id'], 'seq': content['seq'],
        'batch_id': content['batch_id'], 'payload_sha256': sha256_bytes(raw),
        'content_bytes': len(raw), 'part_sha256': [sha256_bytes(part) for part in parts],
        'part_bytes': [len(part) for part in parts],
    }, parts)


def validate_receipt(receipt: Any, content: dict[str, Any]) -> bool:
    """只认身份摘要匹配的整批持久回执，不能把202或分片确认当成功。"""
    return isinstance(receipt, dict) and type(receipt.get('seq')) is int and receipt.get('status') in ('stored', 'already_stored') and all(
        receipt.get(key) == value for key, value in {
            'protocol': PROTOCOL, 'stream_id': content['stream_id'], 'seq': content['seq'],
            'batch_id': content['batch_id'], 'payload_sha256': content_digest(content),
        }.items()
    )
