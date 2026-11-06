"""对已提交统计记录做有界聚合，三个维度共享同一批记录。"""
from __future__ import annotations

import math
from typing import Any

MAX_MODEL_ROWS = 20
MAX_REQUEST_NAME_ROWS = 20
MAX_IDENTITY_VALUES = 20
TOKEN_FIELDS = ('prompt_tokens', 'completion_tokens', 'total_tokens', 'cache_hit_tokens', 'cache_miss_tokens')


def _number(value: Any) -> float:
    """非有限源数据不能伪装成精确零用量。"""
    number = float(value)
    if not math.isfinite(number):
        raise ValueError('non-finite statistics value')
    return number


class MetricBucket:
    """仅保存可加量，输出时重算比率和平均值。"""

    def __init__(self) -> None:
        """创建常量空间的计量桶。"""
        self.count = 0
        self.success = 0
        self.tokens = dict.fromkeys(TOKEN_FIELDS, 0)
        self.cost = 0.0
        self.latency = 0.0
        self.first: float | None = None
        self.last: float | None = None
        self.identities: dict[str, set[str]] = {
            'model_identifiers': set(), 'model_names': set(), 'base_urls': set(),
        }

    def add(self, row: dict[str, Any], *, identities: bool = False) -> bool:
        """计入一条合法记录；身份集合超容量时返回False供上层丢弃该维度。"""
        timestamp = _number(row['timestamp'])
        self.count += 1
        self.success += int(bool(row['success']))
        for name in TOKEN_FIELDS:
            value = _number(row[name])
            if value < 0 or not value.is_integer():
                raise ValueError('invalid token count')
            self.tokens[name] += int(value)
        self.cost += _number(row['cost'])
        self.latency += _number(row['latency'])
        self.first = timestamp if self.first is None else min(self.first, timestamp)
        self.last = timestamp if self.last is None else max(self.last, timestamp)
        if identities:
            for source, target in (
                ('model_identifier', 'model_identifiers'),
                ('model_name', 'model_names'), ('api_provider', 'base_urls'),
            ):
                value = str(row[source])
                if value:
                    self.identities[target].add(value)
                if len(self.identities[target]) > MAX_IDENTITY_VALUES:
                    return False
        return True

    def summary(self) -> dict[str, Any]:
        """形成与窗口摘要同名的统计字段，不输出身份或原始记录。"""
        hit = self.tokens['cache_hit_tokens']
        cache_total = hit + self.tokens['cache_miss_tokens']
        if not math.isfinite(self.cost) or not math.isfinite(self.latency):
            raise ValueError('statistics aggregate overflow')
        return {
            'total_requests': self.count, 'success_count': self.success,
            'error_count': self.count - self.success,
            'success_rate': self.success / self.count if self.count else 0.0,
            'total_prompt_tokens': self.tokens['prompt_tokens'],
            'total_completion_tokens': self.tokens['completion_tokens'],
            'total_tokens': self.tokens['total_tokens'],
            'total_cache_hit_tokens': hit,
            'total_cache_miss_tokens': self.tokens['cache_miss_tokens'],
            'cache_hit_rate': hit / cache_total if cache_total else 0.0,
            'total_cost': round(self.cost, 6),
            'avg_latency': round(self.latency / self.count, 4) if self.count else 0.0,
        }

    def request_summary(self, name: str) -> dict[str, Any]:
        """保留既有request_name字段名与归因集合。"""
        result = self.summary()
        result['request_name'] = name
        result['request_count'] = result.pop('total_requests')
        result['average_latency'] = result.pop('avg_latency')
        result['first_request_at'] = self.first
        result['last_request_at'] = self.last
        result['average_request_interval_seconds'] = (
            (self.last - self.first) / (self.count - 1)
            if self.count > 1 and self.first is not None and self.last is not None else 0.0
        )
        for source, target in (
            ('prompt_tokens', 'average_prompt_tokens_per_request'),
            ('completion_tokens', 'average_completion_tokens_per_request'),
            ('total_tokens', 'average_tokens_per_request'),
        ):
            result[target] = self.tokens[source] / self.count if self.count else 0.0
        result.update({key: sorted(values) for key, values in self.identities.items()})
        models = result['model_identifiers']
        result['model_identifier'] = models[0] if len(models) == 1 else ''
        return result


class RecordAggregate:
    """摘要始终累计；超容量归因维度整段标截断，不输出伪完整排行。"""

    def __init__(self) -> None:
        """创建有界的两个归因维度。"""
        self.total = MetricBucket()
        self.models: dict[tuple[str, str, str], MetricBucket] = {}
        self.names: dict[str, MetricBucket] = {}
        self.model_truncated = False
        self.name_truncated = False

    def add(self, row: dict[str, Any]) -> None:
        """只从同一条读取记录推进全部统计，避免多查询视图不一致。"""
        self.total.add(row)
        if not self.model_truncated:
            key = tuple(str(row[name]) for name in ('model_name', 'model_identifier', 'api_provider'))
            if key not in self.models and len(self.models) >= MAX_MODEL_ROWS:
                self.model_truncated = True
                self.models.clear()
            else:
                self.models.setdefault(key, MetricBucket()).add(row)
        if not self.name_truncated:
            name = str(row['request_name'] or '(unnamed)')
            if name not in self.names and len(self.names) >= MAX_REQUEST_NAME_ROWS:
                self.name_truncated = True
                self.names.clear()
            elif not self.names.setdefault(name, MetricBucket()).add(row, identities=True):
                self.name_truncated = True
                self.names.clear()

    def result(self) -> dict[str, Any]:
        """导出未脱敏的有限聚合，调用方必须在出境前执行统一脱敏。"""
        models = [
            dict(bucket.summary(), model_name=key[0], model_identifier=key[1], api_provider=key[2])
            for key, bucket in self.models.items()
        ]
        names = [bucket.request_summary(name) for name, bucket in self.names.items()]
        return {
            'summary': self.total.summary(),
            'by_model': sorted(models, key=lambda row: -row['total_requests']),
            'by_request_name': sorted(names, key=lambda row: (-row['total_tokens'], row['request_name'])),
            'by_model_truncated': self.model_truncated,
            'by_request_name_truncated': self.name_truncated,
        }
