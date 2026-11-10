"""按已提交记录ID采集观测增量，不将异步迟到写入漏在时间游标之前。

window_start/end是观测边界，不是请求发生时间账单。首次/重载回扫为partial；
之后只消费(last_record_id, committed_upper_id]。ID仅保存在本地，失败/取消不前移。
通过已登记的llm.delta_queries读取框架内部统计数据库，严禁为此修改核心代码。
"""
from __future__ import annotations

import asyncio
import math
import time
from typing import Any

from src.app.plugin_system.api.log_api import get_logger

from .delta_records import MAX_MODEL_ROWS, MAX_REQUEST_NAME_ROWS, RecordAggregate
from .projector import TelemetryProjector

logger = get_logger(__name__)
SEMANTIC = 'committed_records_since_observation'
PAGE_SIZE = 1000
# 只读统计白名单：不包含prompt、response、异常正文或stream_id。
_RECORD_COLUMNS = (
    'id, timestamp, model_name, model_identifier, api_provider, request_name, '
    'prompt_tokens, completion_tokens, total_tokens, cache_hit_tokens, '
    'cache_miss_tokens, cost, latency, success'
)


def _get_collector() -> Any:
    """获取已登记的框架内部统计入口，llm_api尚未暴露ID游标读取。"""
    from src.kernel.llm import get_llm_stats_collector

    return get_llm_stats_collector()


class DeltaCollector:
    """有界分页读取固定ID上界，三个维度共享已读取的同一批行。"""

    def __init__(self, projector: TelemetryProjector | None = None) -> None:
        """水位不持久化；重新加载时重新输出partial基线。"""
        self._projector = projector
        self._last_collected_at: float | None = None
        self._last_record_id: int | None = None
        self._database: Any = None
        self._lock = asyncio.Lock()

    @property
    def last_collected_at(self) -> float | None:
        """上一轮完整成功的观测结束时刻。"""
        return self._last_collected_at

    @property
    def last_record_id(self) -> int | None:
        """本地已消费ID水位，仅供诊断和测试，不出境。"""
        return self._last_record_id

    def reset(self) -> None:
        """清除本地水位，下一次采集成为partial基线。"""
        self._last_collected_at = None
        self._last_record_id = None
        self._database = None

    async def collect(self) -> dict[str, Any]:
        """失败仅使增量段不可用；取消传播给外层源超时，不提交任何水位。"""
        async with self._lock:
            try:
                collector = _get_collector()
                if collector is None or not collector.enabled:
                    return {'available': False, 'reason': 'llm stats disabled'}
                return await self._collect_committed(collector)
            except Exception as exc:
                logger.warning(f'增量采集失败，本段不可用: {type(exc).__name__}')
                return {'available': False, 'reason': type(exc).__name__}

    async def _collect_committed(self, collector: Any) -> dict[str, Any]:
        """固定已提交高水位，读完/脱敏完成后再一次性提交状态。"""
        now = time.time()
        if not math.isfinite(now):
            raise ValueError('invalid observation time')
        if self._last_collected_at is not None and now <= self._last_collected_at:
            return {'available': False, 'reason': 'clock has not advanced'}
        database = collector._db
        upper_rows = await database.execute_read(
            "SELECT COALESCE((SELECT seq FROM sqlite_sequence "
            "WHERE name = 'llm_requests'), 0) AS record_id"
        )
        upper = int(upper_rows[0]['record_id'])
        baseline = (
            self._last_record_id is None or database is not self._database
            or upper < self._last_record_id
        )
        lower = 0 if baseline else self._last_record_id
        if lower is None or upper < 0:
            raise ValueError('invalid committed record cursor')
        if baseline:
            hours = self._window_hours(collector)
            # 0表示不限窗口；起点0仅标记partial历史基线，不承诺自纪元起完整。
            start = 0.0 if hours == 0 else now - hours * 3600
            limited_history = hours > 0
        else:
            start = self._last_collected_at
            limited_history = False
        if start is None:
            raise ValueError('missing observation boundary')
        aggregate, seen = await self._read_interval(database, lower, upper, start, now, limited_history)
        data = aggregate.result()
        if self._projector is not None:
            data['by_model'] = [self._projector.project_model_identity(row) for row in data['by_model']]
            data['by_request_name'] = [
                self._projector.project_request_name_row(row) for row in data['by_request_name']
            ]
        # 非基线段的ID缺口表示未读数据已被清理等覆盖不足，不能宣称完整。
        data.update(window_start=start, window_end=now, partial=baseline or seen != upper - lower,
                    semantic=SEMANTIC)
        self._last_collected_at = now
        self._last_record_id = upper
        self._database = database
        return {'available': True, 'data': data}

    @staticmethod
    def _window_hours(collector: Any) -> float:
        """基线回扫长度必须来自真实配置，配置异常时整段不可用。"""
        hours = float(collector.window_hours)
        if not math.isfinite(hours) or hours < 0:
            raise ValueError('invalid statistics window')
        return hours

    @staticmethod
    async def _read_interval(
        database: Any, lower: int, upper: int, start: float, end: float, baseline: bool,
    ) -> tuple[RecordAggregate, int]:
        """分页上界固定，跨页新提交留给下一段；内存仅一页及有限归因桶。"""
        aggregate = RecordAggregate()
        cursor = lower
        seen = 0
        while cursor < upper:
            rows = await database.execute_read(
                f'SELECT {_RECORD_COLUMNS} FROM llm_requests '
                'WHERE id > ? AND id <= ? ORDER BY id LIMIT ?',
                (cursor, upper, PAGE_SIZE),
            )
            if not rows:
                break
            for row in rows:
                row_id = int(row['id'])
                if not cursor < row_id <= upper:
                    raise ValueError('non-monotonic statistics record')
                cursor = row_id
                seen += 1
                timestamp = float(row['timestamp'])
                if not math.isfinite(timestamp):
                    raise ValueError('invalid request timestamp')
                # 正常段不按timestamp过滤，因此在此前观测后迟到提交的记录不会漏掉。
                if not baseline or start <= timestamp <= end:
                    aggregate.add(row)
            await asyncio.sleep(0)  # 页间允许取消，取消后不得提交半成品水位。
        return aggregate, seen


__all__ = ['DeltaCollector', 'MAX_MODEL_ROWS', 'MAX_REQUEST_NAME_ROWS', 'SEMANTIC']
