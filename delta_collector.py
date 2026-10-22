"""区间增量采集（``llm_delta`` 段）。

**为什么需要它**

``llm.summary`` 等聚合值是**滑动窗口**读数：某时刻报的是"过去 5 小时的总量"。
相邻两次推送的窗口彼此重叠，把它们累加会把同一批 token 重复计入
（5 小时窗口 / 5 分钟推送 = 60 倍）。

真正的区间增量只有一种来源：**显式时间范围的聚合查询**。框架里已经有两个可用的原语：

- ``collector.get_by_time_range(start_ts, end_ts)``
  → 区间内的全量摘要（requests / success / error / tokens / cost / latency / 缓存率）
- ``collector.get_request_name_window_summary(start_ts, end_ts, limit)``
  → 区间内按 request_name 的聚合

⚠️ **合规性**：这两个方法所在的 ``src.kernel.llm.stats`` 属于框架内部符号，
未通过 ``llm_api`` 暴露给插件（``llm_api.__all__`` 里只有 6 个窗口版函数）。
本模块按插件既有的惯例走**已登记的不合规引用**，登记项见
:mod:`plugins.telemetry_exporter.compliance` 的 ``llm.delta_queries``。

**口径**

- ``window_start`` = 上一次成功采集的时刻，``window_end`` = 本次采集时刻。
- 进程刚启动时没有上一轮，``window_start`` 退化为 ``now - window_hours * 3600``，
  此时该窗口**不完整**，置 ``partial = true``。
- 插件热重载会清零上一轮状态，此时同样退化为不完整窗口。
"""

from __future__ import annotations

import time
from typing import Any

from src.app.plugin_system.api.log_api import get_logger

from .masker import IdentifierMasker

logger = get_logger(__name__)

#: 按模型聚合时保留的条目上限（避免报文膨胀）。
MAX_MODEL_ROWS = 20
#: 按 request_name 聚合时保留的条目上限。
MAX_REQUEST_NAME_ROWS = 20


def _get_collector() -> Any:
    """拿到框架的 LLM 统计收集器。

    不合规引用：``src.kernel.llm.stats.get_llm_stats_collector``。
    登记项 key = ``llm.delta_queries``。
    """
    from src.kernel.llm import get_llm_stats_collector

    return get_llm_stats_collector()


def _empty_summary() -> dict[str, Any]:
    return {
        "total_requests": 0,
        "success_count": 0,
        "error_count": 0,
        "success_rate": 0.0,
        "total_prompt_tokens": 0,
        "total_completion_tokens": 0,
        "total_tokens": 0,
        "total_cache_hit_tokens": 0,
        "total_cache_miss_tokens": 0,
        "cache_hit_rate": 0.0,
        "total_cost": 0.0,
        "avg_latency": 0.0,
    }


def _normalize_summary(raw: Any) -> dict[str, Any]:
    """把框架返回的摘要规整成稳定的字段集。"""
    if not isinstance(raw, dict):
        return _empty_summary()
    out = _empty_summary()
    for key in (
        "total_requests",
        "success_count",
        "error_count",
        "total_prompt_tokens",
        "total_completion_tokens",
        "total_tokens",
        "total_cache_hit_tokens",
        "total_cache_miss_tokens",
    ):
        value = raw.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            out[key] = int(value)
    for key in ("success_rate", "cache_hit_rate", "total_cost", "avg_latency"):
        value = raw.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            out[key] = float(value)
    return out


def _mask_model_rows(
    rows: Any, masker: IdentifierMasker | None
) -> list[dict[str, Any]]:
    """把按模型聚合的行脱敏后返回。

    复用框架既有的 :meth:`IdentifierMasker.mask_model_identity` ——
    它会把 ``model_name`` / ``model_identifier`` / ``api_provider``
    替换成对应的 ``*_hash``（或按配置保留明文）。
    """
    if not isinstance(rows, list):
        return []
    out: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        if masker is not None:
            item = masker.mask_model_identity(row)
        else:
            item = dict(row)
        out.append(item)
        if len(out) >= MAX_MODEL_ROWS:
            break
    return out


def _mask_request_name_rows(
    rows: Any, masker: IdentifierMasker | None
) -> list[dict[str, Any]]:
    """把按 request_name 的聚合行脱敏后返回。

    该结构的计数字段叫 ``request_count``（不是 ``total_requests``），
    且含 ``model_identifiers`` / ``model_names`` / ``base_urls`` 三个集合字段。
    """
    if not isinstance(rows, list):
        return []
    out: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        if masker is not None:
            item = masker.mask_by_request_name_row(row)
        else:
            item = dict(row)
        # 集合字段不能直接 JSON 序列化，统一转成排序后的列表
        for key in ("model_identifiers", "model_names", "base_urls"):
            value = item.get(key)
            if isinstance(value, set):
                item[key] = sorted(str(v) for v in value)
        out.append(item)
        if len(out) >= MAX_REQUEST_NAME_ROWS:
            break
    return out


class DeltaCollector:
    """采集区间增量。

    维护"上一次采集时刻"，每次采集时对 ``(last_collected_at, now)`` 区间
    做一次聚合查询。窗口值与增量值**互不干扰**：``llm.summary`` 仍然照常上报，
    新增的 ``llm_delta`` 段提供不重叠的增量口径。
    """

    def __init__(self, masker: IdentifierMasker | None = None) -> None:
        self._masker = masker
        self._last_collected_at: float | None = None
        self._last_window_hours: float | None = None

    # ------------------------------------------------------------------
    # 状态
    # ------------------------------------------------------------------
    @property
    def last_collected_at(self) -> float | None:
        return self._last_collected_at

    def reset(self) -> None:
        """清空状态（插件热重载时调用）。"""
        self._last_collected_at = None
        self._last_window_hours = None

    # ------------------------------------------------------------------
    # 采集
    # ------------------------------------------------------------------
    async def collect(self) -> dict[str, Any]:
        """采集一个增量段。

        Returns:
            ``{"available": True, "data": {...}}`` 或 ``{"available": False, "reason": ...}``
        """
        now = time.time()
        try:
            collector = _get_collector()
        except Exception as exc:
            logger.warning(f"增量采集：取收集器失败 {type(exc).__name__}: {exc}")
            return {"available": False, "reason": type(exc).__name__}

        if collector is None or not getattr(collector, "enabled", False):
            return {"available": False, "reason": "llm stats disabled"}

        # --- 确定区间 ---
        window_hours = self._safe_window_hours(collector)
        partial = False
        start = self._last_collected_at
        if start is None:
            # 首次采集（或热重载后）：退化为一个完整窗口，但标记为不完整
            partial = True
            if window_hours and window_hours > 0:
                start = now - window_hours * 3600
            else:
                start = now - 3600.0

        if start >= now:
            # 时钟回拨或异常，钳制到 1 秒窗口，避免非法区间
            start = now - 1.0
            partial = True

        try:
            summary_raw = await collector.get_by_time_range(start_ts=start, end_ts=now)
        except Exception as exc:
            logger.warning(f"增量采集：区间摘要失败 {type(exc).__name__}: {exc}")
            return {"available": False, "reason": type(exc).__name__}

        summary = _normalize_summary(summary_raw)

        # --- 按模型 ---
        by_model: list[dict[str, Any]] = []
        try:
            model_rows = await self._query_by_model(collector, start, now)
            by_model = _mask_model_rows(model_rows, self._masker)
        except Exception as exc:
            logger.warning(f"增量采集：按模型聚合失败 {type(exc).__name__}: {exc}")

        # --- 按 request_name ---
        by_request_name: list[dict[str, Any]] = []
        try:
            name_rows = await collector.get_request_name_window_summary(
                start_ts=start, end_ts=now, limit=MAX_REQUEST_NAME_ROWS
            )
            by_request_name = _mask_request_name_rows(name_rows, self._masker)
        except Exception as exc:
            logger.warning(f"增量采集：按 request_name 聚合失败 {type(exc).__name__}: {exc}")

        # --- 更新状态（只有成功才推进，避免失败后区间被跳过） ---
        self._last_collected_at = now
        self._last_window_hours = window_hours

        return {
            "available": True,
            "data": {
                "window_start": start,
                "window_end": now,
                "partial": partial,
                "summary": summary,
                "by_model": by_model,
                "by_request_name": by_request_name,
            },
        }

    @staticmethod
    def _safe_window_hours(collector: Any) -> float | None:
        try:
            value = getattr(collector, "window_hours", None)
            if value is None:
                return None
            return max(float(value), 0.0)
        except Exception:
            return None

    @staticmethod
    async def _query_by_model(
        collector: Any, start: float, end: float
    ) -> list[dict[str, Any]]:
        """按模型聚合区间内的用量。

        框架的 ``get_by_model()`` 只支持滑动窗口，没有显式区间版本。
        这里直接走底层 ``_db.execute_read`` 跑一条带时间范围的 GROUP BY，
        与 ``get_by_model()`` 的字段口径保持一致。
        """
        db = getattr(collector, "_db", None)
        if db is None:
            return []

        sql = """
            SELECT
                model_name,
                model_identifier,
                api_provider,
                COUNT(*) as total_requests,
                SUM(CASE WHEN success THEN 1 ELSE 0 END) as success_count,
                SUM(CASE WHEN success THEN 0 ELSE 1 END) as error_count,
                COALESCE(SUM(prompt_tokens), 0) as total_prompt_tokens,
                COALESCE(SUM(completion_tokens), 0) as total_completion_tokens,
                COALESCE(SUM(total_tokens), 0) as total_tokens,
                COALESCE(SUM(cache_hit_tokens), 0) as total_cache_hit_tokens,
                COALESCE(SUM(cost), 0.0) as total_cost,
                AVG(latency) as avg_latency
            FROM llm_requests
            WHERE timestamp >= ? AND timestamp <= ?
            GROUP BY model_name, model_identifier, api_provider
            ORDER BY total_requests DESC
            LIMIT ?
        """
        rows = await db.execute_read(sql, (float(start), float(end), MAX_MODEL_ROWS))
        if not rows:
            return []

        out: list[dict[str, Any]] = []
        for row in rows:
            total = int(row["total_requests"] or 0)
            success = int(row["success_count"] or 0)
            latency = row["avg_latency"]
            out.append(
                {
                    "model_name": row["model_name"],
                    "model_identifier": row["model_identifier"],
                    "api_provider": row["api_provider"],
                    "total_requests": total,
                    "success_count": success,
                    "error_count": int(row["error_count"] or 0),
                    "total_prompt_tokens": int(row["total_prompt_tokens"] or 0),
                    "total_completion_tokens": int(row["total_completion_tokens"] or 0),
                    "total_tokens": int(row["total_tokens"] or 0),
                    "total_cache_hit_tokens": int(row["total_cache_hit_tokens"] or 0),
                    "total_cost": round(float(row["total_cost"] or 0.0), 6),
                    "avg_latency": round(float(latency), 4) if latency is not None else 0.0,
                }
            )
        return out
