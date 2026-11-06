"""有界的待发增量聚合；不是失败重放队列，也不保存历史快照。"""

from __future__ import annotations

from copy import deepcopy
from typing import Any

from .delta_collector import MAX_MODEL_ROWS, MAX_REQUEST_NAME_ROWS

_SUM_FIELDS = (
    "total_requests", "request_count", "success_count", "error_count",
    "total_prompt_tokens", "total_completion_tokens", "total_tokens",
    "total_cache_hit_tokens", "total_cache_miss_tokens", "total_cost",
)
_MODEL_KEYS = (
    "model_name", "model_identifier", "api_provider",
    "model_name_hash", "model_identifier_hash", "api_provider_hash",
)
# request_name 的附属身份集合也必须有界，否则仅限制行数仍会持续增长。
MAX_IDENTITY_VALUES = 20


def _merge_metrics(target: dict[str, Any], incoming: dict[str, Any]) -> None:
    """合并可加指标，用请求数加权延迟，并从合并后的分子分母重算比率。"""
    count_key = "request_count" if "request_count" in incoming else "total_requests"
    old_count = target.get(count_key, 0)
    new_count = incoming.get(count_key, 0)
    count = old_count + new_count
    for key in ("avg_latency", "average_latency"):
        if key in target or key in incoming:
            target[key] = (
                (target.get(key, 0.0) * old_count + incoming.get(key, 0.0) * new_count)
                / count if count else 0.0
            )
    for key in _SUM_FIELDS:
        if key in incoming:
            target[key] = target.get(key, 0) + incoming[key]
    target["success_rate"] = target.get("success_count", 0) / count if count else 0.0
    hit = target.get("total_cache_hit_tokens", 0)
    cache_total = hit + target.get("total_cache_miss_tokens", 0)
    target["cache_hit_rate"] = hit / cache_total if cache_total else 0.0
    for key, total_key in (
        ("average_prompt_tokens_per_request", "total_prompt_tokens"),
        ("average_completion_tokens_per_request", "total_completion_tokens"),
        ("average_tokens_per_request", "total_tokens"),
    ):
        if key in target or key in incoming:
            target[key] = target.get(total_key, 0) / count if count else 0.0
    for key, combine in (("first_request_at", min), ("last_request_at", max)):
        values = [row[key] for row in (target, incoming) if row.get(key) is not None]
        if values:
            target[key] = combine(values)
    if "average_request_interval_seconds" in incoming:
        target["average_request_interval_seconds"] = (
            (target["last_request_at"] - target["first_request_at"]) / (count - 1)
            if count > 1 else 0.0
        )


def _merge_identities(target: dict[str, Any], incoming: dict[str, Any]) -> bool:
    """合并身份集合；超过容量返回 False，不输出看似完整的归因结果。"""
    for key, value in incoming.items():
        if isinstance(value, (list, set)):
            merged = sorted(set(target.get(key, ())) | set(value))
            if len(merged) > MAX_IDENTITY_VALUES:
                return False
            target[key] = merged
        elif key not in target and key not in _SUM_FIELDS:
            target[key] = value
    # 单一 model_identifier 在合并为多模型后必须清空，不能继续指向首段模型。
    for singular, plural in (
        ("model_identifier", "model_identifiers"),
        ("model_identifier_hash", "model_identifiers_hash"),
    ):
        if plural in target:
            values = target[plural]
            target[singular] = values[0] if len(values) == 1 else ""
    return True


def _merge_groups(
    target: dict[str, Any], incoming: dict[str, Any], key: str, limit: int
) -> None:
    """按身份合并分组；源端或待发端截断时省略该维度，保留精确 summary。"""
    truncated_key = f"{key}_truncated"
    if target.get(truncated_key) or incoming.get(truncated_key):
        target[key] = []
        target[truncated_key] = True
        return
    groups = target.setdefault(key, [])
    identity_keys = _MODEL_KEYS if key == "by_model" else ("request_name",)
    indexed = {tuple(row.get(k) for k in identity_keys): row for row in groups}
    for row in incoming.get(key, []):
        identity = tuple(row.get(k) for k in identity_keys)
        merged = indexed.get(identity)
        if merged is None:
            if len(groups) >= limit:
                target[key] = []
                target[truncated_key] = True
                return
            merged = {k: row[k] for k in identity_keys if k in row}
            indexed[identity] = merged
            groups.append(merged)
        _merge_metrics(merged, row)
        if not _merge_identities(merged, row):
            target[key] = []
            target[truncated_key] = True
            return
    count_key = "total_requests" if key == "by_model" else "total_tokens"
    groups.sort(key=lambda row: -row.get(count_key, 0))


class PendingDelta:
    """仅保存一个合并区间；HTTP 尝试开始后消费，绝不按发送结果回填。"""

    def __init__(self) -> None:
        """初始化有界聚合及防止同一采集段重复入账的水位。"""
        self._data: dict[str, Any] | None = None
        self._last_window_end: float | None = None

    def add(self, envelope: dict[str, Any]) -> None:
        """登记一段已完成的采集；重复调用 send 不会把相同区间再次累计。"""
        if not envelope.get("available"):
            return
        incoming = envelope["data"]
        end = incoming["window_end"]
        if self._last_window_end is not None and end <= self._last_window_end:
            return
        start = incoming["window_start"]
        partial = bool(incoming["partial"])
        if self._last_window_end is not None and start != self._last_window_end:
            partial = True  # 非连续区间不能被接收端当作精确净消耗。
        if self._data is None:
            self._data = {
                "window_start": start, "window_end": end, "partial": partial,
                "summary": {}, "by_model": [], "by_request_name": [],
                "semantic": incoming.get("semantic", "unspecified"),
            }
        data = self._data
        if data["semantic"] != incoming.get("semantic", "unspecified"):
            data["semantic"] = "mixed"
            partial = True
        data["window_end"] = end
        data["partial"] = data["partial"] or partial
        _merge_metrics(data["summary"], incoming["summary"])
        _merge_groups(data, incoming, "by_model", MAX_MODEL_ROWS)
        _merge_groups(data, incoming, "by_request_name", MAX_REQUEST_NAME_ROWS)
        self._last_window_end = end

    def peek(self) -> dict[str, Any]:
        """返回独立的待发信封，不修改注册表保存的原始采集快照。"""
        if self._data is None:
            return {"available": False, "reason": "no pending delta"}
        return {"available": True, "data": deepcopy(self._data)}

    def consume(self) -> None:
        """仅在实际 HTTP post 开始前调用；以后到来的采集进入新聚合。"""
        self._data = None
