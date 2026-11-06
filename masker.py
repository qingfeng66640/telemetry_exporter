"""标识符脱敏。

默认把 ``stream_id``、模型标识、供应商名等可反推身份的字段转为稳定哈希，
保留「同一条流跨快照可比对」的诊断价值，同时阻断直接反推。

明文输出必须由配置显式开启，不存在「默认明文 + 关闭开关」的路径。

``request_name`` 走单独的折中策略：保留 ``功能:`` 前缀（代码常量），
只哈希可能含外部文本的后缀，详见 :meth:`IdentifierMasker.mask_request_name`。
"""

from __future__ import annotations

import hashlib
import re
import secrets
from typing import Any

#: 无冒号时判定为「开发者声明的常量功能名」的形态（只含小写字母、数字与下划线）。
#: 命中即原样保留，以维持 ``by_request_name`` 的功能归因价值。
_SAFE_REQUEST_NAME = re.compile(r"^[a-z][a-z0-9_]*$")

#: 框架会追加到 ``request_name`` 末尾的**已知常量后缀**白名单。
#:
#: 唯一已确认项来自 ``src/core/utils/context_compression.py:194``：
#: ``request_name=f"{request.request_name}:context_compression"``，且
#: ``src/core/components/base/chatter.py:397-398`` 无条件挂载该 handler。
#: 因此任意外部名（如 ``sub_agent:{name}``）都可能变成
#: ``sub_agent:<外部名>:context_compression``。
#:
#: 只信任显式列出的常量；新增框架后缀必须同步在此登记，
#: 否则会被当作普通文本哈希（安全但丢失归因），不会泄漏。
_KNOWN_CONSTANT_SUFFIXES: tuple[str, ...] = ("context_compression",)

#: 已知「前缀:外部变体」形态：冒号之后是外部输入，需哈希，但前缀本身保留。
#: 已确认项：``plugins/default_chatter/sub_agent_collaboration.py:540``
#: 使用 ``request_name=f"sub_agent:{normalized_name}"``（name 来自外部）。
#:
#: 这些前缀是代码常量，可安全保留明文；只有其后的变体部分被哈希。
_KNOWN_VARIABLE_PREFIXES: tuple[str, ...] = ("sub_agent",)

#: 哈希输出前缀，便于识别字段类型并避免与真实 ID 混淆。
_HASH_PREFIX = "h_"

#: 哈希截断长度。足够区分实例内不同流，又不会因过长的摘要而泄露信息。
_HASH_LEN = 16


def _short_hash(value: str, salt: str) -> str:
    """计算截断的稳定哈希。

    Args:
        value: 原始标识符
        salt: 盐值

    Returns:
        带前缀的十六进制摘要
    """

    digest = hashlib.sha256(f"{salt}:{value}".encode()).hexdigest()
    return f"{_HASH_PREFIX}{digest[:_HASH_LEN]}"


class IdentifierMasker:
    """按配置脱敏快照中的标识符。

    盐值优先级：配置显式值 > 进程内随机值。使用进程内随机值时，
    哈希只在单次运行内稳定，跨重启不可比对——这是隐私与可观测性的自觉取舍。
    """

    def __init__(self, *, hash_enabled: bool = True, salt: str = "", expose_model: bool = False) -> None:
        """初始化脱敏器。

        Args:
            hash_enabled: 是否哈希化标识符
            salt: 配置盐值，留空则生成进程内随机盐
            expose_model: 是否输出模型标识与供应商名
        """

        self.hash_enabled = hash_enabled
        self.expose_model = expose_model
        self._salt = salt or secrets.token_hex(16)

    def mask_id(self, value: Any) -> Any:
        """脱敏单个标识符。

        Args:
            value: 原始值；非字符串按原样返回

        Returns:
            哈希串、原文或原值
        """

        if not isinstance(value, str) or not value:
            return value
        if not self.hash_enabled:
            return value
        return _short_hash(value, self._salt)

    def mask_stream_id(self, value: Any) -> Any:
        """脱敏聊天流标识符。

        Args:
            value: 原始 stream_id

        Returns:
            脱敏后的值
        """

        return self.mask_id(value)

    def mask_model_identity(self, row: dict[str, Any]) -> dict[str, Any]:
        """处理一行按模型聚合的统计。

        ``expose_model`` 为假时，丢弃 ``model_identifier``，并把 ``model_name`` 与
        ``api_provider`` 一并哈希——供应商名本身也是选型信息。

        Args:
            row: 原始统计行

        Returns:
            脱敏后的新字典（不修改入参）
        """

        out = dict(row)
        if self.expose_model:
            return out
        for field_name in ("model_identifier", "api_provider", "model_name"):
            value = out.pop(field_name, None)
            if value is not None:
                out[f"{field_name}_hash"] = self.mask_id(value)
        return out

    def mask_recent_request(self, row: dict[str, Any]) -> dict[str, Any]:
        """脱敏一条近期 LLM 请求明细。

        明细来自 ``SELECT *``，字段随 schema 演进漂移。此处采用
        **显式白名单 + 保守脱敏**：只保留已知的安全数值字段，其余一律丢弃。

        Args:
            row: 原始明细行

        Returns:
            仅含白名单字段的字典
        """

        safe_numeric = (
            "timestamp",
            "prompt_tokens",
            "completion_tokens",
            "total_tokens",
            "cache_hit_tokens",
            "cache_miss_tokens",
            "cost",
            "latency",
            "success",
        )
        out: dict[str, Any] = {key: row[key] for key in safe_numeric if key in row}
        if self.expose_model:
            for field_name in ("model_name", "model_identifier", "api_provider"):
                if field_name in row:
                    out[field_name] = row[field_name]
        else:
            for field_name in ("model_name", "model_identifier", "api_provider"):
                if row.get(field_name):
                    out[f"{field_name}_hash"] = self.mask_id(row[field_name])
        out["stream_id"] = self.mask_stream_id(row.get("stream_id"))
        if "request_name" in row:
            out["request_name"] = self.mask_request_name(row["request_name"])
        return out

    def mask_request_name(self, value: Any) -> Any:
        """脱敏 ``request_name``，只保留**可证明为常量**的片段。

        历史教训（勿再退回「按冒号分段」的启发式）：框架会把常量后缀
        **追加在外部文本之后**——``src/core/utils/context_compression.py:194``
        使用 ``request_name=f"{request.request_name}:context_compression"``，
        而 ``chatter.py:397-398`` 无条件挂载该 handler。于是
        ``sub_agent:alice`` 会变成 ``sub_agent:alice:context_compression``，
        按「只哈希最后一段」会把 ``alice`` 原样泄漏。

        因此本实现只信任一份**显式常量后缀白名单**：

        * 整串匹配常量功能名形态 → 原样保留（归因需要）；
        * 以 ``:context_compression`` 结尾 → 先剥掉该已知后缀，
          对剩余部分递归脱敏，再拼回后缀；
        * 其余情况（含冒号位置任意）→ **整串哈希**，不做任何分段推断。

        未能安全识别的形态一律选择"哈希"而非"明文"——宁可丢失归因，
        不可泄漏外部文本。

        Args:
            value: 原始 request_name

        Returns:
            脱敏后的值
        """

        if not isinstance(value, str) or not value:
            return value
        if not self.hash_enabled:
            return value

        # 第 1 步：剥离已知的常量**尾部**后缀（框架追加的、不含用户文本）。
        for suffix in _KNOWN_CONSTANT_SUFFIXES:
            if value.endswith(f":{suffix}"):
                stem = value[: -(len(suffix) + 1)]
                if not stem:
                    return value
                return f"{self._mask_name_stem(stem)}:{suffix}"

        # 第 2 步：已知「常量前缀 + 外部变体」形态。保留前缀、哈希变体。
        # 注意只在剥离尾部常量后缀后执行，避免 context_compression 的
        # 出现让前缀匹配失效（如 "sub_agent:x:context_compression"）。
        for prefix in _KNOWN_VARIABLE_PREFIXES:
            head = f"{prefix}:"
            if value.startswith(head) and len(value) > len(head):
                return f"{prefix}:{self.mask_id(value[len(head):])}"

        # 第 3 步：整串匹配常量功能名形态时原样保留。
        if _SAFE_REQUEST_NAME.fullmatch(value):
            return value

        # 其余一律整体哈希，不做任何分段推断。
        return self.mask_id(value)

    def _mask_name_stem(self, value: str) -> str:
        """脱敏去掉已知后缀后的主体部分。

        Args:
            value: 主体部分（不含已知常量后缀）

        Returns:
            脱敏后的主体
        """

        if _SAFE_REQUEST_NAME.fullmatch(value):
            return value
        # 主体自身也可能是「常量前缀:外部变体」形态
        for prefix in _KNOWN_VARIABLE_PREFIXES:
            head = f"{prefix}:"
            if value.startswith(head) and len(value) > len(head):
                return f"{prefix}:{self.mask_id(value[len(head):])}"
        return self.mask_id(value)

    def mask_by_request_name_row(self, row: dict[str, Any]) -> dict[str, Any]:
        """脱敏一行按 request_name 聚合的统计。

        ``request_name`` 与明细段走同一个 :meth:`mask_request_name`，
        避免聚合段成为绕过脱敏的旁路（明细已哈希、聚合却是明文）。

        Args:
            row: 原始统计行

        Returns:
            脱敏后的新字典（不修改入参）
        """

        out = self.mask_model_identity(row)
        if "request_name" in out:
            out["request_name"] = self.mask_request_name(out["request_name"])
        if not self.expose_model:
            for field_name in ("model_identifiers", "model_names", "base_urls"):
                if field_name not in out:
                    continue
                values = out.pop(field_name)
                if not isinstance(values, (list, tuple, set)) or not all(isinstance(v, str) for v in values):
                    raise TypeError("model identity collection must contain strings")
                out[f"{field_name}_hash"] = sorted(self.mask_id(value) for value in values)
        return out

    def mask_by_stream_row(self, row: dict[str, Any]) -> dict[str, Any]:
        """脱敏一行按流聚合的统计。

        Args:
            row: 原始统计行

        Returns:
            脱敏后的新字典（不修改入参）
        """

        out = dict(row)
        if "stream_id" in out:
            out["stream_id"] = self.mask_stream_id(out["stream_id"])
        return out

    def mask_chatter_entry(self, stream_id: Any, chatter: Any) -> dict[str, Any]:
        """脱敏一个活跃 chatter 条目。

        Args:
            stream_id: 原始 stream_id
            chatter: chatter 实例；仅提取类型名，不触碰其内部状态

        Returns:
            含脱敏 ``stream_id`` 与 ``chatter_class`` 的字典
        """

        return {
            "stream_id": self.mask_stream_id(stream_id),
            "chatter_class": type(chatter).__name__ if chatter is not None else None,
        }
