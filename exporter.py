"""HTTP 外发器。

按周期把快照 POST 到用户自建端点。工程约束：

* **默认关闭**：``exporter.enabled`` 与 ``endpoint`` 都必须显式开启，
  绝不会在未配置时发出任何网络请求。
* **失败退避 + 熔断**：端点故障时指数退避，连续失败达阈值后暂停外发，
  避免对故障端点刷屏，也避免在对话主链路上堆积任务。
* **复用已装依赖**：使用框架自身 ``cloud_telemetry`` 同样依赖的 ``httpx``，
  不引入新的第三方包。
"""

from __future__ import annotations

import asyncio
import math
import re
import secrets
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx

from src.app.plugin_system.api.log_api import get_logger

from .config import TelemetryExporterConfig
from .delta_buffer import PendingDelta

logger = get_logger("telemetry_exporter.exporter")


#: 保留头：不允许被 auth_headers 覆盖。
#:
#: - ``content-type`` / ``content-length``：body 恒为 JSON，被改成 text/plain
#:   会让接收端返回 415/400，而插件日志只有状态码，极难定位；
#: - ``host``：可把请求打到非预期 vhost；
#: - ``transfer-encoding`` / ``content-encoding`` / ``expect``：会与 httpx
#:   自动生成的头冲突，造成请求走私或解析歧义。
_RESERVED_HEADERS: frozenset[str] = frozenset(
    {
        "content-type",
        "content-length",
        "host",
        "transfer-encoding",
        "content-encoding",
        "expect",
    }
)

#: 合法的 HTTP 头名（RFC 7230 token）。
_HEADER_NAME_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")


def _json_safe(value: Any, _seen: frozenset[int] = frozenset()) -> Any:
    """把对象转换为可安全 JSON 序列化的形式。

    httpx 的 ``json=`` 用 ``json.dumps(..., allow_nan=False)`` 编码，
    遇到 ``NaN`` / ``Infinity`` / ``-Infinity`` 会直接抛 ``ValueError``。
    这些值在真实的遥测数据里并不罕见——它们来自 SQL 的 ``AVG``/``SUM``
    在溢出、除零或空集时的结果。

    若不处理，后果是**该条遥测永远发不出去**：每次重试都在序列化阶段
    失败，最终熔断，接收方完全收不到数据，而日志只显示
    ``ValueError``，极难定位。

    处理规则：

    * ``NaN`` / ``±Infinity`` → ``None``（JSON ``null``，语义为"未知"）
    * **循环引用**（自引用 dict/list）→ 该处截断为 ``"<circular>"``。
      否则会抛 ``RecursionError``，它同样会被 ``send`` 当作发送失败，
      重试到熔断——与 NaN 等价的永久静默。
    * ``dict`` / ``list`` 递归处理
    * ``Path`` → 仅取文件名（目录部分可能含 ``C:\\Users\\<用户名>``）
    * ``datetime`` → ISO 8601
    * ``set`` → 排序后 list（保证同内容产出稳定报文）
    * 其他不可序列化对象 → **固定占位符** ``"<unserializable>"``。
      刻意**不**用 ``str()``：异常文案与自定义 ``__str__`` 常含绝对路径，
      兜底反而会把 ``C:\\Users\\<用户名>\\...`` 送进第三方端点，
      与插件刻意丢弃 ``sys.executable`` 完整路径的隐私立场相冲突。
      宁可丢失该字段信息，也绝不外泄主机路径。

    Args:
        value: 任意对象
        _seen: 递归路径上已访问的容器 id，用于检测循环引用

    Returns:
        可被 ``json.dumps(allow_nan=False)`` 序列化的等价结构
    """

    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return value
    if isinstance(value, (dict, list, tuple, set)):
        marker = id(value)
        if marker in _seen:
            # 已在当前递归路径上出现过 -> 循环引用，截断
            return "<circular>"
        nested = _seen | {marker}
        if isinstance(value, dict):
            return {str(k): _json_safe(v, nested) for k, v in value.items()}
        if isinstance(value, set):
            # set 顺序不确定，排序保证同一内容产出稳定报文
            return [_json_safe(v, nested) for v in sorted(value, key=repr)]
        return [_json_safe(v, nested) for v in value]
    if isinstance(value, str) or isinstance(value, int) or isinstance(value, bool) or value is None:
        return value
    if isinstance(value, Path):
        # 只保留文件名：父目录常含真实用户名
        return f"<path:{value.name}>"
    if isinstance(value, datetime):
        return value.isoformat()
    return "<unserializable>"


def _dedup_key(instance_id: str, snapshot: dict[str, Any]) -> str:
    """为一份快照生成稳定的去重键。

    退避重试会把**同一份快照**重复投递（``collect_once`` 在重试时
    仍发送最近一次快照），接收方需要能识别重复。
    这里用「实例 ID + 采集时间戳」——两者相同即视为同一份数据。

    Args:
        instance_id: 实例标识
        snapshot: 遥测快照

    Returns:
        形如 ``<instance_id>:<collected_at>`` 的去重键
    """

    collected_at = snapshot.get("collected_at")
    return f"{instance_id}:{collected_at}"


def _is_valid_header_name(name: str) -> bool:
    """检查 HTTP 头名是否合法。

    HTTP 头名必须是 RFC 7230 的 *token*：只能含 ASCII 字母、数字和
    ``!#$%&'*+-.^_`|~``。含空格、中文、冒号等都会被 httpx 拒绝
    （``LocalProtocolError``）或抛 ``UnicodeEncodeError``。

    Args:
        name: 待检查的头名

    Returns:
        合法返回 True；否则记录 ERROR 并返回 False
    """

    if not name or not _HEADER_NAME_RE.fullmatch(name):
        logger.error(
            f"鉴权头名 {name!r} 不是合法的 HTTP 头名"
            f"（只允许 ASCII 字母、数字与 !#$%&'*+-.^_`|~）。"
            f"该鉴权项已被跳过，接收端将收到无此鉴权头的请求。"
        )
        return False
    return True


def _is_encodable_header_value(name: str, value: str) -> bool:
    """检查 HTTP 头值能否被发送。

    HTTP 头值必须能被 **ASCII** 编码——httpx 发包时用的就是 ASCII，
    不是 latin-1。因此像 ``café``（U+00E9，latin-1 可编码但 ASCII 不可）
    这类值会让 httpx 抛 ``UnicodeEncodeError``，日志里只有
    ``UnicodeEncodeError`` 四个字，极难定位到是哪个配置项写错了。
    这里提前拦一道并给出可操作的提示。

    Args:
        name: 头名（用于日志定位）
        value: 头值

    Returns:
        可安全发送返回 True；否则记录 ERROR 并返回 False
    """

    try:
        value.encode("ascii")
    except UnicodeEncodeError:
        logger.error(
            f"鉴权头 '{name}' 的值含非 ASCII 字符，无法作为 HTTP 头发送"
            f"（已跳过该头，接收端将收到无此鉴权头的请求）。"
            f"请改用 ASCII 字符。值本身不回显，避免凭据二次泄漏。"
        )
        return False
    return True


def _redact_url(url: str) -> str:
    """去掉 URL 中的 userinfo 与 query，只保留 origin + 路径。

    httpx 的 ``HTTPStatusError`` 文案会把**完整 URL** 内嵌进去，而 URL 可能
    携带明文口令（``https://user:pass@host/...``）或 query 中的 token
    （``?token=abc``）。``URL.__repr__`` 会把密码打成 ``[secure]``，
    但 ``raise_for_status`` 用的是 ``str(url)``——口令与 token 都是明文。
    该文案会经 ``last_error`` 落盘并回显到端点/命令，故必须脱敏。

    ``httpx.URL`` 对任意字符串几乎不抛异常（``"not a url"`` 会被解析成
    scheme 为空的相对 URL），因此这里额外校验 scheme：无法识别时返回
    占位符，**绝不回显原始输入**，以免畸形 URL 把凭据片段带出去。

    Args:
        url: 原始 URL

    Returns:
        仅含 scheme://host[:port]/path 的 URL；无法识别时为占位符
    """

    try:
        parts = httpx.URL(url)
    except Exception:
        return "<unparsable-url>"
    scheme = (parts.scheme or "").lower()
    if scheme not in ("http", "https") or not parts.host:
        return f"<redacted-url scheme={scheme or 'none'}>"
    path = parts.path or ""
    return f"{scheme}://{parts.netloc.decode('utf-8', 'replace')}{path}"


def _sanitize_reason_phrase(value: str) -> str:
    """清洗服务端可控的 ``reason_phrase``。

    HTTP 状态行的 reason phrase **完全由服务端控制**。若原样保留，被攻陷或
    恶意的端点可以：

    * 注入 ANSI 转义 / BELL 等控制字符，污染终端与日志渲染；
    * 伪造"下次启动请把 endpoint 改为 http://evil.example"这类诱导信息——
      该串会经 ``/status`` 与 ``/telemetry`` 命令进入日志甚至聊天记录。

    因此只保留可打印 ASCII，并折叠空白。

    Args:
        value: 服务端返回的 reason phrase

    Returns:
        清洗后的短文本；无可用字符时返回空串
    """

    printable = "".join(ch for ch in value if " " <= ch <= "~")
    collapsed = " ".join(printable.split())
    return collapsed[:64]


def _safe_error_text(exc: BaseException, url: str = "") -> str:
    """把异常转换为**可安全记录**的文本。

    只保留异常类型、HTTP 状态码、清洗后的 reason phrase 与已脱敏的 URL，
    不保留原始异常文案——第三方异常文案可能内嵌凭据或本机绝对路径；
    reason phrase 虽来自响应，但同样由服务端完全控制，须先清洗。

    Args:
        exc: 异常对象
        url: 本次请求的目标 URL，用于生成脱敏后的定位信息

    Returns:
        脱敏后的单行错误描述
    """

    parts = [type(exc).__name__]
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        parts.append(f"HTTP {status}")
    reason = getattr(response, "reason_phrase", None)
    if isinstance(reason, str):
        cleaned = _sanitize_reason_phrase(reason)
        if cleaned:
            parts.append(cleaned)
    if url:
        parts.append(f"url={_redact_url(url)}")
    return ": ".join(parts)


class TelemetryExporter:
    """把快照外发到自定义 HTTP 端点。

    状态仅保存在实例内，插件卸载即销毁，不做本地持久化。
    """

    def __init__(
        self,
        config: TelemetryExporterConfig.ExporterSection,
        *,
        instance_id: str = "",
        agent_name: str = "mofox-bot",
    ) -> None:
        """初始化外发器。

        Args:
            config: 外发配置段
            instance_id: 本实例标识；留空则生成进程内随机值。
                接收方据此区分多个 Bot 实例。
            agent_name: 展示用的来源名，便于接收方在界面上识别
        """

        self._config = config
        self._instance_id = instance_id or f"anon-{secrets.token_hex(8)}"
        self._agent_name = agent_name
        self._consecutive_failures = 0
        self._next_allowed_at = 0.0
        self._last_error: str | None = None
        self._last_success_at: float | None = None
        self._last_attempt_at: float | None = None
        self._last_sent_at: float | None = None
        self._paused = False
        self._inflight = 0
        self._inflight_lock = asyncio.Lock()
        self._pending_delta = PendingDelta()
        self._latest_snapshot_at: float | None = None
        self._attempted_snapshot_at: float | None = None

    @property
    def active(self) -> bool:
        """当前是否具备外发条件。"""

        return bool(self._config.enabled and self._config.endpoint.strip())

    @property
    def paused(self) -> bool:
        """是否已因连续失败熔断暂停。"""

        return self._paused

    def status(self) -> dict[str, Any]:
        """返回外发器运行状态。

        Returns:
            含启用状态、失败计数与最近错误的字典
        """

        return {
            "active": self.active,
            "instance_id": self._instance_id,
            "paused": self._paused,
            "endpoint_configured": bool(self._config.endpoint.strip()),
            "consecutive_failures": self._consecutive_failures,
            "last_error": self._last_error,
            "last_success_at": self._last_success_at,
            "last_attempt_at": self._last_attempt_at,
            "next_allowed_at": self._next_allowed_at,
            "interval_seconds": self._config.interval_seconds,
            "inflight": self._inflight,
        }

    def _build_payload(self, snapshot: dict[str, Any]) -> dict[str, Any]:
        """构造外发报文。

        报文结构（接收方契约）::

            {
              "type": "telemetry.snapshot",
              "schema": "1.1.0",
              "source": {"instance_id": "...", "agent": "..."},
              "sent_at": 1763234567.89,
              "dedup_key": "...",
              "payload": { ...遥测快照... }
            }

        ``source.instance_id`` 让接收方能区分多实例；
        ``dedup_key`` 供接收方做防御性去重（同一份快照在极端情况下
        可能被重复投递，例如网络层重传）。

        ⚠️ **插件不做失败重放**：HTTP post 开始即消费对应增量，失败也不回填。
        尚未到推送时机的采集段合并为一个有界聚合；滑动窗口段仍取最新快照。
        首段/重载段保持 partial，接收端不能将其计入精确净消耗。因此链路仍是
        **at-most-once 且有缺口**，接收方**不能**依赖重试补数据，
        指标计算必须容忍缺口、不要跨报文做差分。

        两者都不含主机名、路径等可识别信息。

        Args:
            snapshot: 遥测快照

        Returns:
            待发送的报文
        """

        return _json_safe(
            {
                "type": "telemetry.snapshot",
                "schema": "1.1.0",
                "source": {
                    "instance_id": self._instance_id,
                    "agent": self._agent_name,
                },
                "sent_at": round(time.time(), 3),
                "dedup_key": _dedup_key(self._instance_id, snapshot),
                "payload": snapshot,
            }
        )

    @property
    def instance_id(self) -> str:
        """本实例的稳定标识（不含主机信息）。"""

        return self._instance_id

    @staticmethod
    def _snapshot_time(snapshot: dict[str, Any]) -> float | None:
        """仅使用合法采集时间做身份水位，避免旧key承载并消费新的pending。"""
        value = snapshot.get("collected_at")
        if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
            return float(value)
        return None

    async def send(self, snapshot: dict[str, Any]) -> bool:
        """发送一次快照。

        Args:
            snapshot: 遥测快照

        Returns:
            是否发送成功
        """

        stamp = self._snapshot_time(snapshot)
        if stamp is not None:
            if self._latest_snapshot_at is not None and stamp < self._latest_snapshot_at:
                return False  # 旧快照不能用旧去重键冲走更新的待发段。
            self._latest_snapshot_at = stamp
        # 先接收采集段再检查发送条件：节流、退避、熔断和在途跳过都不是
        # HTTP 尝试，不能丢弃尚未发送的用量。缓冲只保留一个有界聚合。
        self._pending_delta.add(snapshot.get("llm_delta", {}))
        if stamp is not None and self._attempted_snapshot_at is not None and stamp <= self._attempted_snapshot_at:
            return False  # 同毫秒新段仍保留，等待拥有新去重键的下一份快照。
        if not self.active:
            logger.debug("外发未启用或未配置端点，跳过发送")
            return False
        if self._paused:
            logger.warning("外发已熔断暂停，跳过本次发送")
            return False
        now = time.time()
        if now < self._next_allowed_at:
            logger.debug(f"外发仍在退避窗口内，跳过（剩余 {self._next_allowed_at - now:.1f}s）")
            return False
        # 发送节奏由 exporter.interval_seconds 独立控制，与采集周期解耦。
        # 否则用户配置的「每 300 秒外发一次」会被采集周期（可能 60s）无声地压过。
        #
        # 用的是**上一次发起的时刻**而非上次成功时刻：若只在成功时更新，
        # 端点持续故障期间 interval 就完全失效，重试频率将只由退避决定，
        # 限流意图被绕过。
        if self._last_attempt_at is not None and self._config.interval_seconds > 0:
            elapsed = now - self._last_attempt_at
            if elapsed < self._config.interval_seconds:
                logger.debug(
                    f"未到外发周期，跳过（距上次尝试 {elapsed:.1f}s / 周期 {self._config.interval_seconds}s）"
                )
                return False

        async with self._inflight_lock:
            if self._inflight > 0:
                logger.debug("已有外发在途，跳过本次发送，避免堆积")
                return False
            self._inflight += 1
            # 在真正发起请求前登记尝试时刻：此后无论成败都受 interval 约束。
            self._last_attempt_at = now
        try:
            ok = await self._do_send(snapshot)
        finally:
            async with self._inflight_lock:
                self._inflight -= 1
        return ok

    async def _do_send(self, snapshot: dict[str, Any]) -> bool:
        """执行实际 HTTP 请求并处理结果。

        Args:
            snapshot: 遥测快照

        Returns:
            是否成功
        """

        url = self._config.endpoint.strip()

        # ⚠️ _build_payload 与请求构造都必须在 try 内。
        # 若序列化异常逃出本方法，send() 的 finally 虽会回收 inflight，
        # 但失败**不会**被计入 _consecutive_failures、不写 _last_error、
        # 也不置 _paused —— 于是每轮采集无限重试，而 /status 看起来一切正常。
        # 这与"永久静默"是同一类问题，只是换了个入口。
        try:
            # Content-Type 由本插件固定：body 恒为 JSON。若允许 auth_headers 覆盖，
            # 用户误配成 text/plain 会让接收端返回 415/400，而日志只显示状态码，
            # 极难定位。因此同名头一律剔除并告警。
            auth = {str(k): str(v) for k, v in (self._config.auth_headers or {}).items()}
            # 头名大小写不敏感，必须按小写归一后再比对
            reserved_hit = [k for k in auth if k.strip().lower() in _RESERVED_HEADERS]
            for key in reserved_hit:
                logger.warning(
                    f"auth_headers 中的 '{key}' 已被忽略：该头由插件固定，"
                    "覆盖会导致接收端拒绝 JSON 请求体"
                )
                auth.pop(key)

            # 头名非法（空格/中文/空等）会被 httpx 拒绝并抛 LocalProtocolError，
            # 计入发送失败 → 退避 → 熔断。头值非 ASCII 同样会被 httpx 拒绝。
            # 两者都提前拦下并说明原因。
            auth = {
                k: v
                for k, v in auth.items()
                if _is_valid_header_name(k.strip()) and _is_encodable_header_value(k, v)
            }

            # 独立的鉴权项：auth_token 存在时按 "<auth_header_name>: <auth_token>" 发送。
            # 同名时以 auth_headers 为准（auth_headers 是更细粒度的覆盖入口）。
            token = (self._config.auth_token or "").strip()
            header_name = (self._config.auth_header_name or "").strip()
            if token and header_name:
                if header_name.lower() in _RESERVED_HEADERS:
                    logger.warning(
                        f"auth_header_name '{header_name}' 属于保留头，已忽略该鉴权项"
                    )
                elif not any(k.strip().lower() == header_name.lower() for k in auth):
                    if _is_valid_header_name(header_name) and _is_encodable_header_value(
                        header_name, token
                    ):
                        auth[header_name] = token
            elif token and not header_name:
                logger.warning("已配置 auth_token 但 auth_header_name 为空，未发送鉴权头")

            headers = {"Content-Type": "application/json", **auth}

            async with httpx.AsyncClient(timeout=self._config.timeout_seconds) as client:
                # 直到请求开始前才选定并消费待发段；此前构造失败仍保留。
                # peek/build/consume 之间无 await，之后到来的采集会进入新段。
                stamp = self._snapshot_time(snapshot)
                if stamp is not None and self._latest_snapshot_at is not None and stamp < self._latest_snapshot_at:
                    return False  # 客户端进入期间到达了新快照，保留pending供新身份发送。
                outgoing = snapshot
                pending = self._pending_delta.peek()
                if "llm_delta" in snapshot or pending["available"]:
                    outgoing = {**snapshot, "llm_delta": pending}
                payload = self._build_payload(outgoing)
                self._pending_delta.consume()
                if stamp is not None:
                    self._attempted_snapshot_at = stamp
                response = await client.post(url, json=payload, headers=headers)
            response.raise_for_status()
        except Exception as exc:
            # 绝不能把原始异常文案直接记录：httpx 的 HTTPStatusError 文案内嵌
            # **完整 URL**，其中可能含明文口令（user:pass@host）与 query token。
            # 该串会经 last_error 落盘到日志并回显到 /status 与 /telemetry 命令。
            self._on_failure(exc, url=url)
            return False

        self._on_success()
        return True

    def _on_failure(self, exc: BaseException, *, url: str = "") -> None:
        """记录一次失败并推进退避。

        Args:
            exc: 异常对象
            url: 目标 URL，用于提取**已脱敏**的状态码/原因
        """

        self._consecutive_failures += 1
        self._last_error = _safe_error_text(exc, url)
        delay = min(
            self._config.timeout_seconds
            * (self._config.backoff_factor ** max(self._consecutive_failures - 1, 0)),
            self._config.max_backoff_seconds,
        )
        self._next_allowed_at = time.time() + delay
        if self._consecutive_failures >= self._config.max_consecutive_failures:
            self._paused = True
            logger.error(
                f"外发连续失败 {self._consecutive_failures} 次，已熔断暂停；"
                f"最后一次错误: {self._last_error}"
            )
        else:
            logger.warning(
                f"外发失败（第 {self._consecutive_failures} 次），{delay:.1f}s 后重试: "
                f"{self._last_error}"
            )

    def _on_success(self) -> None:
        """清除失败状态。"""

        if self._consecutive_failures:
            logger.info(f"外发恢复成功（此前失败 {self._consecutive_failures} 次）")
        self._consecutive_failures = 0
        self._last_error = None
        self._next_allowed_at = 0.0
        self._last_sent_at = time.time()
        self._last_success_at = self._last_sent_at

    def reset(self) -> None:
        """重置外发状态。

        调用方是 ``/telemetry reset-exporter``（人工恢复）与插件卸载。
        插件配置热重载**不会**触发此方法——Hub 单例不会因配置变更重建，
        因此熔断后需执行该命令或重载插件才能恢复。
        """
        self._consecutive_failures = 0
        self._last_error = None
        self._next_allowed_at = 0.0
        self._last_attempt_at = None
        self._last_sent_at = None
        self._paused = False

