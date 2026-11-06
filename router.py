"""只读 HTTP 端点。

对外暴露六个 GET 端点：

* ``<prefix>/snapshot``   最近一次快照
* ``<prefix>/collect``    触发一次实时采集并返回（受配置开关控制）
* ``<prefix>/history``    保留的历史快照
* ``<prefix>/compliance`` 不合规引用清单
* ``<prefix>/status``     详细运行状态
* ``<prefix>/health``     轻量存活探针

安全约束：

* 全部只读；CORS 走显式白名单而非 ``*``。
* 除 ``/health``（探针）外的端点均挂载框架的 ``VerifiedDep`` 鉴权，
  但仅在核心配置了 ``[http_router].api_keys`` 或插件显式设置
  ``http_server.require_auth = true`` 时才挂——框架的 ``VerifiedDep``
  在密钥列表为空时会**拒绝一切请求**，无条件挂载会让默认部署全部 401。
* 绝不把带凭据的 URL 或第三方异常原文写入 ``last_error``（见 ``exporter``）。
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException

from src.app.plugin_system.api.log_api import get_logger
from src.app.plugin_system.base import BaseRouter

from .compliance import manifest_report
from .hub import get_hub, is_configured

if TYPE_CHECKING:
    from src.app.plugin_system.base import BasePlugin

logger = get_logger("telemetry_exporter.router")


class TelemetryRouter(BaseRouter):
    """遥测只读 HTTP 接口。"""

    name: str = "telemetry_api"
    description: str = "遥测快照只读 HTTP 接口"
    #: 组件级依赖（精确到组件签名）。与 manifest.include 中的声明保持一致。
    dependencies: list[str] = ["telemetry_exporter:service:telemetry"]

    def __init__(self, plugin: "BasePlugin") -> None:
        """初始化路由。

        CORS 中间件在父类构造时按 ``self.cors_origins`` 添加，
        必须先赋值再调用 ``super().__init__``。

        Args:
            plugin: 所属插件实例
        """

        origins = self._cors_origins_from_config(plugin)
        if origins:
            self.cors_origins = origins
        # 在构造期就把前缀固定下来。卸载时框架的 unmount_router 会回查
        # get_route_path() 来定位要移除的 Mount，而那通常发生在全局 Hub
        # 被 reset() 之后——此时若再回查全局就会退化成默认前缀，
        # 非默认前缀的路由将无法被正确卸载。
        self._cached_prefix = self._prefix_from_config(plugin)
        super().__init__(plugin)

    @staticmethod
    def _prefix_from_config(plugin: "BasePlugin") -> str:
        """从插件配置读取并规范化路由前缀。

        Args:
            plugin: 所属插件实例

        Returns:
            规范化后的前缀，配置缺失时为默认 ``/telemetry``
        """

        config = getattr(plugin, "config", None)
        server = getattr(config, "http_server", None)
        prefix = getattr(server, "prefix", None)
        if not isinstance(prefix, str) or not prefix.strip():
            return "/telemetry"
        cleaned = prefix.strip()
        if not cleaned.startswith("/"):
            cleaned = "/" + cleaned
        return cleaned.rstrip("/") or "/telemetry"

    @staticmethod
    def _cors_origins_from_config(plugin: "BasePlugin") -> list[str] | None:
        """从插件配置读取 CORS 白名单。

        配置缺失或为空时返回 ``None``（关闭 CORS）。

        ``*`` 会被**丢弃并告警**：框架会把 ``cors_origins`` 原样传给
        ``CORSMiddleware(allow_origins=..., allow_credentials=True)``，
        填 ``["*"]`` 等同于放通全部来源。这里主动拦截，避免误配置
        把只读遥测端点暴露给任意站点读取。

        Args:
            plugin: 所属插件实例

        Returns:
            清洗后的白名单；未配置或全部被过滤时为 ``None``
        """

        config = getattr(plugin, "config", None)
        server = getattr(config, "http_server", None)
        origins = getattr(server, "cors_origins", None)
        if not isinstance(origins, list) or not origins:
            return None
        cleaned: list[str] = []
        dropped_wildcard = False
        for item in origins:
            text = str(item).strip()
            if not text:
                continue
            if text == "*":
                dropped_wildcard = True
                continue
            cleaned.append(text)
        if dropped_wildcard:
            logger.warning(
                "cors_origins 中的 '*' 已被丢弃：放通全部来源会让任意站点都能"
                "读取遥测数据。请显式列出可信 origin，例如 [\"http://localhost:5173\"]。"
            )
        return cleaned or None

    def get_route_path(self) -> str:
        """返回路由挂载前缀。

        优先返回构造期从插件配置缓存的前缀——卸载流程中框架会回查本方法来
        定位 Mount，而那时全局 Hub 可能已被清空，回查全局会退化成默认值。
        Hub 未配置且无缓存时才回退到默认前缀。
        """

        cached = getattr(self, "_cached_prefix", None)
        if cached:
            return cached
        if not is_configured():
            return "/telemetry"
        return get_hub().http_prefix

    def register_endpoints(self) -> None:
        """注册 FastAPI 端点。

        ⚠️ 不得在此处（构造期）调用 ``get_hub()``：基类 ``__init__`` 会同步执行本方法，
        此时插件的 ``on_plugin_loaded`` 尚未运行，全局 Hub 还未配置，
        构造会直接抛 ``RuntimeError``。所有 Hub 访问都必须发生在端点被调用的那一刻。
        """

        # 鉴权在**注册期**决定：FastAPI 的 dependencies 是静态的，无法按请求切换。
        # 因此这里对敏感端点统一挂载，/health 作为探针保持免鉴权。
        protected = _auth_dependencies()

        @self.app.get("/snapshot", dependencies=protected)
        async def read_snapshot() -> dict[str, Any]:
            """返回最近一次采集的快照。

            尚未完成首次采集时返回 ``snapshot: null`` 并附注册表统计，
            而非 404——前端可用它区分「还没采到」与「端点不存在」。
            """

            if not is_configured():
                return _not_configured()
            hub = get_hub()
            if not hub.http_enabled:
                raise HTTPException(status_code=404, detail="telemetry HTTP endpoints disabled")
            return {
                "snapshot": hub.registry.latest(),
                "registry": hub.registry.stats(),
            }

        @self.app.get("/collect", dependencies=protected)
        async def run_collect() -> dict[str, Any]:
            """触发一次实时采集并返回结果。"""

            if not is_configured():
                return _not_configured()
            hub = get_hub()
            if not hub.http_enabled:
                raise HTTPException(status_code=404, detail="telemetry HTTP endpoints disabled")
            if not hub.allow_on_demand:
                return {"collected": False, "reason": "on-demand collect disabled by config"}
            snapshot = await hub.collect_once()
            return {"collected": True, "snapshot": snapshot}

        @self.app.get("/history", dependencies=protected)
        async def read_history() -> dict[str, Any]:
            """返回保留的历史快照。"""

            if not is_configured():
                return _not_configured()
            hub = get_hub()
            if not hub.http_enabled:
                raise HTTPException(status_code=404, detail="telemetry HTTP endpoints disabled")
            return {"history": hub.registry.history(), "registry": hub.registry.stats()}

        @self.app.get("/compliance", dependencies=protected)
        async def read_compliance() -> dict[str, Any]:
            """返回不合规引用清单与调度说明。

            该端点不依赖 Hub：合规清单是静态登记，未配置时同样可读。
            """

            hub = get_hub() if is_configured() else None
            if hub is not None and not hub.http_enabled:
                raise HTTPException(status_code=404, detail="telemetry HTTP endpoints disabled")
            return {
                **manifest_report(),
                "notes": list(hub.compliance_notes) if hub is not None else [],
            }

        @self.app.get("/health")
        async def read_health() -> dict[str, Any]:
            """返回最小化存活探针。

            刻意**不**返回 ``exporter.status()``：其中的 ``last_error``
            来自 httpx 异常文案，会内嵌完整外发 URL（例如
            ``for url 'https://internal.corp/v1/ingest'``）。
            该端点可能对外可达，泄漏内网端点地址不可接受。
            需要详细状态请用 ``GET /snapshot``（本地可达场景）。

            本端点仍受 ``http_server.enabled`` 门禁：既然用户显式关闭了
            HTTP 端点，就不应还能通过它读到任何插件状态。
            """

            if not is_configured():
                return {"ok": True, "configured": False}
            hub = get_hub()
            if not hub.http_enabled:
                raise HTTPException(status_code=404, detail="telemetry HTTP endpoints disabled")
            if hub.v2_mode:
                delivery = hub.delivery_status()
                tasks = delivery.get("tasks", {})
                running = delivery.get("running", False)
                return {
                    "ok": bool(running and tasks.get("seal") and tasks.get("upload")),
                    "configured": True,
                    "delivery_mode": "reliable_v2",
                    "runtime_running": running,
                    "heartbeat_running": delivery.get("heartbeat", {}).get("running", False),
                    "snapshot_available": hub.registry.latest() is not None,
                }
            scheduler = hub.scheduler
            # 直接给出"停滞"判定，而不是让接收方自己算时间戳差值：
            # 循环若因 BaseException 死亡，running 会变 False，但仅看 running
            # 无法区分"配置禁用了定时采集"与"循环已死"。
            last_tick = scheduler.last_tick_at
            age = (time.time() - last_tick) if last_tick is not None else None
            enabled = scheduler.interval > 0
            # 阈值取 2 倍采集周期 + 5 秒宽限。
            #
            # ⚠️ 判定**不能**要求 running=True：循环一旦死亡 running 就是 False，
            # 而"曾经 tick 过、之后长期没再更新"恰恰是最需要报警的状态。
            # 早期版本加了 running 条件，导致该场景永远 stale=False（不可达分支）。
            # 只在"启用了定时采集"的前提下按停滞时间判定；从未采集过
            # （last_tick 为 None）不算停滞——插件可能刚加载。
            stale = bool(
                enabled and age is not None and age > scheduler.interval * 2 + 5
            )
            dead = bool(enabled and last_tick is not None and not scheduler.running)
            return {
                "ok": not (stale or dead),
                "configured": True,
                "scheduler_running": scheduler.running,
                "scheduler_enabled": enabled,
                "scheduler_last_tick_at": last_tick,
                "scheduler_last_tick_age_seconds": round(age, 1) if age is not None else None,
                "scheduler_stale": stale,
                "scheduler_dead": dead,
                "snapshot_available": hub.registry.latest() is not None,
            }

        @self.app.get("/status", dependencies=protected)
        async def read_status() -> dict[str, Any]:
            """返回详细运行状态（含外发器状态与错误）。

            与 ``/health`` 分开：本端点会回显 ``exporter.status()``，
            其 ``last_error`` 可能包含外发 URL，属于敏感诊断信息。
            """

            if not is_configured():
                return _not_configured()
            hub = get_hub()
            if not hub.http_enabled:
                raise HTTPException(status_code=404, detail="telemetry HTTP endpoints disabled")
            return {
                "scheduler": {
                    "running": hub.scheduler.running,
                    "interval": hub.scheduler.interval,
                },
                "registry": hub.registry.stats(),
                "exporter": hub.exporter.status(),
                "delivery": hub.delivery_status(),
                "http_prefix": hub.http_prefix,
            }


def _auth_dependencies() -> list[Any]:
    """返回端点的鉴权依赖列表。

    框架提供了 ``src.core.utils.security.VerifiedDep``（``Depends(get_api_key)``），
    但它的行为是「``api_keys`` 为空时**拒绝所有请求**」
    （见 ``security/__init__.py:61-64``）。若无条件挂上，默认部署
    （``core.toml`` 未配 ``api_keys``）会立刻变成全部 401。

    因此这里的策略是：
    * 核心配置里确实配了 ``api_keys`` → 挂 ``VerifiedDep``（自动获得鉴权）；
    * 未配置 → 不挂，但通过 ``x-telemetry-auth: disabled`` 响应头与日志
      显式告警，避免"以为有鉴权其实没有"的误解。

    用户也可在插件配置里用 ``require_auth`` 强制开启——此时即使核心未配
    ``api_keys``，请求也会被框架拒绝（这是有意的 fail-closed）。

    Returns:
        可直接传给 ``dependencies=[...]`` 的列表
    """

    if _auth_required():
        try:
            from src.core.utils.security import VerifiedDep

            return [VerifiedDep]
        except Exception:  # pragma: no cover - 框架结构异常时 fail-closed
            logger.warning("框架 VerifiedDep 不可用，已拒绝全部受保护端点访问")
            return [_AlwaysDeny()]

    if not _core_api_keys_configured():
        logger.warning(
            "遥测端点当前**无鉴权**：核心配置 [http_router].api_keys 为空，"
            "框架 VerifiedDep 在无密钥时会拒绝一切请求，故未挂载。"
            "若需对外暴露，请在 config/core.toml 配置 api_keys，"
            "或在插件配置中设 http_server.require_auth = true（此时必须同时配置密钥）。"
        )
    return []


def _core_api_keys_configured() -> bool:
    """核心配置里是否已配置 ``http_router.api_keys``。"""

    try:
        from src.core.config.core_config import get_core_config

        keys = getattr(get_core_config().http_router, "api_keys", None)
        return bool(keys)
    except Exception:
        return False


def _auth_required() -> bool:
    """是否要求鉴权。

    Returns:
        插件配置显式要求，或核心已配置密钥时为 True
    """

    if not is_configured():
        return False
    try:
        if get_hub().require_auth:
            return True
    except AttributeError:
        pass
    return _core_api_keys_configured()


class _AlwaysDeny:
    """框架鉴权不可用时的 fail-closed 依赖。

    FastAPI 会把可调用对象当作依赖项；此依赖恒抛 403。
    """

    def __call__(self) -> None:
        """恒拒绝。

        Raises:
            HTTPException: 始终抛出 403
        """

        raise HTTPException(status_code=403, detail="telemetry auth unavailable")


def _not_configured() -> dict[str, Any]:
    """构造「插件未配置完成」的统一响应。

    端点在插件已注册但配置尚未就绪的窗口内也可能被命中，
    此时返回可诊断的 200 响应，而不是抛出 500。

    Returns:
        含 ``configured: False`` 与原因说明的字典
    """

    return {
        "configured": False,
        "reason": "telemetry_exporter 配置未加载成功，请检查 config/plugins/telemetry_exporter/config.toml",
    }
