"""遥测服务。

把快照能力暴露给其他插件。注意 ``Service`` 不是单例，
因此本服务只做**无状态转发**：数据一律走 :mod:`.hub` 的全局单例。
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from src.app.plugin_system.base import BaseService

from .hub import get_hub, is_configured

if TYPE_CHECKING:
    from src.app.plugin_system.base import BasePlugin


class TelemetryService(BaseService):
    """遥测快照读取服务（只读）。"""

    name: str = "telemetry"
    description: str = "遥测快照与合规状态只读服务"

    def __init__(self, plugin: "BasePlugin") -> None:
        """初始化服务。

        Args:
            plugin: 所属插件实例
        """

        super().__init__(plugin)

    async def get_snapshot(self) -> dict[str, Any] | None:
        """返回最近一次快照。

        Returns:
            快照字典；尚未采集时为 ``None``
        """

        if not is_configured():
            return None
        return get_hub().registry.latest()

    async def collect(self) -> dict[str, Any]:
        """触发一次实时采集。

        Returns:
            新采集的快照；插件未配置完成时抛 ``RuntimeError``
        """

        if not is_configured():
            raise RuntimeError(
                "telemetry_exporter 尚未初始化：插件配置未加载成功，"
                "请检查 config/plugins/telemetry_exporter/config.toml"
            )
        return await get_hub().collect_once()

    async def get_observations(
        self, *, limit: int = 20, cursor: str | None = None, kind: str | None = None,
    ) -> dict[str, Any]:
        """按有界页读取独立非计费观测，不与正式用量明细合并。"""
        if not is_configured():
            return {"data": [], "meta": {"billing": False, "configured": False}}
        return await get_hub().read_observations(limit=limit, cursor=cursor, kind=kind)

    async def get_status(self) -> dict[str, Any]:
        """返回插件自身运行状态。

        Returns:
            含调度器、注册表与可靠投递安全状态的字典
        """

        if not is_configured():
            return {"configured": False}
        hub = get_hub()
        return {
            "configured": True,
            "scheduler": {
                "running": hub.scheduler.running,
                "interval": hub.scheduler.interval,
            },
            "registry": hub.registry.stats(),
            "delivery": hub.delivery_status(),
            "observations": hub.observation_status(),
            "http_prefix": hub.http_prefix,
        }
