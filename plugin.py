"""telemetry_exporter 插件入口。

职责：组装遥测组件、启动定时采集与外发、卸载时清理全部状态。
"""

from __future__ import annotations

from src.app.plugin_system.api.log_api import get_logger
from src.app.plugin_system.base import BasePlugin, register_plugin

from .command import TelemetryCommand, TelemetryReplyContext
from .config import TelemetryExporterConfig
from .hub import configure, get_hub, is_configured, reset
from .router import TelemetryRouter
from .service import TelemetryService

logger = get_logger("telemetry_exporter")

#: 判定配置对象是否具备本插件需要的三个配置段。
#:
#: 刻意不用 ``isinstance(config, TelemetryExporterConfig)``：框架的
#: ``config_api.load_config`` 命中缓存即直接返回旧实例且**不校验类身份**
#: （``config_manager.py:69-71``），而 ``unload_plugin`` 会 purge
#: ``sys.modules`` 中的插件模块（``plugin_manager.py:376``），使下次导入
#: 产生全新的类对象。reload 后 isinstance 必然失败，配置会被静默回落成
#: 默认值（外发 URL、auth、前缀等定制项全部丢失）。
_REQUIRED_SECTIONS = ("collector", "http_server", "delivery")


def _looks_like_config(config: object) -> bool:
    """按字段探测配置对象是否可用，不依赖类身份。

    Args:
        config: 插件拿到的配置对象

    Returns:
        三个配置段是否齐备
    """

    return all(hasattr(config, name) for name in _REQUIRED_SECTIONS)


@register_plugin
class TelemetryExporterPlugin(BasePlugin):
    """采集核心运行信息、LLM 请求总览与活跃聊天流，并可外发到自建端点。"""

    plugin_name: str = "telemetry_exporter"

    configs: list[type] = [TelemetryExporterConfig]
    dependent_components: list[str] = []

    def get_components(self) -> list[type]:
        """返回插件提供的组件类。

        配置类不在此列出——加载器会先处理 ``configs``，重复列出会被当作
        ``config`` 类型组件二次注册。
        """

        return [
            TelemetryService,
            TelemetryRouter,
            TelemetryReplyContext,
            TelemetryCommand,
        ]

    async def on_plugin_loaded(self) -> None:
        """初始化共享状态、挂载路由并启动定时采集。

        热重载注意
        ----------
        框架的 ``unload_plugin`` **不会**调用 ``unmount_plugin_routers``，
        且 ``ON_ALL_PLUGIN_LOADED`` 只在启动时发布一次。因此仅靠框架，
        ``/reload <plugin>`` 之后：

        * 旧的 Mount 仍留在 ``app.routes`` 上（其闭包绑定已失效的旧 Hub）；
        * 新 Router 永远不会被重新挂载。

        故本插件自行保证幂等挂载：已在挂载表中则跳过，冷启动与 reload 通用。
        """

        from .lifecycle import recover_pending

        await recover_pending()
        config = self.config
        # 不依赖 isinstance 判型：热重载时框架的 config 缓存
        # （config_manager.load_config 命中即返回）不会校验类身份，
        # 而 sys.modules 被 purge 后类对象全新，isinstance 必然失败、
        # 配置会被静默回落成默认值。改用字段探测（duck-typing）。
        if _looks_like_config(config):
            configure(config)  # type: ignore[arg-type]
        else:
            # 配置确实缺失时才用默认值兜底，保证组件可加载、接口可用。
            logger.warning(
                "遥测插件配置对象不可用（缺少配置段），已回退到默认配置；"
                "请检查 config/plugins/telemetry_exporter/config.toml"
            )
            configure(TelemetryExporterConfig())

        hub = get_hub()
        await self._remount_routers()
        await hub.start()
        logger.info(
            f"遥测插件就绪 http_prefix={hub.http_prefix} "
            f"collect_interval={hub.scheduler.interval}s "
            "delivery_mode=reliable_v2 "
            f"delivery_enabled={hub.delivery_status().get('running', False)}"
        )

    async def _remount_routers(self) -> None:
        """幂等地挂载本插件的 Router。

        冷启动时框架的 ``ON_ALL_PLUGIN_LOADED`` 会挂载全部 Router；
        热重载时该事件不再触发，故此处补挂。

        实现要点（曾因踩坑而记录）：
        1. ``mount_router`` 是 **async**，必须 await；当作同步调用会静默返回
           未 await 的协程——挂载不发生，却还打印"已重新挂载"的假成功日志。
        2. ``get_routers_for_plugin`` 返回的 key 是**裸组件名**
           （``telemetry_api``，实测确认），而 ``get_all_mounted_routers``
           的 key 是**完整签名**（``telemetry_exporter:router:telemetry_api``）。
           两者不能直接做集合差——必须先用 ``build_signature`` 重建签名。
           这正是历史踩坑点：曾因误以为前者返回完整签名而比对失败。
        3. 挂载复用框架的 ``mount_plugin_routers``，由它内部完成签名处理。
        4. **必须先做第 2 步的幂等判断**。冷启动时框架已通过
           ``ON_ALL_PLUGIN_LOADED`` 挂过一次，此处若再挂一遍，框架会因签名
           重复抛错并打 ERROR 日志（功能无碍，但每次启动都刷一条误导性错误）。
           框架的 ``mount_plugin_routers`` 自身不做幂等，故由本插件负责。
        """

        try:
            from src.app.plugin_system.api.router_api import (
                get_all_mounted_routers,
                get_routers_for_plugin,
                mount_plugin_routers,
            )
            from src.core.components.types import ComponentType, build_signature

            plugin_name = self.plugin_name
            registered = {
                build_signature(plugin_name, ComponentType.ROUTER, name)
                for name in get_routers_for_plugin(plugin_name)
            }
            pending = registered - set(get_all_mounted_routers())

            if not pending:
                logger.debug("遥测 Router 均已挂载，跳过重复挂载")
                return
            logger.debug(f"待补挂的 Router: {sorted(pending)}")

            await mount_plugin_routers(self)
        except Exception as exc:  # pragma: no cover - 框架结构异常时的兜底
            # 注意：这里必须是 ERROR 级。原实现用 WARNING，随后仍打印
            # "遥测插件就绪"，造成"路由没挂上但看起来正常"的假成功。
            logger.error(
                f"路由补挂失败，HTTP 端点将不可用（不影响定时采集与外发）: "
                f"{type(exc).__name__}: {exc}"
            )

    async def on_plugin_unloaded(self) -> None:
        """停止后台任务、卸载路由并清空状态，避免热重载残留。"""

        # 先卸载路由：必须在 reset() 之前完成，否则 unmount 内部回查
        # get_route_path() 会拿到已被清空的全局 Hub 而退化成默认前缀。
        await self._unmount_routers()
        hub = get_hub() if is_configured() else None
        stopped = hub is None
        try:
            if hub is not None:
                await hub.stop()
                stopped = True
        except Exception as exc:
            # 框架会吞掉卸载钩子的异常并继续卸载，因此这里必须自行兜住并记日志，
            # 否则"停止后台任务失败"会完全不可见。
            logger.error(f"停止遥测后台任务失败（继续卸载）: {type(exc).__name__}: {exc}")
        finally:
            if stopped:
                reset()
            elif hub is not None:
                # 框架仍会 purge；宿主托管任务强持有旧 Hub/receipt/owner lock。
                # 全局仅供同代重试，reload 从宿主公开 metadata 发现恢复责任。
                from .lifecycle import retain_cleanup

                retain_cleanup(hub)
            # 清掉配置缓存：热重载时框架不会清，若留着旧实例，
            # 下次 load 会命中缓存拿回**旧类**的实例，字段探测虽仍可用，
            # 但拿到的是卸载前的旧配置快照。
            try:
                from src.app.plugin_system.api import config_api

                config_api.remove_config(self.plugin_name)
            except Exception as exc:  # pragma: no cover
                logger.debug(f"清理配置缓存失败（可忽略）: {type(exc).__name__}: {exc}")

    async def _unmount_routers(self) -> None:
        """卸载本插件已挂载的 Router。

        框架的 ``unload_plugin`` 不会做这件事，Mount 会残留在应用路由表中
        并指向已失效的闭包。热重载前必须清理，否则新 Router 永远挂不上。

        ``router_api.unmount_plugin_routers`` 是 **async**，必须 await。
        """

        try:
            from src.app.plugin_system.api.router_api import unmount_plugin_routers

            await unmount_plugin_routers(self.plugin_name)
        except Exception as exc:
            logger.warning(f"卸载路由失败（可忽略）: {type(exc).__name__}: {exc}")
        logger.info("遥测插件已卸载")
