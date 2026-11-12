"""遥测快照与 HTTP 外发配置。

设计约束：
- 外发仅使用 reliable_v2，必须显式启用 delivery 并配置接收端。
- 不迁移旧外发开关或凭据；未启用投递时仍可本地采集与查询。
- v2 封批窗口固定为 300 秒，采集周期与持久队列容量可调。
"""

from __future__ import annotations

from typing import ClassVar

from src.app.plugin_system.base import BaseConfig, Field, SectionBase, config_section


class TelemetryExporterConfig(BaseConfig):
    """telemetry_exporter 插件配置。"""

    name: ClassVar[str] = "config"
    description: ClassVar[str] = "遥测快照与 HTTP 外发配置"

    @config_section("collector")
    class CollectorSection(SectionBase):
        """采集行为配置。"""

        #: 定时采集周期（秒）。0 表示禁用定时采集，仅由 HTTP 端点按需触发。
        interval_seconds: float = Field(
            default=60.0,
            ge=0.0,
            le=86400.0,
            description="定时采集周期（秒），0 表示禁用定时采集",
        )

        #: 单次采集内每个数据源的超时（秒），防止慢查询拖住采集任务。
        source_timeout_seconds: float = Field(
            default=5.0,
            ge=0.1,
            le=120.0,
            description="单次采集内每个数据源的超时（秒）",
        )

        #: 保留的历史快照数量，用于趋势查看。
        history_size: int = Field(
            default=60,
            ge=1,
            le=1000,
            description="内存中保留的历史快照数量",
        )

        #: 采集近期 LLM 明细的最大条数。明细为 SELECT * 结果，默认关闭以避免过量字段外传。
        recent_limit: int = Field(
            default=0,
            ge=0,
            le=200,
            description="采集近期 LLM 请求明细的最大条数，0 表示不采集明细",
        )

        #: 是否采集区间增量段（``llm_delta``）。
        #:
        #: 与滑动窗口的 ``llm.summary`` 不同，本段给出的是**自上次采集以来的真实增量**，
        #: 仅供本地快照与查询使用，不作为 v2 精确事实或历史回补来源。
        #:
        #: 关闭时该段标记为不可用，不影响其余采集。
        collect_llm_delta: bool = Field(
            default=True,
            description="是否采集区间增量段（llm_delta，累计区间内的真实增量）",
        )

        #: 是否统计客户端 error / warning 日志条数。
        #:
        #: 通过订阅内核 logger 的 ``log_output`` 事件实现（见 ``log_counter.py``）。
        #: 统计值为**自插件加载以来的累计条数**，只增不减。
        #:
        #: 关闭时该段会标记为不可用，不影响其余采集。
        collect_log_counts: bool = Field(
            default=True,
            description="是否统计客户端 error/warning 日志条数（累计值，只增不减）",
        )

    @config_section("http_server")
    class HttpServerSection(SectionBase):
        """本地只读 HTTP 端点配置。"""

        enabled: bool = Field(default=True, description="是否启用本地只读 HTTP 端点")

        prefix: str = Field(default="/telemetry", description="路由挂载前缀")

        #: 允许的跨域来源白名单；留空表示不启用 CORS。
        cors_origins: list[str] = Field(default=[], description="CORS 白名单，留空表示不启用 CORS")

        #: 端点是否允许实时触发一次采集。
        allow_on_demand: bool = Field(default=True, description="是否允许通过 HTTP 触发实时采集")

        #: 是否强制要求 API 密钥鉴权。
        #:
        #: 置为 true 时插件会挂上框架的 ``VerifiedDep``；此时若核心配置
        #: ``[http_router].api_keys`` 为空，框架会**拒绝所有请求**（fail-closed），
        #: 因此启用前必须先在 ``config/core.toml`` 配置密钥。
        #:
        #: 留空（false）时的行为：若核心已配置 ``api_keys`` 仍会自动启用鉴权；
        #: 否则不加鉴权并在启动日志中告警。
        require_auth: bool = Field(
            default=False,
            description="是否强制要求 API 密钥鉴权（启用前必须先在 core.toml 配置 api_keys）",
        )

    @config_section("delivery")
    class DeliverySection(SectionBase):
        """Reliable v2 batch delivery configuration."""

        enabled: bool = Field(default=False, description="是否显式启用可靠 v2 投递（还需配置 server_url）")
        server_url: str = Field(
            default="", description="接收端 HTTPS origin 或反向代理前缀；HTTP 仅限 loopback"
        )
        auth_header_name: str = Field(default="X-Api-Key", description="接收端单一鉴权请求头")
        auth_token: str = Field(default="", description="接收端凭据（明文；不要提交到版本库）")
        spool_path: str = Field(
            default="data/telemetry_exporter/outbox.sqlite3", description="持久可靠队列路径"
        )
        max_bytes: int = Field(
            default=512 * 1024 * 1024, ge=1024 * 1024, description="Spool 容量上限，满时背压不丢未确认批"
        )
        reserve_bytes: int = Field(
            default=16 * 1024 * 1024, ge=1, description="回执和回收事务保留空间"
        )
        retry_base_seconds: float = Field(default=1.0, ge=0.1, le=60.0, description="v2 短指数退避起点")
        retry_max_seconds: float = Field(default=60.0, ge=1.0, le=3600.0, description="v2 指数退避上限")
        upload_timeout_seconds: float = Field(default=10.0, ge=0.1, le=10.0, description="单个数据 HTTP 请求总截止")
        heartbeat_interval_seconds: float = Field(default=30.0, ge=5.0, le=60.0, description="独立存活心跳间隔")
        heartbeat_timeout_seconds: float = Field(default=5.0, ge=0.1, le=5.0, description="心跳 HTTP 总截止")
        source_page_size: int = Field(default=1000, ge=1, le=1000, description="每页读取并持久化的源记录数")

    @config_section("observations")
    class ObservationsSection(SectionBase):
        """独立非计费补充观测；新增持久留存必须显式启用。"""

        enabled: bool = Field(default=False, description="显式启用LLM事件及已观察日志计数的本地持久留存")
        store_path: str = Field(
            default="data/telemetry_exporter/observations.sqlite3",
            description="插件自有补充观测数据库，不得指向源统计库或事实Spool",
        )
        max_bytes: int = Field(
            default=64 * 1024 * 1024, ge=1024 * 1024,
            description="观测库容量预算；满时拒绝新观测并报告未接管，不删除未ACK数据",
        )
        upload_interval_seconds: float = Field(
            default=2.0, ge=0.1, le=3600, description="补充观测重试tick，远端仍需delivery显式启用",
        )

    # 各配置节必须在此显式声明为字段，否则 config_section 注册的段不会出现在实例上。
    collector: CollectorSection = Field(
        default_factory=CollectorSection, description="采集行为配置"
    )
    http_server: HttpServerSection = Field(
        default_factory=HttpServerSection, description="本地只读 HTTP 端点配置"
    )
    delivery: DeliverySection = Field(default_factory=DeliverySection, description="遥测可靠投递配置")
    observations: ObservationsSection = Field(
        default_factory=ObservationsSection, description="独立非计费补充观测配置",
    )
