"""遥测快照与 HTTP 外发配置。

设计约束：
- 不含任何密钥默认值；外发端点与鉴权信息留空表示「不外发」。
- 采集窗口、限流、批次大小均可调，避免把运行时压垮。
"""

from __future__ import annotations

from typing import ClassVar, Literal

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
        #: 窗口之间不重叠，接收端可安全跨报文求和得到「区间净消耗」。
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

    @config_section("privacy")
    class PrivacySection(SectionBase):
        """标识符脱敏配置。"""

        #: 是否以哈希形式输出 stream_id 等标识符（默认开启）。
        hash_identifiers: bool = Field(
            default=True,
            description="是否哈希化 stream_id 等标识符",
        )

        #: 哈希盐值。留空表示使用进程内随机盐值（重启后哈希不可跨进程比对）。
        hash_salt: str = Field(
            default="",
            description="标识符哈希盐值，留空使用进程内随机盐",
        )

        #: 兼容旧配置名；仅控制旧 api_provider/base_urls（实际为 base URL）是否明文。
        #: model_name 与 model_identifier 始终按原值输出。
        expose_model_identity: bool = Field(
            default=False,
            description="兼容旧配置项；是否明文输出旧 api_provider/base_urls（实际为 base URL）",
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
        """显式可靠批次选项；不修改既有用户配置或默认外发开关。"""

        mode: Literal["legacy", "reliable_v2"] = Field(
            default="legacy", description="legacy 与 reliable_v2 互斥，v2 不降级发送旧协议"
        )
        server_url: str = Field(
            default="", description="v2 接收端 HTTPS origin 或反向代理前缀；HTTP 仅限 loopback"
        )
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

    @config_section("exporter")
    class ExporterSection(SectionBase):
        """HTTP 外发配置。"""

        enabled: bool = Field(default=False, description="是否启用 HTTP 外发")

        #: 外发目标 URL。留空时即使 enabled=true 也不会发送任何数据。
        endpoint: str = Field(default="", description="外发目标 URL（POST JSON）")

        #: 鉴权请求头，键为 Header 名，值为 Token/密钥。留空则不发送鉴权头。
        auth_headers: dict[str, str] = Field(
            default={},
            description="鉴权请求头映射，例如 Authorization",
        )

        #: 鉴权请求头名称。与 ``auth_token`` 配合使用，发送
        #: ``<auth_header_name>: <auth_token>``。留空则不发该头。
        #:
        #: 与 ``auth_headers`` 的关系：两者都会被发送；同名时
        #: ``auth_headers`` 的值优先（便于临时覆盖）。
        auth_header_name: str = Field(
            default="X-Api-Key",
            description="鉴权请求头名称（配合 auth_token 使用）",
        )

        #: 鉴权令牌值。**明文存储**，不要提交到版本库。
        #:
        #: 留空表示不发送鉴权头——此时接收端必须也不校验，
        #: 否则每次推送都会 401 并最终熔断。
        auth_token: str = Field(
            default="",
            description="鉴权令牌（明文；留空则不发送鉴权头）",
        )

        interval_seconds: float = Field(
            default=300.0,
            ge=0.0,
            le=86400.0,
            description="外发周期（秒），0 表示不启用定时外发",
        )

        timeout_seconds: float = Field(
            default=10.0,
            ge=0.1,
            le=300.0,
            description="单次外发请求超时（秒）",
        )

        #: 外发失败后的退避倍数，避免端点故障时刷屏重试。
        backoff_factor: float = Field(
            default=2.0,
            ge=1.0,
            le=10.0,
            description="连续失败后的退避倍数",
        )

        max_backoff_seconds: float = Field(
            default=3600.0,
            ge=1.0,
            le=86400.0,
            description="退避上限（秒）",
        )

        #: 外发失败达到该次数后暂停外发，等待人工或配置 reload 恢复。
        max_consecutive_failures: int = Field(
            default=5,
            ge=1,
            le=100,
            description="连续失败多少次后熔断暂停外发",
        )

        #: 本实例标识，随每条外发报文的 ``source.instance_id`` 上报。
        #:
        #: 接收方需要它来区分多个 Bot 实例——否则无法知道某份快照来自哪台。
        #: 留空则生成进程内随机值：**重启后会变**，跨重启的时序关联会断链。
        #: 需要长期追踪请显式配置稳定值（实例编号、主机别名等，勿用真实主机名）。
        instance_id: str = Field(
            default="",
            description="本实例标识（source.instance_id）；留空使用随机值，重启即变",
        )

        #: 展示用来源名，便于接收方界面识别来源。
        agent_name: str = Field(
            default="mofox-bot",
            description="展示用来源名（source.agent）",
        )

    # 各配置节必须在此显式声明为字段，否则 config_section 注册的段不会出现在实例上。
    collector: CollectorSection = Field(
        default_factory=CollectorSection, description="采集行为配置"
    )
    privacy: PrivacySection = Field(default_factory=PrivacySection, description="标识符脱敏配置")
    http_server: HttpServerSection = Field(
        default_factory=HttpServerSection, description="本地只读 HTTP 端点配置"
    )
    exporter: ExporterSection = Field(default_factory=ExporterSection, description="HTTP 外发配置")
    delivery: DeliverySection = Field(default_factory=DeliverySection, description="可靠批次外发配置")
