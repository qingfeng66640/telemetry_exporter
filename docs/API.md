# HTTP API 开发文档（telemetry_exporter）

本文档面向**调用方**（前端轮询、外部采集器、运维脚本），描述插件对外暴露的
本地 HTTP 接口。所有字段与约束均以源码为准，未做推测。

本文的本地快照继续使用 `schema_version="1.1.0"`；唯一远端协议为 `telemetry-batch/2`，接收合同见 [`RECEIVER_GUIDE.md` §1](RECEIVER_GUIDE.md#1-可靠投递telemetry-batch2)。本地 `/snapshot` 与 `/history` 不会变为可靠批次或逐请求查询接口。本文不声明已完成生产部署或验收。

> 与 `README.md` 的分工：README 面向「装什么、怎么配、有什么限制」；
> 本文面向「怎么调、返回什么、字段什么意思、异常怎么办」。

## 1. 通用约定

### 1.1 基础信息

| 项 | 值 |
|---|---|
| 协议 | HTTP/1.1（由框架的 FastAPI 应用承载） |
| 方法 | 全部为 `GET`；`/collect` 会触发采集和更新本地状态，不是纯读；无配置修改入口 |
| 挂载前缀 | `http_server.prefix`，默认 `/telemetry` |
| 监听地址 | 框架 `core.toml` 的 `[http_router].http_router_host`，默认 `127.0.0.1` |
| 监听端口 | `[http_router].http_router_port`，默认 `8000` |
| Content-Type | `application/json` |
| 字符编码 | UTF-8 |

核心 `enable_http_router` 默认开启。实际 URL 形如 `http://<host>:<port><prefix><endpoint>`。
`prefix` 在插件加载时规范化：自动补前导 `/`、去掉尾部 `/`、空值回落 `/telemetry`。

### 1.2 端点一览

| 端点 | 作用 | 鉴权 |
|---|---|---|
| `GET <prefix>/snapshot` | 最近一次遥测快照 | 按下节配置 |
| `GET <prefix>/collect` | 触发一次实时采集并返回 | 按下节配置 |
| `GET <prefix>/history` | 保留的历史快照 | 按下节配置 |
| `GET <prefix>/compliance` | 不合规引用清单 | 按下节配置 |
| `GET <prefix>/status` | 详细运行状态 | 按下节配置 |
| `GET <prefix>/observations` | 待确认非计费观测分页 | 始终强制鉴权，无密钥拒绝 |
| `GET <prefix>/health` | 最小存活探针 | **无** |

### 1.3 鉴权

路由注册时决定是否挂载框架的 `src.core.utils.security.VerifiedDep`。启用鉴权的请求需要携带 `X-API-Key`。

| 配置 | `/snapshot`、`/collect`、`/history`、`/compliance`、`/status` |
|---|---|
| 核心 `[http_router].api_keys` 非空 | 需要有效密钥 |
| 核心无密钥，插件 `require_auth = true` | 拒绝请求，返回 `401` |
| 核心无密钥，插件 `require_auth = false`（默认） | 无需密钥，启动日志告警 |

`/observations` 在上述三种配置下均要求有效密钥。`/health` 和框架生成的
`/docs`、`/redoc`、`/openapi.json` 路由无需密钥。

请保留 `127.0.0.1` 监听。需要从其他主机访问时，先配置核心密钥，再用启用 TLS 的反向代理限制
整个路由前缀。普通快照可能包含模型标识、供应商 URL、请求名和聊天流 ID。
修改插件的 `http_server.require_auth` 后重载插件。修改 `core.toml` 中的 `[http_router].api_keys` 后重启 Neo-MoFox。

### 1.4 CORS

`http_server.cors_origins` 为空列表时不挂载 CORS 中间件。浏览器默认无法跨域读取响应，
但仍可能发送简单 GET 请求，例如触发 `/collect`。配置白名单后仅允许白名单内的来源跨域读取。

> ⚠️ **不要填 `["*"]`**。插件会**丢弃**该项并记录 warning，不会把它传给框架的
> `CORSMiddleware`；只填 `["*"]` 时等价于不挂载 CORS，不放开任何来源。
> 需要跨域时请显式列出可信 origin。
>
> 另注意 CORS 只约束浏览器；curl / 服务端请求不受影响。
> 它不是访问控制手段——鉴权请用 `require_auth`。

### 1.5 状态码

| 码 | 含义 | 触发条件 |
|---|---|---|
| `200` | 成功 | 正常 |
| `401` | 未授权 | 端点要求鉴权，调用者未提供密钥或核心密钥列表为空 |
| `403` | 禁止 | 端点要求鉴权，提供的密钥不在已配置的核心密钥列表中 |
| `404` | 端点未找到或已关闭 | 路径不匹配，或通过所需鉴权及参数校验后命中已关闭的数据端点 |
| `422` | 参数校验失败 | 请求参数类型不正确，例如 `observations` 的 `limit` 不是整数 |

> 框架 `security/_validate_api_key` 只有 401 与 403 两条分支，**不存在 503**
> （见 `src/core/utils/security/__init__.py`）。

**`200` 不代表数据可用**：内部各数据段可能处于降级状态，
必须逐段检查 `available` 字段（见 §3）。

### 1.6 「未配置」响应

插件配置尚未就绪时（`on_plugin_loaded` 未完成），除 `/health` 与
`/compliance` 外的端点返回 **200** 而非 5xx：

```json
{
  "configured": false,
  "reason": "telemetry_exporter 配置未加载成功，请检查 config/plugins/telemetry_exporter/config.toml"
}
```

这是有意的：让调用方能区分「插件没配好」与「服务挂了」。

> 两个例外端点返回的是**另一种**形状，不是本信封：
> `/health` 返回 `{ok, configured}`；`/compliance` 返回完整合规清单。

## 2. 端点详解

### 2.1 `GET <prefix>/health`

免鉴权的本地存活探针，不返回 URL、凭据或错误文案。请求无参数。
未配置时返回 `{"ok": true, "configured": false}`；已配置且 HTTP 被关闭时返回 404。

**响应 200 示例（v2 运行中）**

```json
{
  "ok": true,
  "configured": true,
  "delivery_mode": "reliable_v2",
  "runtime_running": true,
  "heartbeat_running": true,
  "scheduler_running": false,
  "scheduler_enabled": true,
  "scheduler_last_tick_at": null,
  "scheduler_last_tick_age_seconds": null,
  "scheduler_stale": false,
  "scheduler_dead": false,
  "snapshot_available": true
}
```

| 字段 | 类型 | 说明 |
|---|---|---|
| `ok` | bool | 按下述规则计算的本地任务状态；不是远端存活或完整投递保证 |
| `configured` | bool | Hub 是否就绪；false 时其余诊断字段不存在 |
| `delivery_mode` | str | 固定 `reliable_v2`，不是可切换的配置项 |
| `runtime_running` | bool | v2 运行时未处于停止状态 |
| `heartbeat_running` | bool | 本地心跳任务仍运行，不表示远端最近接受了 nonce |
| `scheduler_running` | bool | 本地 scheduler 是否运行；v2 运行时由独立 collect 任务替代它 |
| `scheduler_enabled` | bool | 仅表示 `collector.interval_seconds > 0`，不表示本地 scheduler 实际启动 |
| `scheduler_last_tick_at` | float \| null | 本地 scheduler 最近结束一次采集尝试的 Unix 秒；从未尝试为 null |
| `scheduler_last_tick_age_seconds` | float \| null | 距该次尝试的秒数；从未尝试为 null |
| `scheduler_stale` | bool | 已有 tick，且距离上次尝试超过 `2 × interval + 5` 秒 |
| `scheduler_dead` | bool | 已有 tick、周期大于 0，但本地 scheduler 已退出 |
| `snapshot_available` | bool | 本地是否已有至少一份快照 |

**当前判定规则**

```text
enabled = collector.interval_seconds > 0
age = now - scheduler_last_tick_at  # 从未尝试时为 null
scheduler_stale = enabled and age is not None and age > 2 × interval + 5
scheduler_dead = enabled and age is not None and not scheduler_running
local_ok = not (scheduler_stale or scheduler_dead)
delivery_ok = runtime_running and delivery.tasks.seal and delivery.tasks.first_send and delivery.tasks.retry
ok = delivery_ok if runtime_running else local_ok
```

v2 运行时本地 scheduler 常为 false/null，这是预期；采集任务看 `/status` 的
`delivery.tasks.collect`（周期为 0 时可缺席）。未启用投递或 URL 留空时走本地采集，
`runtime_running=false` 本身不令 `ok=false`；刚加载尚无 tick 时也可能 `ok=true`。
当前 `ok` 不检查心跳成功、凭据、源覆盖或 ACK；即使 `ok=true`，仍可能有暂停或积压。
完整诊断请看 `/status`，不要用探针证明远端 alive、stored/applied 或源数据完整。

### 2.2 `GET <prefix>/snapshot`

返回最近一次采集的完整快照。**不触发**新采集（纯读）。

**请求**：无参数。

**响应 200**

```json
{
  "snapshot": { ... 见 §3 ... } | null,
  "registry": {
    "has_snapshot": true,
    "collect_count": 42,
    "collect_error_count": 0,
    "last_collected_at": 1763234567.89,
    "last_error": null,
    "history_size": 42,
    "history_capacity": 60
  }
}
```

`snapshot` 为 `null` 表示尚未完成首次采集。调用方应据此渲染「等待中」，
而不是当作错误。`registry` 字段始终存在，可用于判断插件整体健康度。

**`registry` 字段**

| 字段 | 类型 | 说明 |
|---|---|---|
| `has_snapshot` | bool | 是否已有至少一份快照 |
| `collect_count` | int | 累计成功采集次数 |
| `collect_error_count` | int | 累计采集失败次数 |
| `last_collected_at` | float \| null | 最近一次成功采集的 Unix 时间戳 |
| `last_error` | str \| null | 最近一次采集失败时的**公开错误标识**；只含异常类型名，异常原文仅进本地日志 |
| `history_size` | int | 当前保留的历史条数 |
| `history_capacity` | int | 历史容量上限（即 `history_size` 配置值） |

### 2.3 `GET <prefix>/collect`

**触发一次实时采集**并返回本地快照。v2 运行时同时等待一次源观察，
但不强制封窗或立即上传；`collected=true` 不证明明细已完整入队、stored 或 applied，
还须检查 `/status` 的 `delivery.source_state`、coverage 与积压。

> ⚠️ 这是唯一会产生数据库负载的端点。插件已实现 single-flight：
> 并发请求会被合并为一次真实采集；但**非并发的连续调用**每次都会真实查库。
> 轮询场景请改用 `/snapshot`。

**请求**：无参数。

**响应 200（成功）**

```json
{ "collected": true, "snapshot": { ...见 §3... } }
```

**响应 200（被配置禁用）**

```json
{ "collected": false, "reason": "on-demand collect disabled by config" }
```

**采集异常**：单个数据源失败通常降级为 `available: false` 并仍返回 200；
但**整次采集抛出异常时端点没有兜底**，异常会继续向框架传播（可能成为 5xx），
不会返回上面的禁用响应体。调用方必须同时处理非 2xx。

### 2.4 `GET <prefix>/history`

返回保留的历史快照，按时间**正序**。

**请求**：无参数。

**响应 200**

```json
{
  "history": [ { ...快照... }, ... ],
  "registry": { ...同 2.2... }
}
```

**容量**：`collector.history_size`，默认 60，上限 1000。超出时丢弃最旧的。

> ⚠️ 无分页参数。`history_size` 设为 1000 且 `recent_limit` 较大时，
> 单次响应可达数十 MB 量级。建议客户端不要频繁拉取本端点。

### 2.5 `GET <prefix>/status`

返回本地采集、注册表和可靠投递状态，不返回 server URL 或凭据。

> `/status` 与 `/health` 的鉴权策略不同：`/health` 始终免鉴权；`/status` 与其他敏感端点按本地 HTTP 鉴权配置保护。

**响应 200**

```json
{
  "scheduler": { "running": false, "interval": 60.0 },
  "registry": { ... },
  "delivery": {
    "mode": "reliable_v2", "running": true, "window_seconds": 300,
    "source_state": "ready", "tasks": { ... },
    "transport": { "registered": true, "paused": false },
    "heartbeat": { "state": "alive", "running": true },
    "delivery": { "outbox_batches": 0, "held_batches": 0 }
  },
  "http_prefix": "/telemetry"
}
```

Delivery 是唯一远端传输状态；其运行不代表当前无积压、批次已应用或心跳当前仍有效。状态字段与 HELD/fencing 恢复语义见 §2.5.1。

### 2.5.1 可靠模式的 `delivery` 状态

`GET /status`、Service `get_status()` 和 `/telemetry` 命令均返回该状态。未启用时 `state="not_configured"`；启动后的字段描述与安全边界仍适用。

| 字段 | 含义 |
|---|---|
| `mode` / `running` / `window_seconds` | 固定 `reliable_v2` / 运行时状态 / 300 秒观察窗 |
| `source_state` | `not_started` / `ready` / `partial` / `unavailable` / `reset_required`；ready 不证明源历史无遗漏 |
| `attribution_status` / `attribution_complete` | `unknown` / false 表示组件归属无可信来源，不表示 `request_name` 缺失 |
| `last_error` | 安全短 code 或 null；不含响应正文、URL 或秘密 |
| `settlement_pending` | 任一投递线的本地 ACK/重试结算未完成；运行时保留责任并优先重试 |
| `lanes.first_send` / `lanes.retry` | 各线独立状态：`busy`、`settlement_pending`、`ack_pending`、`inflight_batches`、`pending_batches`；ACK 待落盘不等于已应用 |
| `tasks` | collect/seal/first_send/retry 是否运行；采集周期为 0 时 collect 可缺席；首次投递与到期重试各自独立 |
| `delivery` | Spool 安全缓存，不现场访问 SQLite |
| `transport` | 注册、凭据暂停/围栏和安全错误状态 |
| `heartbeat` | nonce 心跳状态与最后 alive 时间；不含 session/challenge |

Spool 字段位于 `delivery.delivery.*`：

| 字段 | 含义 |
|---|---|
| `ready` / `source_reset_required` | 源基线可读且无 reset 闩锁；reset 为持久暂停状态 |
| `window_seconds` / `next_seq` | 固定窗口及下一个待封存序号 |
| `outbox_batches` / `outbox_bytes` | 未 ACK 批数及冻结内容字节数 |
| `oldest_unacked_at_ms` | 最旧未 ACK 批创建时间或 null |
| `held_batches` / `inflight_batches` | 冻结批（含兼容等待）及当前在途批 |
| `pending_batches` / `stored_batches` / `applied_batches` | 待发送批 / 已获持久回执批 / 最近回执水位已证明应用的本地存储批；三者不同 |
| `stored_waiting_apply_batches` | 已 stored 但最近水位未证明 applied；不代表接收端当前仍未应用 |
| `earliest_blocking_seq` / `earliest_blocking_reason` | 最早未 ACK 序号及安全原因；无阻塞为 null |
| `last_failure` | 最近持久失败的 code/category/http_status/at_ms/seq；无 message 原文 |
| `next_recovery_at_ms` | 最早允许恢复检查时间，包含全局冷却与注册重试期限。legacy 仍需操作员触发；null 表示无候选 |
| `registration` | 安全注册元数据：state/attempts/next_retry_at_ms/error_code/error_category/http_status；不含 writer/owner |
| `last_observed_applied_through_seq` / `applied_watermark_freshness` | 最近 durable receipt 的应用水位 / 固定 unknown：不是实时 projector 状态 |
| `first_send_pending_batches` / `retry_pending_batches` | 首次待发批 / 重试待发批；重试待发数包含尚未到期批，不表示当前可领取 |
| `first_send_inflight_batches` / `retry_inflight_batches` | 各投递线当前在途批数，每线最多一批 |
| `last_observed_window_end` | 最近观察窗口结束时间；不是完整覆盖保证 |
| `applied_through_seq` | 最近收到的应用水位缓存 |
| `logical_bytes` / `physical_bytes` | 逻辑预算用量及 SQLite/WAL/SHM 文件用量 |
| `max_bytes` / `reserve_bytes` | 当前 Spool 总预算与 ACK/回收预留预算 |
| `overcapacity` / `clock_regressed` | 背压或显著时钟倒退标志 |
| `restart_recovery_required` | 宿主取消后存在未落盘的内存结算结果；原冻结批留待重启幂等恢复，不代表本地 ACK 已提交 |

`/telemetry retry-delivery` 只恢复当前已加载的凭据尝试，不解除 HELD、注册冲突或 server fencing，不强制立刻上传。更换 key 后须重载插件。

#### HELD 升级恢复（不等于接收或应用）

- `GET /ingest/v2/capabilities` 的 `batch_features` 声明 `log_counter_identity` / `model_identity_extended`；长模型同时检查原 `model_identity_max_chars`。缺所需能力时不盲发，登记兼容 HELD。
- `async V2Runtime.recovery_once() -> dict[str, Any]` 每轮最多复查 1 批已确认兼容拒收。历史 `http_422` 则由后台重试 lane 优先检查最早未确认批，同轮共享持久探测限频；自动历史恢复要求新鲜鉴权 capabilities 声明 `delivery-errors/1` 与该批所需特性，并通过本地原始字节、摘要、批身份及窗口核对。已确认兼容拒收仅接受 HTTP 400/422/426 搭配白名单 `unsupported_protocol` / `unsupported_batch_capability` 或本地缺能力判定，不信任远端 category。
- 安全诊断显式镜像 `delivery-errors/1` 枚举并校验状态范围：400/415/422 的非法批码保留为 `invalid_batch`，409/422 的冲突码为 `conflict`，408/429/5xx 的容量码为 `capacity`；未知码或状态错配保留 HTTP 状态并用 `http_<status>`，不透传任意字符串。410/413 始终永久 HELD（`invalid_batch`），401/403 始终 `auth`，409 围栏为 `fenced`；诊断保留具体 `writer_fenced`/`server_fenced`，共享暂停仍统一为 `server_fenced`。
- 显式 `/telemetry recover-held [limit]`（OPERATOR）、`async V2Runtime.recover_held(limit: int = 20) -> dict[str, Any]`、`async TelemetryHub.recover_v2_held(limit: int = 20) -> dict[str, Any]` 只接纳旧 `http_422`（未记录新错误分类），默认20/上限50。先检查冻结 hash、本地协议、批次身份与窗口，再 fresh capabilities。每次只读取候选批，累计最多64MiB；不会扫描全部 payload。
- 注册控制面也持久化发网前占位和结果：白名单确认的注册兼容拒收不设永久注册 HELD，由首次/重试发送循环到期自动重新注册；沿用本 boot 的身份和 writer，不因拒收主动换 writer。兼容重试至少60秒、指数上限3600秒，服务端更长 Retry-After 为下界；正常新 boot 保留同一 Spool 的期限。401/403 需显式凭据重试，fencing、永久/未知注册失败不自动放开。
- schema 5 只添加恢复分类、次数、下次检查、进度、单行注册元数据与局部索引，保留原 bytes/hash/seq/identity；元数据计入容量。较早的 schema5 候选库仅在全部注册列缺失时原子补齐，部分缺失则报错，不重置既有期限。联网前持久占位，全局至少60秒；单批指数60/120/240…秒，上限3600秒；服务端更长的 `Retry-After` 会原子延长全局与本轮相关批次的最早检查时间，不受该指数上限截短。重启和重复命令不绕限频。自动复查历史批次时缺能力或错误合同保持历史分类，后续复查仍要求同样的安全门槛。
- 能力通过仅转 pending，仍由原上传 lane CAS 领取/结算；真实上传再次兼容拒收继续退避，永久非法/未知422停止恢复。401/403 始终凭据暂停，409围栏不解除，410/413、其他未知4xx不自动解冻；不会删批或跳过序号。
- 汇总 `checked/scheduled/reasons` 表示本次检查与安排；`still_held` 是刷新后本地安全缓存中的全部 HELD 批数，包含超出 limit、冷却中和不可恢复批，不是 `checked-scheduled`。`next_recovery_at_ms` 是全局最早复查时间；`next_automatic_legacy_recovery_at_ms` 是当前最早未确认批的自动历史复查期限（`null` 表示队首不符合条件），`earliest_blocking_recovery_reason` 提供该批的持久复查结果。期限不代表鉴权或围栏已放行。scheduled 不是 stored，更不是 applied。应用水位仅来自最近完整回执，之后可能陈旧；没有新回执时不会推断 projector 已完成。
- `transport.server_runtime` 仅返回通过校验的 instance_id/started_at_ms/build_fingerprint/product_version；不含路径、token、header、内容或模型文本。心跳 delivery 字段白名单保持不变。

### 2.5.2 `GET <prefix>/observations`

独立非计费观测查询，始终挂载框架 `VerifiedDep`，无核心密钥时拒绝访问；不会继承旧快照端点的无鉴权兼容行为。参数 `limit` 默认 20、最大 100，`cursor` 是绑定筛选和上界的不透明游标，`kind` 可筛选 `llm_before`、`llm_after`、`llm_failed`、`log_counts`。返回 `data` 与 `meta.billing=false`；不提供与请求 facts 的猜测关联，不累加到计费总量。Service 同名能力为 `get_observations(limit=20, cursor=None, kind=None)`。

本地 `data` 仅列出待确认 outbox，不是永久观测历史；精确 ACK 后记录会回收。分页固定插入上界，但不会为分页保留已 ACK 删除项；继续翻页须保持相同 `kind`。观测未启用时返回空页和明确状态，不打开真实源数据库；数据库配置及源侧边界见参数文档。

### 2.6 `GET <prefix>/compliance`

返回不合规引用清单。

**响应 200**

```json
{
  "count": 9,
  "policy": "...",
  "references": [ ... ],
  "notes": [ ... ]
}
```

> `references[]` 的每一项含 `key` / `module` / `import_module` / `symbol` /
> `reason` / `planned_api` / `location` 七个字段。
> `module` 是符号**定义所在**的子模块，`import_module` 是代码 import 语句
> **字面**写出的模块（`from src.kernel.concurrency import get_watchdog` 导入的是父包）。
> 逐条明细见 [`COMPLIANCE.md`](../COMPLIANCE.md)。

> **边界差异**：本端点在 Hub **未配置**时仍返回 200 与完整清单
> （合规登记是静态的，不依赖运行时）；只有 Hub 已配置且
> `http_server.enabled = false` 时才返回 404。
> `/health` 返回最小 `{ok, configured}`；其余端点在未配置时返回 §1.6 的信封。

**运维用途**：`count > 0` 说明插件仍含不合规引用。
框架补齐 `telemetry_api` 后，此处应归零——可用作补齐进度的检查点。

## 3. 快照数据结构

`snapshot` 是本地快照/历史/采集接口共用的结构，不是远端批次 payload。
**正常情况下顶层有 12 个键**；调用方仍须容忍新增字段。`recent_limit` 和
`collect_llm_delta` 仍生效，但 local recent、分组与 delta 不进入 v2 用量真源。

> ⚠️ **v2 源重置后是精简快照**：检测到 `source_reset_required` 时插件只采集内存健康，
> `/snapshot`、`/history` 与 Service 返回值可能只有 `runtime`、`llm` 两个键，
> **不含 `schema_version`、`collected_at`、`streams` 等**。消费方必须按键存在性判断，
> 不能无条件索引正常快照字段。

```json
{
  "schema_version": "1.1.0",
  "collected_at": 1763234567.89,
  "duration_ms": 42.31,
  "instance": { ... },
  "llm":      { ... },
  "llm_delta": { ... },
  "runtime":  { ... },
  "plugins":  { ... },
  "streams":  { ... },
  "events":   { ... },
  "logs":     { ... },
  "compliance": { ... }
}
```

| 顶层键 | 类型 | 说明 |
|---|---|---|
| `schema_version` | str | 快照结构版本，当前 `"1.1.0"`；不是 manifest 的插件版本 |
| `collected_at` | float | 本次采集开始的 Unix 时间戳（浮点秒） |
| `duration_ms` | float | 本次采集耗时（毫秒，保留 2 位小数） |
| `instance` | obj | 进程信息（见 §3.2，无信封） |
| `llm` | obj | LLM 滑动窗口统计与可选近期明细（见 §3.3） |
| `llm_delta` | obj | 显式区间 LLM 增量，须检查 `available` 与 `partial`（见 §3.10） |
| `runtime` | obj | 运行状态（见 §3.4，**不合规引用**） |
| `plugins` | obj | 已加载插件（见 §3.5） |
| `streams` | obj | 聊天流（见 §3.6） |
| `events` | obj | 事件计数（见 §3.7） |
| `logs` | obj | 客户端 error/warning 日志累计计数（见 §3.8） |
| `compliance` | obj | 不合规引用清单（见 §3.9） |

### 3.1 通用信封：降级语义（最重要）

**所有可能失败的数据段**都遵循统一信封：

```json
{ "available": true,  "data": <段内容> }
{ "available": false, "reason": "<异常类型名>" }
```

**`reason` 使用异常类型名或固定短标识**（如 `RuntimeError`、`timeout after 5.0s`、
`source_reset`），不含异常原文——原文可能内嵌本机路径与用户名。完整原因请查受保护的本地日志。

**调用方必须逐段检查 `available`**，不能假设 `data` 一定存在。
任一段失败**不会**导致整次采集失败——插件的核心不变量。

> ⚠️ **不是每个段都有 `available`**（见 §3.3.6 与下表）。
> 严格解析器直接 `seg["available"]` 会 KeyError。

| 段 | 有 `available`？ | 成功时数据键 |
|---|---|---|
| `llm.summary` / `by_model` / `by_request_name` / `by_stream` / `cache_hit_rate` | ✅ | `data` |
| `llm.recent` | ❌ **看 `enabled`** | `requests` |
| `llm_delta` | ✅ | `data`（另须检查 `partial`，见 §3.10） |
| `runtime.*`（三项） | ✅ | **`stats`**（不是 `data`） |
| `plugins` | ✅ | `names` / `count` |
| `streams.running` | ✅ | `count` |
| `streams.bound_chatters` | ✅ | `entries` / `count` / `semantic` |
| `streams.known_streams` | ✅ | `count` / `scope` |
| `events` | ✅ | `data` |
| `logs` | ✅ | `data` |
| `instance` / `compliance` | ❌ 无信封，**恒可用** | 顶层即数据 |

### 3.1.1 数值字段可能为 `null`

`float` 字段可能为 `null`，语义是"未知或超出可表示范围"。

原因：JSON 规范（RFC 8259）**不允许** `NaN` / `Infinity`。
`/telemetry` 命令输出先把非有限数编码为 `null`；本地 HTTP 端点没有统一清洗，
返回对象仍可能含非有限数，框架序列化或严格解析器可能拒绝它。调用方还须处理非 2xx。
v2 使用另一套严格协议：不允许浮点，成本和安全快照中的非负有限小数编码为规范十进制字符串，
无法安全表达的快照值置 null；不能将 wire 字段类型直接套用到本地快照。

> ⚠️ **接收端必须判空**：Go 的 `float64` 会把 `null` **静默变成 0**，
> 而 C#/Rust 的非空字段会直接抛异常。

### 3.1.2 `available: true` 不代表数据非空

`{"available": true, "count": 0, "names": []}` 是合法的「确实没有」，
要与 `available: false`（"不可用"）区分开。

### 3.1.3 `reason` 是安全公开标识

`reason` 可能出现在本地 API、命令与聊天记录中，因此不包含原始异常文案。
v2 安全快照进一步把保留的 reason 规范为 `source_unavailable`，不直接发送本地信封。原始文案（如
`unable to open database file: C:\Users\<用户名>\data.db`）可能泄漏
本机账号与目录结构。

| 场景 | `reason` 形如 |
|---|---|
| 超时 | `"timeout after 5.0s"` |
| 取数抛异常 | `"OperationalError"`（**仅异常类型名**） |
| 白名单投影抛异常 | `"projection failed"` |
| `runtime.*` 不可用 | `"unavailable"` |

`reason` 不保证是异常类型名：超时、禁用、源重置等会使用固定短字符串
（如 `timeout after 5.0s`、`source_reset`），只有异常分支才用类型名。
无论哪种形态都**不含异常原文**。

> 详细错误（含异常原文）只写入**本地日志**，不随报文出境。
> 排障时请看 Bot 日志中 `遥测采集失败:` 开头的行。

### 3.2 `instance`（进程信息）

无信封，始终可用。

| 字段 | 类型 | 说明 |
|---|---|---|
| `python_version` | str | 如 `3.11.14` |
| `platform` | str | `platform.platform()`，**不含主机名** |
| `python_executable_name` | str | 仅文件名（如 `python.exe`） |

> 刻意**不输出**解释器绝对路径与 `pid`：绝对路径在典型部署下形如
> `C:\Users\<真实用户名>\...`，会随每次采集与外发泄漏本机账号信息。

### 3.3 `llm`（LLM 请求统计）

```json
{
  "summary":  { "available": true, "data": { ...见 3.3.1... } },
  "by_model": { "available": true, "data": [ ... ] },
  "by_request_name": { "available": true, "data": [ ... ] },
  "by_stream":       { "available": true, "data": [ ... ] },
  "cache_hit_rate":  { "available": true, "data": { ... } },
  "recent": { "enabled": false, "reason": "recent_limit=0" }
}
```

#### 3.3.1 `llm.summary.data`

原样透传框架 `LLMStatsCollector.get_summary()`，是**滑动窗口值**：
相邻报文的窗口重叠，不能累加；窗口差分也不是新增消耗。区间统计请看 §3.10。

| 字段 | 类型 | 说明 |
|---|---|---|
| `window_hours` | float | 统计窗口小时数，可为小数（如 `0.5`） |
| `total_requests` | int | 窗口内总请求数 |
| `success_count` / `error_count` | int | 成功 / 失败数 |
| `success_rate` | float | 成功率，`0.0`–`1.0` |
| `total_prompt_tokens` / `total_completion_tokens` / `total_tokens` | int | token 统计 |
| `total_cache_hit_tokens` / `total_cache_miss_tokens` | int | 缓存命中/未命中 token |
| `cache_hit_rate` | float | 缓存命中率，`0.0`–`1.0` |
| `total_cost` | float | 总成本，保留 6 位小数 |
| `avg_latency` | float | 平均延迟（秒），保留 4 位小数 |

#### 3.3.2 `llm.by_model.data[]`

| 字段 | 说明 |
|---|---|
| `total_requests` / `success_count` / `error_count` | 计数 |
| `total_prompt_tokens` / `total_completion_tokens` / `total_tokens` | token |
| `total_cache_hit_tokens` | 缓存命中 token |
| `total_cost` / `avg_latency` | 成本与延迟 |
| `model_name` / `model_identifier` | 原始模型名称 / 模型 ID，按源值输出 |
| `api_provider` | 本地字段，实际为 base URL，按源值输出；不是安全供应商别名 `provider_id` |

本地字段不做额外哈希；聊天 `stream_id` 沿用框架哈希值。模型/请求名分组、
`api_provider` 与聊天流 ID 不进入 v2 安全快照。v2 明细保留真实模型身份，但不带 provider URL，
缺少可信供应商别名时 `provider_id=null`。传输 `stream_id` 另为持久 UUID，不是聊天流 ID。

#### 3.3.3 `llm.by_request_name.data[]`

除计数/token/成本外，含 `request_name`。该字段作为请求来源标签，不做哈希或分段替换；
包括冒号、外部变体及框架追加的后缀；本地快照保留完整源值。
v2 明细中的同名字段将 ASCII 控制字符转义为字面 `\uXXXX`，转义后最多 256 字符，
不拆开一个转义单元。不要在请求标签中放入凭据或其他不应发送的数据。

#### 3.3.4 `llm.by_stream.data[]`

含框架源头已哈希且客户端原样透传的 `stream_id`、`total_requests`、token 统计、
`total_cache_hit` / `total_cache_miss`、`cache_hit_rate`、`total_cost`。

> 该段由框架 SQL 直接返回，**无行数上限**；聊天流数量极大时单条快照会变大。

#### 3.3.5 `llm.cache_hit_rate.data`

`{ "cache_hit_rate": float, "total_cache_hit": int, "total_cache_miss": int }`

#### 3.3.6 `llm.recent`

默认**关闭**（`recent_limit = 0`）：

```json
{ "enabled": false, "reason": "recent_limit=0" }
```

开启后（`recent_limit` 范围 `0`–`200`）有**三种**形态：

**① 成功**

```json
{
  "enabled": true,
  "available": true,
  "count": 5,
  "requests": [
    {
      "timestamp": 1763234500.0,
      "prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150,
      "cache_hit_tokens": 30, "cache_miss_tokens": 70,
      "cost": 0.0012, "latency": 1.5, "success": true,
      "stream_id": "h_a1b2c3d4e5f6a7b8",
      "request_name": "sub_agent:alice:context_compression",
      "model_name": "Model-X", "model_identifier": "vendor:model-x",
      "api_provider": "https://provider.example/v1"
    }
  ]
}
```

**② 取数失败**（框架未初始化 / 超时）

```json
{ "enabled": true, "available": false, "reason": "timeout after 5.0s" }
```

**③ 投影失败**（行形状异常导致白名单投影抛错）

```json
{ "enabled": true, "available": false, "reason": "projection failed" }
```

后两种都只影响明细段，其余段照常产出。

**白名单机制**：框架的 `get_recent_llm_requests()` 底层是 `SELECT *`，
字段随 schema 演进漂移。插件采用**显式白名单**——只保留上表列出的字段，
任何未列入的列（含未来新增的 `error_type` / `prompt` 等）**一律丢弃**。

### 3.4 `runtime`（运行状态，来自不合规引用）

```json
{
  "runtime.watchdog":            { "available": true, "stats": { ... } },
  "runtime.task_manager":        { "available": false, "reason": "unavailable" },
  "runtime.stream_loop_manager": { "available": true, "stats": { ... } }
}
```

> ⚠️ 注意此处是 `{"available", "stats"}` 而非 `{"available", "data"}`——
> 与 §3.1 的通用信封不同，字段名为 `stats`。

三段均来自已登记的不合规引用（见 `/compliance`），框架补齐 API 后应归零。

### 3.5 `plugins`

```json
{ "available": true, "count": 42, "names": ["a", "b", ...] }
```

已加载插件清单。属部署指纹（非用户 PII），但会暴露安装了哪些第三方插件。

### 3.6 `streams`（聊天流）

```json
{
  "running": { "available": true, "count": 2 },
  "bound_chatters": {
    "available": true,
    "count": 137,
    "semantic": "ever_bound_not_currently_active",
    "entries": [
      { "stream_id": "h_a1b2c3d4e5f6a7b8", "chatter_class": "DefaultChatter" }
    ]
  },
  "known_streams": {
    "available": true,
    "count": 137,
    "scope": "in_memory_this_process"
  }
}
```

**⚠️ 三个计数语义完全不同，不可混用：**

| 字段 | 语义 | 增减 | 用途 |
|---|---|---|---|
| `running.count` | **当前持有驱动循环的流数** | 可增可减 | **判断活跃度看这个** |
| `bound_chatters.count` | 本进程**曾创建过** chatter 的流全集 | 只增不减 | 历史触达面 |
| `known_streams.count` | 本进程内存流表大小 | 随加载变化 | 本次进程已加载的流 |

- `running.count` 来自 `stream_loop_manager`：`start_stream_loop` 时 +1、
  `stop_stream_loop` 时 -1，是**唯一反映"此刻有多少会话在处理"**的指标。
- `bound_chatters` 来自框架 `get_active_chatters()`。它名为 "active"，
  但框架生产代码中**没有任何注销路径**（`chatter_manager.unregister_active_chatter`
  仅由 `chat_api` 转发层与测试调用），所以该计数**只增不减**。
  一个跑过 500 个群但此刻无人说话的 Bot，其 `bound_chatters.count` 仍是 500
  ——**把它当活跃度会导致持续误判**。该段带
  `"semantic": "ever_bound_not_currently_active"` 标记，接收方可据此拒绝误用。
- `known_streams` 是**内存流表**而非数据库全量，重启后归零；
  `scope: "in_memory_this_process"` 已显式标注这一口径。
- `entries[].chatter_class` 仅暴露类名，不序列化 chatter 实例内部状态。

### 3.7 `events`

```json
{ "available": true, "data": { "ON_STOP": 3, "BEFORE_LLM_REQUEST": 128 } }
```

事件总线计数，键为 `EventType` 名称。

### 3.8 `logs`（客户端 error / warning 日志计数）

```json
{
  "available": true,
  "data": {
    "counter_epoch": "550e8400-e29b-41d4-a716-446655440000",
    "counter_started_at": 1763234000.0,
    "error": 12,
    "warning": 48,
    "critical": 1,
    "total": 381,
    "last_event_at": 1763234560.12,
    "by_level": { "ERROR": 12, "WARNING": 48, "CRITICAL": 1, "INFO": 320 },
    "other_levels": 0,
    "bad_timestamps": 0,
    "semantic": "cumulative_since_plugin_load",
    "scope": "this_process"
  }
}
```

| 字段 | 类型 | 说明 |
|---|---|---|
| `error` | int | `ERROR` 级别日志累计条数 |
| `warning` | int | `WARNING` 级别日志累计条数 |
| `critical` | int | `CRITICAL` 级别日志累计条数 |
| `total` | int | 所有级别日志累计条数（含 INFO/DEBUG） |
| `last_event_at` | float \| null | 最后一条有效日志时间戳（Unix 秒）；尚无有效时间戳为 `null` |
| `counter_epoch`（可选） | str | 计数生命周期 UUID；构造或显式 reset 时轮换，不等于投递 stream_id |
| `counter_started_at`（可选） | float | 本地计数周期开始的 Unix 秒；v2 编码为规范十进制秒字符串，并与 counter_epoch 成对提供 |
| `by_level` | obj | 按级别分桶的计数。普通级别最多 32 个；关键级别（ERROR/WARNING/CRITICAL）**恒在**（即使为 0）且不占配额，故 `by_level["ERROR"]` 与顶层 `error` **恒等** |
| `other_levels` | int | 级别名不合规或超出 32 个配额而被归并的条数 |
| `bad_timestamps` | int | 时间戳**存在但无法解析**（或非有限值 NaN/Inf）的条数 |
| `semantic` | str | 固定 `"cumulative_since_plugin_load"`，标注计数口径 |
| `scope` | str | 固定 `"this_process"`，标注作用域 |

> ⚠️ **口径：累计值，不是瞬时值，也不是"当前未解决的数量"。**
> 它统计当前计数周期（插件加载或显式 reset 后）已观测到多少条 error/warning 日志，
> 在同一 epoch 内只增不减。它衡量"历史上出现过多少问题"，**不代表**此刻还有多少问题未解决。

> ⚠️ **不能把跨报文差分直接当成区间真实新增总数。**
> Omphalos 以同一 `counter_epoch` 而非传输 `stream_id` 分组，对已去重、按时间排序、
> 有基线且未回落的累计值计算**已观测增量**，同时保留累计显示。
> epoch 缺失、变化、缺基线或重载间未观测尾部须保留 partial，不能跨周期直接相减。
> epoch 只标识计数生命周期，不证明订阅连续或采集完整；可靠重试只保护已冻结快照，
> 无法恢复未采集日志。不能声称日志零丢失或精确全量，见 [接收指南 §1.3](RECEIVER_GUIDE.md#13-固定观察窗与计量事实)。

> ⚠️ **与日志级别设置无关。**
> 内核 logger 的事件广播**不受日志级别过滤**——即使全局日志级别设为
> `ERROR`，`INFO`/`DEBUG` 记录同样会被广播。本段在订阅回调内自行按
> level 过滤，因此统计结果反映的是进程**真实产生**的 error/warning 条数，
> 而非"被打印出来的条数"。

> ⚠️ **不包含日志内容。**
> 本段只有条数，**不含**任何日志消息文本、logger 名或元数据。
> 日志内容可能含用户数据与本机路径，不随报文出境。

> **本地分桶与 v2 外发不同。** 下述最多 32 个普通级别的规则适用于本地快照。
> v2 `logs.data.by_level` 只允许 `TRACE` / `DEBUG` / `INFO` / `SUCCESS` /
> `WARNING` / `ERROR` / `CRITICAL` 七个固定键；其他级别只将数量归并到
> `other_levels`，不外传原始级别名。缺键不补零，非法计数或归并溢出保留为 null。

> 🔒 **`by_level` 的键经过治理。**
> `level` 字段来自日志调用方，是**外部可控**的字符串。插件只把
> 「长度 ≤ 32 且只含字母/数字/下划线/连字符」的级别名放进 `by_level`；
> 其余（过长、含 `<`/`>` 等字符）一律计入 `other_levels`，
> **原始字符串不会出现在报文里**。这既防止注入面进入下游渲染，
> 也防止攻击者用无限多不同 level 撑大报文与内存。

> 🔒 **`by_level` 的普通级别数有上限（32 个）。**
> 仅靠字符白名单挡不住高基数攻击——`LVL0`/`LVL1`/... 全是合法字符，
> 实测 5000 个不同 level 就能把 `by_level` 撑到 ~69 KB。故普通级别
> 最多保留 32 个，超出部分计入 `other_levels`。

> 🔒 **关键级别永远在 `by_level` 里，且不占用普通级别的容量配额。**
> `ERROR` / `WARNING` / `CRITICAL` 独立计数、且不与伪造 level 竞争
> 那 32 个名额——否则攻击者只要用 32 个伪造 level 占满配额，就能让
> 真实错误从 `by_level` 里消失，造成同一份报文内部两个口径互相矛盾
> （顶层 `error` 有值但 `by_level["ERROR"]` 缺失）。
> 因此 `by_level["ERROR"]` 与顶层 `error` **恒等**。

> 🔄 **订阅失效会自动重建（自检投递，非全局计数判定）。**
> 框架的 `build_subscription_map()` 会清空所有临时事件订阅。
> 若第三方插件调用了它，本插件的订阅会被静默清空（此后计数恒为 0，
> 而界面看起来正常）。插件在**每次采集前**投递一条**哨兵**事件，
> 确认自己的回调确实被调用；未被调用即判定失效并重建，
> 且**保留**已有计数——订阅被清空不代表此前的日志没发生过。

> ℹ️ **`total` 不等于 `error + warning + critical`。**
> `total` 含 INFO/DEBUG 等全部级别；接收方**不可**用它代替错误总数。

> ℹ️ **`last_event_at` 为 `null` 有三种原因**：
> 从未产生过日志、日志时间戳无法解析、或时间戳是非有限值（NaN/Inf）。
> 它**不**表示"最近没有错误"。
> 它的准确含义是"最后一条**时间戳有效**的日志的时刻"——无效时间戳会被
> 跳过并计入 `bad_timestamps`，不会覆盖已有的有效值。

配置项 `collector.collect_log_counts`（默认 `true`）可关闭该段；
关闭或订阅无法建立时，本段为 `{"available": false, "reason": "..."}`。

### 3.9 `compliance`

结构同 §2.6，另含 `runtime_availability`：

```json
"compliance": {
  "count": 9,
  "policy": "...",
  "references": [ ... ],
  "runtime_availability": [
    { "key": "runtime.watchdog", "available": true },
    { "key": "runtime.task_manager", "available": false }
  ]
}
```

### 3.10 `llm_delta`（显式区间增量）

**本节仅描述本地观测**：默认由 `collector.collect_llm_delta = true` 开启，
与 `llm` 的滑动窗口统计并存；即使启用 v2，本地开关也仍生效。
本段不进入 wire、不参与远端用量。v2 明细由独立读取器进入持久批次，
其首次源基线不回补历史，不能套用本地 delta 的首次回扫规则。
以下是一次**正常采集**的结构示例；`summary`、`by_model` 与 `by_request_name`
在 `data` 内直接存值，**没有各自的 `available` 信封**：

```json
{
  "available": true,
  "data": {
    "window_start": 1763234507.89,
    "window_end": 1763234567.89,
    "partial": false,
    "summary": {
      "total_requests": 2,
      "success_count": 2,
      "error_count": 0,
      "success_rate": 1.0,
      "total_prompt_tokens": 100,
      "total_completion_tokens": 50,
      "total_tokens": 150,
      "total_cache_hit_tokens": 30,
      "total_cache_miss_tokens": 70,
      "cache_hit_rate": 0.3,
      "total_cost": 0.0012,
      "avg_latency": 1.5
    },
    "by_model": [],
    "by_request_name": []
  }
}
```

| 字段 | 类型 | 含义 |
|---|---|---|
| `window_start` / `window_end` | float | **观测区间**边界，Unix 秒，表达 `(start, end]`；不是请求 timestamp 筛选范围 |
| `semantic` | str | 当前为 `committed_records_since_observation`：按已提交记录 ID 水位计量，迟到记录归下一次观测 |
| `partial` | bool | `true` 表示初次/重载回扫或其他不能作为正常增量的区间，不能并入精确净消耗 |
| `summary` | obj | 与 `llm.summary.data` 同名的请求、成功/失败、token、缓存、成本、比率和延迟字段；**没有 `window_hours`** |
| `by_model` | array | 按模型聚合，单次采集最多 20 行；请求计数叫 `total_requests`，含 token、缓存命中/未命中 token、成本与 `avg_latency` |
| `by_request_name` | array | 按请求名聚合，单次采集最多 20 行；请求计数叫 **`request_count`**，平均延迟叫 **`average_latency`**，并含 token、缓存、成本、成功/失败与请求时间等字段 |
| `by_model_truncated` / `by_request_name_truncated` | bool | 对应维度超限时清空分组并标 true，不能把空数组当零用量；仅限本地段 |

`by_model` 与 `by_request_name` 中的 `model_name` / `model_identifier` 及其集合始终保留原值；
本地 `api_provider` / `base_urls` 实际是 URL，沿用 §3.3.2 的访问保护边界，不进入 v2。
`by_request_name.request_name` 仍沿用 §3.3.3。分组行有数量上限；空数组也可能是归因维度截断，
**不能把分组行之和当作全量 summary，或把空数组当成区间零请求**。

**区间与求和规则**：

- 首次加载与热重载没有上次采集边界，会回扫框架窗口（默认 5 小时，
  随框架 `window_hours` 配置），标记 `partial=true`。这只用于原始可见性，
  **不是精确区间净消耗，不能与正常段相加**。核心 `window_hours=0` 时按不限窗口读取仍留存的历史，
  `window_start=0` 仅标记该 partial 基线，不代表自 Unix 纪元以来的数据完整；后续仍按新提交 ID 计量。
  数据库对象更换或 ID 上界倒退时重新建立 partial 基线。
- 后续按已提交 ID 而非请求时间取数；每批固定上界、每页最多 1000 条，三维统计来自同一批记录。
  迟到提交属于下一次观测；查询失败、取消或时钟未前进不会推进水位。
  未读 ID 已被清理时输出 partial，不把缺口伪装成完整零用量。
- `partial=false` 的计数、token、成本，可在**同一 client 去重、验证边界无重叠及
  覆盖范围**之后相加；缺失区间须保留缺口，不能补零或声称整段完整。
  成功率、缓存率、平均延迟**不可直接相加**，应由相应计数加权或重算。
- `/snapshot`、`/history` 保存的是本地采集快照；delta 水位仅在内存中，历史容量有限。
  采集失败、停机、重载或历史淘汰会留下观测缺口，不提供可靠计费或精确账单保证。
  本地 delta 不合并为远端待发内容；不要把它与 v2 request_records 或 aggregate_rows 相加。

关闭时返回 `{"available": false, "reason": "delta collection disabled"}`；
统计未启用、取数失败或超时同样返回不可用信封，而不是伪造全零增量。
远端 v2 的独立计量与 ACK 规则见 [接收指南 §1.3–1.6](RECEIVER_GUIDE.md#13-固定观察窗与计量事实)。

## 4. 身份字段传递

本地快照保留 `model_name`、`model_identifier`、`request_name` 与 provider URL 源值；
聊天 `stream_id` 沿用框架哈希。保护本地 API，不要把完整本地快照当作 v2 payload。
v2 保留真实模型身份与经控制字符转义/限长的请求名，不发送 provider URL、聊天流 ID 或正文；
传输 `stream_id` 为独立 UUID。精确组件 `origin_*` 无可信来源时为 null/unknown，不从请求名推断。

## 5. 异常与排查

### 5.1 排查决策树

| 现象 | 排查 |
|---|---|
| 404 | `http_server.enabled=false` 或前缀不对；检查启动日志打印的 `http_prefix` |
| 401/403 | 未带 `X-API-Key`，或核心未配 `api_keys` 而插件开了 `require_auth` |
| 200 但 `snapshot: null` | 尚未完成首次采集；检查 `collector.interval_seconds` 是否为 0（0 = 禁用定时采集） |
| 某段 `available: false` | 看该段 `reason`；多为对应框架 API 未初始化或超时 |
| `delivery.transport.paused: true` | 检查凭据拒绝或 fencing；`retry-delivery` 仅重试当前凭据，不解除 HELD/fence |
| `delivery.delivery.held_batches > 0` / `source_state=reset_required` | 保留 Spool 与原始证据，人工核查冲突/源重建；不能删库跳过 |
| `scheduler_running: false` | 周期为 0 或 v2 接管采集时属预期；v2 请查 delivery.tasks/source_state |
| 响应体巨大 | 调小 `history_size`；`/history` 无分页 |

### 5.2 日志对照

插件日志前缀 `telemetry_exporter`，子模块：

| 前缀 | 关注点 |
|---|---|
| `telemetry_exporter.collector` | 单个数据源超时/失败/脱敏降级 |
| `telemetry_exporter.scheduler` | 调度循环死亡（`FATAL ... 调度循环将退出`） |
| `telemetry_exporter.router` | 鉴权状态与路由挂载 |
| `telemetry_exporter`（插件级） | 加载/卸载、就绪横幅 |

v2 错误以 `/status` 的 `delivery.last_error`、`transport` 和 `heartbeat` 安全短 code 排查。

> **对外诊断字段已限制**：delivery 状态不含端点 URL、凭据或 HTTP 响应正文；
> 本地快照 `reason` 不含原始异常。
> 但**本地采集日志仍可能保留异常原文**（含本机路径），
> 长期留存或转交前须按机密日志处理。

## 6. 调用示例

### 6.1 curl

```bash
# 免鉴权探针
curl -s http://127.0.0.1:8000/telemetry/health

# 需鉴权（若已配置 api_keys）
curl -s -H "X-API-Key: your-key" http://127.0.0.1:8000/telemetry/snapshot

# 触发采集（勿高频轮询）
curl -s -H "X-API-Key: your-key" http://127.0.0.1:8000/telemetry/collect
```

### 6.2 Python

```python
import httpx

BASE = "http://127.0.0.1:8000/telemetry"
HEADERS = {"X-API-Key": "your-key"}  # 未配 api_keys 时可省略

def get(path: str, **kw):
    r = httpx.get(f"{BASE}{path}", headers=HEADERS, timeout=10.0, **kw)
    r.raise_for_status()
    return r.json()

# 轮询快照（推荐：纯读，不产生 DB 负载）
resp = get("/snapshot")
if not resp.get("configured", True):
    raise RuntimeError(f"插件配置未就绪: {resp.get('reason')}")

snap = resp.get("snapshot")
if snap is None:
    print("尚未完成首次采集")
else:
    # v2 源重置后只有 runtime/llm 两个键，逐段用 get 取
    summary = (snap.get("llm") or {}).get("summary") or {}
    if summary.get("available"):
        d = summary["data"]
        print(f"token={d['total_tokens']} 缓存命中={d['cache_hit_rate']:.1%}")
    else:
        print(f"LLM 统计不可用: {summary.get('reason')}")

    # 逐段处理，不要假设段或 data 一定存在
    for seg in ("by_model", "by_request_name", "by_stream"):
        node = (snap.get("llm") or {}).get(seg) or {}
        if not node.get("available"):
            print(f"{seg} 降级: {node.get('reason')}")

    running = (snap.get("streams") or {}).get("running") or {}
    print(f"活跃聊天流: {running['count'] if running.get('available') else '不可用'}")
```

### 6.3 前端轮询建议

- 优先 `/health`（免鉴权、响应最小）做存活探测；
- 数据用 `/snapshot` 轮询，**不要**用 `/collect`；
- 建议间隔 ≥ `collector.interval_seconds`，因为快照本身按该周期更新；
- 处理 `snapshot: null`（等待中）与各段 `available: false`（降级）两种状态。

## 7. 兼容性

### 7.1 协议版本与插件版本分开

| 版本号 | 当前位置与值 | 覆盖范围 |
|---|---|---|
| `schema_version` | 本地快照，**`1.1.0`** | 本地运维数据段，含可选 recent 与本地 llm_delta |
| `protocol` | v2 content/注册，**`telemetry-batch/2`** | 固定窗口、完整已观察记录、stored ACK、独立心跳 |
| 插件版本 | `manifest.json`，**`1.0.0`** | 插件发布版本，不是 wire schema |
| 最低核心版本 | manifest 的 `min_core_version`，**`1.0.0`** | 核心兼容下限，不是 wire schema |

本地快照仍供运维使用，但不再有旧快照外发信封。远端只接受 v2 的严格字段白名单、
canonical 编码与匹配的整批 HTTP 200/201 stored/already_stored 回执；普通 2xx 不是 ACK。
接收端旧 `POST /ingest` 返回 410，`GET /ingest/health` 仅显示 disabled。
既有前端 `/api/*` 改由 v2 正式投影供数，不混旧表、不自动删现有 DB；
公开 recent 查询返回 `admin_auth_required`，逐请求明细保留管理员鉴权入口。
详见 [接收指南 §1.8](RECEIVER_GUIDE.md#18-受权管理查询与告警)。

### 7.2 稳定契约

`schema_version` 当前为 `"1.1.0"`。新增字段不改变既有字段语义；
破坏性变更（删除字段、改变语义）须提升主版本号。

正常情况下顶层 12 个键见 §3（v2 源重置后的精简快照例外）；
`llm` 的聚合段遵循 §3.1 信封，`recent` 是例外；
`runtime.*` 的三段遵循 §3.4 的独立信封；
`logs` 为进程内已观测累计值（§3.8）；`llm_delta` 为有 partial 标记的区间值（§3.10）。
这三种计数不能互相替代，尤其不能将窗口值或 partial 回扫并入增量净消耗。

> ⚠️ 框架侧 `PLUGIN_API_VERSIONS` 的校验规则是**主版本相同即通过**，
> 次版本升级（1.x → 1.y）不会拒绝插件。因此框架在次版本内若变更
> `llm_api` 返回结构，插件会运行期降级而非加载失败——表现为某些段
> `available: false`。最脆弱的是 `get_llm_stats_by_stream()` 的行结构
> 与 `get_recent_llm_requests()` 的 `SELECT *` 字段集。

## 8. Service 与命令调用边界

完整 Service 签名：`telemetry_exporter:service:telemetry`。实例只做无状态转发，
每次获取 Service 不代表获得一份新 Hub；本地快照/历史在内存，可靠队列另在 Spool 持久化。

| 异步方法 | 返回与副作用 |
|---|---|
| `get_snapshot()` | 最近本地快照或 None；未配置也返回 None；不采集，不读取可靠批次明细 |
| `collect()` | single-flight 采集本地快照；未配置时抛 RuntimeError；v2 运行时同时等待可靠源观察，不强制封窗或立即上传 |
| `get_status()` | 未配置返回 `{configured:false}`；已配置含 configured/scheduler/registry/delivery/http_prefix，无 exporter；v2 状态见 §2.5.1 |

`/telemetry`、`/telemetry collect`、`/telemetry compliance`、`/telemetry retry-delivery`、`/telemetry recover-held [limit]`
均需 OPERATOR。retry-delivery 只允许重试当前已加载凭据；不解 HELD/注册冲突/fencing，
不重新读取新 key，也不保证已经恢复发送。Service 没有公开的 `resume_credentials()` 或逐请求分页方法。
逐请求查询属于接收端管理员鉴权 API，见 [接收指南 §1.8](RECEIVER_GUIDE.md#18-受权管理查询与告警)。
