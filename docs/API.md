# HTTP API 开发文档（telemetry_exporter）

本文档面向**调用方**（前端轮询、外部采集器、运维脚本），描述插件对外暴露的
本地 HTTP 接口。所有字段与约束均以源码为准，未做推测。

本文的快照结构继续使用 `schema_version="1.1.0"`；`delivery.mode="reliable_v2"`
的外发协议另为 `telemetry-batch/2`，接收端契约见 [`RECEIVER_GUIDE.md` §12](RECEIVER_GUIDE.md#12-可靠模式telemetry-batch2)。
新增模式不会把本地 `/snapshot` / `/history` 变为可靠批次或逐请求查询接口。
可靠模式仍需双端验收；本文不声明已完成部署或验收。

> 与 `README.md` 的分工：README 面向「装什么、怎么配、有什么限制」；
> 本文面向「怎么调、返回什么、字段什么意思、异常怎么办」。

## 1. 通用约定

### 1.1 基础信息

| 项 | 值 |
|---|---|
| 协议 | HTTP/1.1（由框架的 FastAPI 应用承载） |
| 方法 | 全部为 `GET`（全部只读，无副作用之外的写操作） |
| 挂载前缀 | `http_server.prefix`，默认 `/telemetry` |
| 监听地址 | 框架 `core.toml` 的 `[http_router] host`，默认 `127.0.0.1` |
| Content-Type | `application/json` |
| 字符编码 | UTF-8 |

实际 URL = `http://<host>:<port><prefix><endpoint>`。
`prefix` 在插件加载时规范化：自动补前导 `/`、去掉尾部 `/`、空值回落 `/telemetry`。

### 1.2 端点一览

| 端点 | 作用 | 鉴权 |
|---|---|---|
| `GET <prefix>/snapshot` | 最近一次遥测快照 | 有 |
| `GET <prefix>/collect` | 触发一次实时采集并返回 | 有 |
| `GET <prefix>/history` | 保留的历史快照 | 有 |
| `GET <prefix>/compliance` | 不合规引用清单 | 有 |
| `GET <prefix>/status` | 详细运行状态 | 有 |
| `GET <prefix>/health` | 最小存活探针 | **无** |

### 1.3 鉴权

除 `/health` 外的端点均挂载框架的 `src.core.utils.security.VerifiedDep`
（即 `Depends(get_api_key)`），要求请求头携带：

```
X-API-Key: <你的密钥>
```

Header 名由框架 `security/__init__.py` 的 `_API_KEY_HEADER_NAME` 决定。

**关键行为**：当核心配置 `config/core.toml` 的 `[http_router].api_keys`
为**空列表**时，框架的 `_validate_api_key` 会**拒绝所有请求**并返回 **401**
（日志提示「服务未配置 API 密钥」）。提供了密钥但不在列表中则返回 **403**。

因此本插件的挂载策略是：

| 条件 | 是否挂载鉴权 | 结果 |
|---|---|---|
| 核心已配 `api_keys` | 是 | 需带 `X-API-Key` |
| 核心未配 + 插件 `require_auth = true` | 是 | **全部 401**（fail-closed，有意为之） |
| 核心未配 + 插件 `require_auth = false`（默认） | 否 | 无需密钥；启动日志告警 |

> 配置 `require_auth = true` 前必须先在 `core.toml` 配好 `api_keys`，
> 否则端点会完全不可用。这是刻意的设计：宁可不服务，也不裸奔。

### 1.4 CORS

`http_server.cors_origins` 为空列表（默认）→ **不挂载 CORS 中间件**，
浏览器跨域请求会被同源策略阻止。非空时仅放通白名单内的 origin。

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
| `401` | 未授权 | 未提供 `X-API-Key`；或核心 `api_keys` 为空时全部请求 |
| `403` | 禁止 | 提供了 `X-API-Key` 但不在核心的 `api_keys` 列表中 |
| `404` | 端点被关闭 | `http_server.enabled = false`（且 Hub 已配置），或前缀不匹配 |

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

免鉴权存活探针。**刻意最小化**——不含外发器信息、不含任何错误文案，
避免向可能对外可达的探针泄漏内网端点地址。

**请求**：无参数。

**响应 200**

```json
{
  "ok": true,
  "configured": true,
  "scheduler_running": true,
  "scheduler_enabled": true,
  "scheduler_last_tick_at": 1763234567.89,
  "scheduler_last_tick_age_seconds": 12.4,
  "scheduler_stale": false,
  "scheduler_dead": false,
  "snapshot_available": true
}
```

| 字段 | 类型 | 说明 |
|---|---|---|
| `ok` | bool | **心跳判定结果**：停滞或已死亡时为 `false`，否则 `true` |
| `configured` | bool | 插件配置是否就绪；`false` 时其余字段不存在 |
| `scheduler_running` | bool | 定时采集循环当前是否在运行 |
| `scheduler_enabled` | bool | 是否配置了定时采集（`collector.interval_seconds > 0`） |
| `scheduler_last_tick_at` | float \| null | 最近一次采集尝试的 Unix 时间戳；从未采集为 `null` |
| `scheduler_last_tick_age_seconds` | float \| null | 距上次采集的秒数；从未采集为 `null` |
| `scheduler_stale` | bool | **曾经采集过、但已长期无更新**（疑似 DB 卡死） |
| `scheduler_dead` | bool | **曾经采集过、但循环已退出**（如致命异常） |
| `snapshot_available` | bool | 是否已有至少一份快照 |

**判定规则**

```
enabled = collector.interval_seconds > 0
age     = now - scheduler_last_tick_at        # ���从采集时为 null

scheduler_stale = enabled and age is not None and age > 2 × interval + 5
scheduler_dead  = enabled and age is not None and not scheduler_running
ok               = not (scheduler_stale or scheduler_dead)
```

| 组合 | 含义 |
|---|---|
| `enabled=false` | **正常**——`interval_seconds=0` 表示有意禁用定时采集 |
| `age=null` | 正常——插件刚加载，尚未完成首次采集 |
| `scheduler_dead=true` | 循环已退出；只证明历史上结束过采集尝试，**不代表成功** |
| `scheduler_stale=true` | 距上次采集尝试过久；只说明停滞，**不保证循环仍在运行**，可与 dead 同时成立 |

> 探针应直接读 `ok` / `scheduler_dead` / `scheduler_stale`，
> 不必自己算时间戳差值。

**未配置时**：

```json
{ "ok": true, "configured": false }
```

#### reliable_v2 的 `/health` 形状

上面的 scheduler 字段和判定仅适用于 legacy。可靠模式返回：

```json
{
  "ok": true,
  "configured": true,
  "delivery_mode": "reliable_v2",
  "runtime_running": true,
  "heartbeat_running": true,
  "snapshot_available": true
}
```

`delivery_mode` 标明模式；`runtime_running` 表示运行时未停止；`heartbeat_running`
仅表示本地心跳任务还在运行。`ok` 当前只检查运行时及 seal/upload 任务存活，
**不代表服务端确认 alive、凭据有效、已 stored/applied 或源数据完整**。
可靠模式未开启外发/未配 URL 时可以是 `configured=true` 但 `ok=false`。
完整诊断看 `/status` 的 `delivery`，不要从 legacy scheduler 状态推断 v2 健康度。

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

**触发一次实时采集**并返回结果。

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

详细运行状态。含外发器诊断信息。

> `/status` 与 `/health` 的鉴权策略**不同**：`/health` 始终免鉴权，
> `/status` 与其余敏感端点一样挂载鉴权依赖。未开启鉴权时二者都可匿名访问；
> 路径分离本身不构成安全边界。

**请求**：无参数。

**响应 200**

```json
{
  "scheduler": {
    "running": true,
    "interval": 60.0
  },
  "registry": { ...同 2.2... },
  "exporter": {
    "active": true,
    "paused": false,
    "endpoint_configured": true,
    "consecutive_failures": 0,
    "last_error": null,
    "last_success_at": 1763234500.1,
    "last_attempt_at": 1763234560.2,
    "next_allowed_at": 0.0,
    "interval_seconds": 300.0,
    "inflight": 0
  },
  "http_prefix": "/telemetry"
}
```

响应另含 `delivery`（legacy 为 `{"mode":"legacy"}`，可靠模式见 §2.5.1）。
可靠模式保留旧 `exporter` / `scheduler` 诊断对象，但它们不参与 v2 发送；
即使旧 `exporter.active` 为 true 也不能据此判定 v2 已发包。

**legacy exporter 字段语义**

| 字段 | 说明 |
|---|---|
| `active` | 同时满足 `exporter.enabled` 且 `endpoint` 非空 |
| `instance_id` | 本实例标识（外发报文的 `source.instance_id`）；默认随机值，重启即变 |
| `paused` | 熔断中。**不会自动恢复**，需 `/telemetry reset-exporter` 或重载插件 |
| `endpoint_configured` | bool | `endpoint` 是否非空（**不含地址本身**，避免泄漏内网端点） |
| `consecutive_failures` | 连续失败次数；成功即清零 |
| `last_success_at` | 最近一次**成功**外发的 Unix 时间戳；从未成功为 `null` |
| `last_error` | **已脱敏**的最近错误：只含异常类型、HTTP 状态码、`scheme://host/path`（去 userinfo 与 query） |
| `last_attempt_at` | 上次**发起**请求的时刻（失败也计数），用于观察节流 |
| `next_allowed_at` | 退避解除的时刻；`0.0` 表示当前无退避 |
| `interval_seconds` | 当前生效的外发节流周期（回显配置值） |
| `inflight` | 在途外发数，恒为 0 或 1 |

### 2.5.1 可靠模式的 `delivery` 状态

`GET /status`、`telemetry_exporter:service:telemetry` 的 `get_status()` 与 `/telemetry`
均带 `delivery` 字段。legacy 值为 `{"mode":"legacy"}`；可靠模式未启动时为
`{mode:"reliable_v2", running:false, state:"not_configured", attribution_status:"unknown", attribution_complete:false}`。
运行中结构如下（表中路径相对于顶层 `delivery`）：

| 字段 | 含义 |
|---|---|
| `mode` / `running` / `window_seconds` | `reliable_v2`、运行时未停止、固定 300s；running 不是上传成功 |
| `source_state` | `not_started` / `ready` / `partial` / `unavailable` / `reset_required`；ready 也不证明历史无遗漏 |
| `attribution_status` / `attribution_complete` | 当前固定 `unknown` / `false`，仅表示精确组件归属无可信源；不表示逐请求 `request_name` 缺失 |
| `last_error` | 安全短 code 或 null；不回显响应正文、URL 或秘密 |
| `settlement_pending` | 自有在途批次的本地 ACK/重试写回尚未完成；下次 tick 优先结算，不等重启才能恢复 |
| `tasks` | collect/seal/upload 各任务是否尚未结束；源采集周期为 0 时无 collect 任务 |
| `delivery` | Spool 安全缓存，见下表；状态调用不现场查 SQLite |
| `transport` | `registered`、`paused`、`pause_reason`、`last_error`；不含 owner/writer/凭据/地址 |
| `heartbeat` | `state`、`running`、`last_error`、`last_alive_at_ms`；不含 session/challenge |

因此 Spool 字段的完整路径是 **`delivery.delivery.*`**，不是把 Spool 字段摊平到外层。

| Spool 字段 | 含义 |
|---|---|
| `ready` | 已有源基线且没有源重置闩锁；不等于队列已确认 |
| `source_reset_required` | 持久的源重置暂停标记；禁止继续读取明细，旧批仍可发送，重启不会自动解除 |
| `window_seconds` / `next_seq` | 固定窗口秒数 / 下一个待封存序号 |
| `outbox_batches` / `outbox_bytes` | 未 ACK 批数与其冻结内容字节数；不等于磁盘总占用 |
| `oldest_unacked_at_ms` | 最旧未 ACK 批创建时间，Unix 毫秒或 null |
| `held_batches` / `inflight_batches` | 待人工核查批数 / 当前在途批数 |
| `last_observed_window_end` | 最近观察所在窗口的结束秒数或 null；不是完整覆盖承诺 |
| `applied_through_seq` | 最近有效整批回执携带的服务端应用水位，初始 -1；是缓存而非实时查询 |
| `logical_bytes` / `physical_bytes` | 逻辑占用 / 数据库及 WAL、SHM 的物理字节数 |
| `max_bytes` / `reserve_bytes` | 生效的总预算 / 回执回收保留预算 |
| `overcapacity` / `clock_regressed` | 容量背压 / 显著时钟倒退，需要告警与核查，不自动丢数据 |

心跳 `state` 可为 `not_started`、`registration_required`、`ready`、`alive`、
`reconnecting`、`paused`、`stopped`。`last_alive_at_ms` 来自最近确认的服务端时间；
本地历史值不会随超时自动变成当前 alive 证明，应结合服务端 120s TTL 状态。

**人工恢复边界**：OPERATOR 命令 `/telemetry reset-exporter` 在 v2 调用
`resume_credentials`，只允许重试当前已加载凭据；不读取新的配置文件、不强制立即发送、
不取消持久退避、不解除 HELD/注册冲突，尤其不能解除 `server_fenced`。
换 key 需重载；不得以自动换 writer、删除队列或重启抢占循环绕过围栏。
源 ID 倒退的 `reset_required` 也不会自动创建新 epoch。恢复成功返回值不是交付成功证明。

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
> 其余端点在未配置时返回 §1.6 的 `{configured: false, reason}` 信封。

**运维用途**：`count > 0` 说明插件仍含不合规引用。
框架补齐 `telemetry_api` 后，此处应归零——可用作补齐进度的检查点。

## 3. 快照数据结构

`snapshot` 是所有端点共用的核心结构。**正常情况下顶层有 12 个键**；调用方仍须容忍新增字段。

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

**`reason` 永远只含异常类型名**（如 `"TimeoutError"`、`"RuntimeError"`），
不含异常原文——原文可能内嵌本机绝对路径与用户名。完整原因请查本地日志。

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
**legacy 外发与 `/telemetry` 命令输出**会先把非有限数编码为 `null`，
以保证报文能被 Go / Java / C# / Rust 等严格解析器接受；
**本地 HTTP 端点没有这一层统一清洗**，返回对象仍可能含非有限数，
严格 JSON 解析器可能拒绝它。跨进程消费请优先读外发报文，或自行容错。

> ⚠️ **接收端必须判空**：Go 的 `float64` 会把 `null` **静默变成 0**，
> 而 C#/Rust 的非空字段会直接抛异常。

### 3.1.2 `available: true` 不代表数据非空

`{"available": true, "count": 0, "names": []}` 是合法的「确实没有」，
要与 `available: false`（"不可用"）区分开。

### 3.1.3 `reason` 是安全公开标识

`reason` **会随快照外发并出现在 `/status`、`/telemetry` 命令与聊天记录中**，
因此它**不包含原始异常文案**——原始文案（如
`unable to open database file: C:\Users\<用户名>\data.db`）可能泄漏
本机账号与目录结构。

| 场景 | `reason` 形如 |
|---|---|
| 超时 | `"timeout after 5.0s"` |
| 取数抛异常 | `"OperationalError"`（**仅异常类型名**） |
| 脱敏抛异常 | `"masking failed"` |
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
| `model_name` / `model_identifier` | 原始模型名称 / 模型 ID，始终明文 |
| `api_provider_hash`（默认）/ `api_provider`（显式开启） | 旧字段实际是 base URL，沿用 URL 脱敏设置；不等同于 `provider_id` |

`model_name` 与 `model_identifier` 始终按原字段和值输出，不受 `expose_model_identity`
或 `hash_identifiers` 控制；因此本地快照与 legacy 外发会直接暴露模型选型。

> ⚠️ 旧字段 `api_provider` 在框架侧实际存的是 **`base_url`**（见
> `src/kernel/llm/observation.py:181`），不是安全的供应商别名 `provider_id`。
> 默认 `expose_model_identity = false` 时，该 URL 从字段移除并替换为
> `api_provider_hash`；只有 `hash_identifiers = true`（默认）时它才是真哈希。
> 若关闭 `hash_identifiers`，`api_provider_hash` 键仍存在但值是明文。
> 开启 `expose_model_identity` 会直接暴露 URL，可能是内网反代地址
> （如 `http://192.168.1.50:8000/v1`）。可靠 v2 中没有可信供应商别名时 `provider_id` 为 null。

#### 3.3.3 `llm.by_request_name.data[]`

除计数/token/成本外，含 `request_name`。该字段**按下方策略脱敏**：

1. 先剥离末尾已知常量后缀 `context_compression`
   （来自 `src/core/utils/context_compression.py:194`，框架无条件追加）；
2. 若主体匹配「常量前缀 + 外部变体」形态（当前仅 `sub_agent`），
   保留前缀、哈希变体；
3. 整串匹配 `^[a-z][a-z0-9_]*$` 视为常量功能名，原样保留；
4. **其余一律整体哈希。**

例：`sub_agent:alice:context_compression` → `sub_agent:h_<hash>:context_compression`；
`booku_memory_embedding` → 原样保留；`a:b:c:d` → 整串哈希。

> 策略第 3 步的已知局限：`admin`、`root`、`password` 等纯小写单词会被
> 视为常量原样保留。**不要把用户输入直接配置成 request_name**。

#### 3.3.4 `llm.by_stream.data[]`

含 `stream_id`（已加盐哈希）、`total_requests`、token 统计、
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
      "request_name": "chat",
      "model_name": "Model-X", "model_identifier": "vendor:model-x",
      "api_provider_hash": "h_..."
    }
  ]
}
```

**② 取数失败**（框架未初始化 / 超时）

```json
{ "enabled": true, "available": false, "reason": "timeout after 5.0s" }
```

**③ 脱敏失败**（行形状异常导致白名单裁剪抛错）

```json
{ "enabled": true, "available": false, "reason": "masking failed" }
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
| `last_event_at` | float \| null | 最后一条日志的 Unix 时间戳；从未有日志时为 `null` |
| `by_level` | obj | 按级别分桶的计数。普通级别最多 32 个；关键级别（ERROR/WARNING/CRITICAL）**恒在**（即使为 0）且不占配额，故 `by_level["ERROR"]` 与顶层 `error` **恒等** |
| `other_levels` | int | 级别名不合规或超出 32 个配额而被归并的条数 |
| `bad_timestamps` | int | 时间戳**存在但无法解析**（或非有限值 NaN/Inf）的条数 |
| `semantic` | str | 固定 `"cumulative_since_plugin_load"`，标注计数口径 |
| `scope` | str | 固定 `"this_process"`，标注作用域 |

> ⚠️ **口径：累计值，不是瞬时值，也不是"当前未解决的数量"。**
> 它统计的是**自插件加载以来**产生过多少条 error/warning 日志，
> **只增不减**。它衡量"历史上出现过多少问题"，**不代表**此刻还有多少问题未解决。

> ⚠️ **不能把跨报文差分直接当成区间真实新增总数。**
> Omphalos 可在同一计数生命周期（epoch）内，对已去重、按时间排序、
> 有基线且未回落的累计值计算**已观测增量**，同时保留累计显示。
> 不能跨重启/重载直接相减；缺基线、漏报、订阅缺口可能低估所选区间。
> 插件没有提供可证明连续性的 epoch 字段；稳定 `instance_id` 也不证明未重启。
> 因此差分仅供观测，不能承诺区间真实总数。接收规则见 `RECEIVER_GUIDE.md` §2.4。

> ⚠️ **与日志级别设置无关。**
> 内核 logger 的事件广播**不受日志级别过滤**——即使全局日志级别设为
> `ERROR`，`INFO`/`DEBUG` 记录同样会被广播。本段在订阅回调内自行按
> level 过滤，因此统计结果反映的是进程**真实产生**的 error/warning 条数，
> 而非"被打印出来的条数"。

> ⚠️ **不包含日志内容。**
> 本段只有条数，**不含**任何日志消息文本、logger 名或元数据。
> 日志内容可能含用户数据与本机路径，不随报文出境。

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

**本节仅适用于 legacy**：默认由 `collector.collect_llm_delta = true` 开启，与 `llm` 的滑动窗口统计并存。
reliable_v2 不启用此采集器，本地 delta 段不可用；完整明细由独立源读取器进入持久批次，
不能套用下文的首次回扫或失败不重放规则。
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
| `by_model_truncated` / `by_request_name_truncated` | bool（可选） | 对应分组被截断或无法完整提供；wire 聚合可省略该维度，不能把空数组当零用量 |

`by_model` 与 `by_request_name` 中的 `model_name` / `model_identifier` 及其集合始终保留原值；
旧 `api_provider` / `base_urls` 实际是 URL，沿用 §3.3.2 的 URL 保护规则。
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
- 本地 `/snapshot`、`/history` 保存的是**采集快照**。外发时为保留尚未尝试的增量，
  一个 wire 快照可能合并多个采集区间的 `llm_delta`；不要假定同一 `collected_at`
  的本地与 wire delta 完全相同，也不要用 `sent_at` 替代区间边界。
  聚合含 partial 或区间不连续时，整个聚合仍为 partial；不能拆出看似正常的数值计账。
  wire 无待发增量时可返回 `available=false, reason="no pending delta"`。
- 实际推送尝试失败仍丢弃、不重放。采集失败、停机、重载或服务端丢弃也会留下缺口；
  legacy 链路仍是 **at-most-once 的遥测，不是可靠计费或精确账单**；不描述 reliable_v2 的持久投递语义。

关闭时返回 `{"available": false, "reason": "delta collection disabled"}`；
统计未启用、取数失败或超时同样返回不可用信封，而不是伪造全零增量。
生产消费与去重规则见 [`RECEIVER_GUIDE.md` §2 / §5](RECEIVER_GUIDE.md)。

## 4. 标识符脱敏规范

### 4.1 哈希格式

| 项 | 值 |
|---|---|
| 算法 | SHA-256 |
| 输出 | `h_` + 前 16 位十六进制（64 bit） |
| 盐 | `privacy.hash_salt`，留空则 `secrets.token_hex(16)`（进程内随机） |

同进程内同一标识符哈希稳定 → 可跨快照关联同一会话。
默认随机盐下**跨重启不可关联**；配固定盐则可跨重启关联
（⚠️ 此时持有盐的一方可对候选 ID 做字典比对）。

### 4.2 64 bit 是否够用

生日界 `P ≈ n² / 2^65`（64 bit 输出空间）：

| 流数量级 | 碰撞概率 |
|---|---|
| 10⁴ | 2.7 × 10⁻¹² |
| 10⁵ | 2.7 × 10⁻¹⁰ |
| 10⁶ | 2.7 × 10⁻⁸ |

单实例生命周期内的聊天流通常在 10³–10⁵，碰撞可忽略。
碰撞的后果是归因失真（两个流聚合成一行），**不是隐私泄漏**。

### 4.3 这是假名化，不是匿名化

同一进程内的哈希稳定 → 接收方可长期追踪同一会话的时间线。
这是为可观测性刻意付出的代价，见 `README.md` 的隐私小节。

## 5. 异常与排查

### 5.1 排查决策树

| 现象 | 排查 |
|---|---|
| 404 | `http_server.enabled=false` 或前缀不对；检查启动日志打印的 `http_prefix` |
| 401/403 | 未带 `X-API-Key`，或核心未配 `api_keys` 而插件开了 `require_auth` |
| 200 但 `snapshot: null` | 尚未完成首次采集；检查 `collector.interval_seconds` 是否为 0（0 = 禁用定时采集） |
| 某段 `available: false` | 看该段 `reason`；多为对应框架 API 未初始化或超时 |
| `exporter.paused: true` | 连续失败达阈值。修复端点后执行 `/telemetry reset-exporter` 或重载插件 |
| `scheduler_running: false` | 定时采集循环已停止（`interval_seconds=0` 会导致此状态，属预期） |
| 响应体巨大 | 调小 `history_size`；`/history` 无分页 |

### 5.2 日志对照

插件日志前缀 `telemetry_exporter`，子模块：

| 前缀 | 关注点 |
|---|---|
| `telemetry_exporter.collector` | 单个数据源超时/失败/脱敏降级 |
| `telemetry_exporter.exporter` | 外发失败（文案已脱敏）、退避、熔断 |
| `telemetry_exporter.scheduler` | 调度循环死亡（`FATAL ... 调度循环将退出`） |
| `telemetry_exporter.router` | 鉴权状态与路由挂载 |
| `telemetry_exporter`（插件级） | 加载/卸载、就绪横幅 |

> **对外字段已限制**：`last_error`、快照 `reason` 与外发日志不含解释器绝对路径、
> 不含外发 URL 的 userinfo 与 query。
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
| `schema` | 报文信封顶层，**`1.1.0`** | `type` / `source` / `sent_at` / `dedup_key` / `payload` |
| `payload.schema_version` | 快照内，**`1.1.0`** | 各数据段与字段，包含 `llm_delta` |
| `protocol` | 可靠批次 content/注册，**`telemetry-batch/2`** | 与 legacy schema 独立；固定窗口、完整记录、stored ACK、独立心跳 |
| 插件版本 | `manifest.json`，**`1.0.0`** | 插件发布版本，不是 wire schema |
| 最低核心版本 | manifest 的 `min_core_version`，**`1.0.0`** | 核心兼容下限，不是 wire schema |

旧协议的两个 schema 独立演进；本次文档同步不另升插件版本，也不承诺「新增字段永不升版」。
**以下容忍未知内容与 202 策略仅适用于 legacy**；reliable_v2 使用严格字段白名单、
canonical 编码和整批 200/201 stored 回执，不把旧行为带入新协议。
legacy 接收端须容忍未知字段/段，不能依赖固定键数或精确版本白名单阻断扩展。
Omphalos 旧 `/ingest` 对业务拒绝/格式异常也返回 202，但这不是持久化确认；
严格 401/400 策略的 `demo_receiver` 不能代替生产接收策略。
详见 [`RECEIVER_GUIDE.md` §2.1.1](RECEIVER_GUIDE.md)。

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
| `get_snapshot()` | 最近本地快照或 None；不采集，不读取可靠批次明细 |
| `collect()` | single-flight 采集本地快照；未配置时抛 RuntimeError；legacy 可能尝试外发，v2 运行时等待可靠明细采集，不强制封窗或立即上传 |
| `get_status()` | 未配置返回 `{configured:false}`；已配置含 configured/scheduler/registry/exporter/delivery/http_prefix；v2 状态见 §2.5.1 |

`/telemetry`、`/telemetry collect`、`/telemetry compliance`、`/telemetry reset-exporter`
均需 OPERATOR。reset-exporter 在 legacy 清熔断和退避，在 v2 只执行人工凭据重试；
Service 没有公开的 `resume_credentials()` 方法或逐请求分页方法。
逐请求/模型查询属于接收端受权管理 API，见 [`RECEIVER_GUIDE.md` §12.8](RECEIVER_GUIDE.md#128-受权管理查询与告警)。
