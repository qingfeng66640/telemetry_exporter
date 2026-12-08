# 配置参数规范（telemetry_exporter）

本文档是 `config/plugins/telemetry_exporter/config.toml` 的**权威参数参考**：
字段、类型、默认值、取值范围、语义与副作用。值由插件源码中的
`Field(...)` 约束自动推导，未做推测。

> 配套文档：[`API.md`](API.md)（HTTP 接口与响应结构）。
> 若本文与源码冲突，**以源码为准**，并视为本文的缺陷。

## 1. 通用规则

### 1.1 文件位置与生成

插件首次加载时由框架自动生成默认配置文件：

```
config/plugins/telemetry_exporter/config.toml
```

手动删除该文件后重启 Bot，会以代码默认值重新生成。

### 1.2 生效时机

| 配置段 | 生效时机 |
|---|---|
| `[collector]` / `[delivery]` | **下次插件加载**（`/reload telemetry_exporter` 或重启） |
| `[http_server].enabled` / `prefix` / `cors_origins` | **下次插件加载**——这些值在 Router 构造期被烘焙进 FastAPI 挂载路径 |
| `[http_server].require_auth` | **下次插件加载**——FastAPI 的 `dependencies` 是注册期静态的，无法按请求切换 |

> ⚠️ **配置热重载不会重建 Hub 单例**。修改配置后必须 `/reload`
> 或重启，否则改动不生效。`retry-delivery` 不会重新读配置；重载不是解除 HELD、源 reset 或服务端 fencing 的管理流程。

默认关闭远端投递。唯一投递方式为 reliable v2；固定观察窗、持久 Spool、分片重试和整批 ACK 见 §5。

### 1.3 类型约定

- `float`：秒或倍数；建议写成 `60.0`。写整数 `60` 也能被正确解析为
  `60.0`（Pydantic 宽松模式会做 int→float 强转），但保持小数形式更表意清晰
- `int`：计数
- `bool`：TOML 原生布尔 `true` / `false`，**不要加引号**
- `str`：字符串；空串表示"未配置"，语义因字段而异（见各字段说明）

### 1.4 越界行为（⚠️ 会导致插件完全不可用）

取值范围由 `Field(ge=..., le=...)` 声明，配置加载时由 Pydantic 校验。

> ⚠️ **越界不会"回退到默认值"——它会让整个插件加载失败。**
>
> `plugin_manager.py` 调用 `load_config()` 时**没有** try/except 包裹，
> 校验异常会向上冒泡，由 `bot.py` 捕获并把该插件标记为加载失败。
> 结果是：插件的全部功能（端点、命令、Service、定时采集）**都不可用**，
> 而不只是"某个参数没生效"。
>
> 框架的 `VerificationError` 会在启动日志中给出具体字段与越界值，
> 排障时直接看那一条。

修改数值后请确认插件启动日志中的「遥测插件就绪」横幅，
它会回显实际生效的 `collect_interval` 与 `delivery_enabled`。
若该横幅缺失，说明配置校验失败、插件未加载。

## 2. `[collector]` 采集行为

```toml
[collector]
interval_seconds = 60.0
source_timeout_seconds = 5.0
history_size = 60
recent_limit = 0
collect_llm_delta = true
collect_log_counts = true
```

### `interval_seconds` — 定时采集周期

| 项 | 值 |
|---|---|
| 类型 | `float` |
| 默认 | `60.0` |
| 范围 | `0.0` – `86400.0`（0 – 24 小时） |

**语义**：控制本地快照与 v2 源观察的采集周期，不改变固定 300 秒批次窗口。
`0.0` = **禁用定时采集**，仅 `GET /collect`、`/telemetry collect`、`Service.collect()`
触发采集。v2 启动仍会建立源基线，封窗、上传和独立心跳任务不因此停用。
未运行 v2 时使用本地 scheduler；v2 运行时由 `delivery.tasks.collect` 驱动，
此时 `scheduler_running=false` 是预期，不能据此判断 v2 已停止。

**副作用与注意事项**

- 每次采集读取 LLM 滑动窗口聚合（含 `by_stream` / `by_request_name`，
  两者由框架 SQL 返回且**无行数上限**）；默认开启的 `collect_llm_delta`
  另执行显式区间查询。近期明细查询是否执行由明细条数配置决定（见下方专节）。
- 本地 scheduler 串行等待每次采集；v2 的正数采集周期另有 0.1 秒下限，
  同样不会重叠执行同一个源扫描，但过小值仍持续压库。**建议不低于 5 秒**。
- 本地 scheduler 的致命退出会留下 `FATAL` 日志，可检查 `/health` 的 tick/stale/dead；
  v2 应看 `/status` 的 `delivery.tasks` / `source_state`，不要把本地 scheduler 当作 v2 任务。

### `source_timeout_seconds` — 单数据源超时

| 项 | 值 |
|---|---|
| 类型 | `float` |
| 默认 | `5.0` |
| 范围 | `0.1` – `120.0` |

**语义**：采集过程中每个数据源的等待上限，包含日志订阅自检与
`llm_delta` 区间采集。超时则该段降级为
`{"available": false, "reason": "timeout after Ns"}`，**其余段不受影响**。
这不是整次采集的总耗时上限。v2 也将它用于每页源读取、初始水位读取和一次安全快照回调的等待截止。

> ⚠️ **约束的是墙钟时间，不是数据库实际工作量**。框架的 LLM 统计走
> `run_in_executor`（SQLite），`asyncio.wait_for` 超时只会取消等待方，
> **不会终止底层查询线程**。反复超时会在内核共用的默认线程池中堆积查询。

### `history_size` — 历史快照容量

| 项 | 值 |
|---|---|
| 类型 | `int` |
| 默认 | `60` |
| 范围 | `1` – `1000` |

**语义**：内存中保留的历史快照条数，超出时丢弃最旧的。
影响 `GET /history` 的响应体积。

**既有内存估算参考**（并非本次文档同步的验证结果；各行对象/JSON 口径见表，不能当作精确容量保证）：

| `history_size` | recent_limit | `by_stream` 行数 | 单条快照 | 历史总量 |
|---|---|---|---|---|
| 60（默认） | 0（默认） | 50 | ~35 KB | ~2 MB |
| 1000 | 200 | 50 | ~67 KB（JSON） | **~66 MB** |
| 1000 | 200 | 500 | ~205 KB（对象） | **~200 MB** |
| 1000 | 200 | 5000 | ~450 KB（JSON） | **~440 MB** |

主导项是 `by_stream` —— 它由框架 SQL 直接返回且**无行数上限**
（见 `src/kernel/llm/stats/collector.py`），聊天流越多单条越大。
插件在 `history_size >= 500 且 recent_limit >= 100` 时会打印告警
（不静默改写配置）。

### `recent_limit` — 近期 LLM 明细条数

| 项 | 值 |
|---|---|
| 类型 | `int` |
| 默认 | `0`（**关闭**） |
| 范围 | `0` – `200` |

**语义**：采集本地近期 LLM 请求明细的最大条数。`0` = 不采集，
此时**不会**执行该 `SELECT *` 查询。此项不限制 v2 独立读取器的 `request_records`，
本地 `llm.recent` 不进入 wire，也不是远端全量明细的来源。

> 该接口底层是 `SELECT * FROM llm_requests`，字段随 schema 演进漂移。
> 插件对结果采用**显式白名单**裁剪（见 `API.md` §3.3.6），
> 未列入白名单的列一律丢弃。开启后单条快照体积显著增大。

### `collect_llm_delta` — 显式区间 LLM 增量

| 项 | 值 |
|---|---|
| 类型 | `bool` |
| 默认 | `true` |

**语义**：开启时采集 `llm_delta` 段，包含区间摘要、按模型与
`request_name` 聚合；关闭时返回
`{"available": false, "reason": "delta collection disabled"}`，不影响 `llm` 窗口统计。

- `window_start/end` 表示观测区间。记录按已提交 ID 水位读取，不按请求 timestamp 切分；
  迟到写入计入下一次观测，`semantic=committed_records_since_observation`，不是请求发生时间账单。
- 查询按固定 ID 上界分页，失败/取消不推进水位；未读记录被清理导致 ID 缺口时标记 partial。
- 首次加载或重载后回扫框架统计窗口（默认 5 小时），标记 `partial=true`。
  这只用于原始可见性，**不得并入精确区间净消耗，也不得与正常段相加**。
- 本段仅用于本地快照，水位不持久化；不进入 v2 payload，不作为待发队列。
  v2 的独立源游标和固定批次不受该开关控制，首启不回补启用前历史；
  不能把本地 partial 回扫或 `llm.summary` 再加到 v2 用量上。
- 这会增加显式区间查询负载，相关内部引用见 `COMPLIANCE.md` 第 9 条。
  字段与累加条件见 [`API.md` §3.10](API.md#310-llm_delta显式区间增量)。

### `collect_log_counts` — 统计 error/warning 日志条数

| 项 | 值 |
|---|---|
| 类型 | `bool` |
| 默认 | `true` |

**语义**：是否统计客户端产生的 error / warning 日志条数，
结果出现在快照的 `logs` 段（见 `API.md` §3.8）。

| 取值 | 影响 |
|---|---|
| `true`（默认） | 订阅内核 logger 的 `log_output` 事件，累计各级别条数 |
| `false` | 不订阅；`logs` 段输出 `{"available": false, "reason": "log counting disabled"}` |

实现方式：插件订阅内核 logger 广播的 `log_output` 事件，在回调里按
`level` 字段自行分桶计数。该事件名常量未通过 `log_api` 暴露，
属**已登记的不合规引用**（见 `COMPLIANCE.md` 第 8 条）。

> ⚠️ **计数是累计值，只增不减。**
> 它统计"自插件加载以来曾出现过多少条 error/warning"，
> **不代表**此刻还有多少问题未解决。计数器构造或显式 reset 会开始新的计数 epoch；
> 可选 `counter_epoch`（UUID）与 `counter_started_at`（本地 Unix 秒，v2 为规范十进制秒字符串）标识其边界。
> 只能在同一计数 epoch 内求已观测差值，不能用投递 `stream_id` 代替；
> 缺少 epoch、跨 epoch 或重载间未观测尾部须保留 partial，不能声称日志零丢失或精确全量。

> ⚠️ **与日志级别设置无关。**
> 内核 logger 的事件广播不受日志级别过滤——即使全局级别设为 `ERROR`，
> `INFO`/`DEBUG` 记录同样会被广播。插件在回调里自行按 level 过滤，
> 因此统计反映的是进程**真实产生**的条数。

> ⚠️ **只统计条数，不含日志内容。**
> 消息文本、logger 名、元数据均不随报文出境——它们可能含用户数据
> 与本机路径。

> 💡 **计数来源是全进程范围**：只要有 logger 产生 error/warning，
> 无论来自哪个插件或框架模块，都会被计入。它统计的是**整个 Bot 进程**
> 的日志状况，不限于本插件。

## 3. 身份字段传递

本插件不对身份字段做哈希或二次脱敏：

- 本地聊天 `stream_id`：框架源值已是哈希，插件原样保留，但不进入 v2 payload。
  v2 传输 `stream_id` 是 Spool 持久 UUID，与聊天流身份无关。
- `request_name`：本地保留源值；v2 不哈希，将 ASCII 控制字符转义为字面 `\uXXXX`，
  转义后最多 256 字符，不拆开一个转义单元。
- `model_name` / `model_identifier`：本地保留真实值，v2 对应 `model_name` / `model_id`，不哈希。
- 本地 `api_provider` / `base_urls` 实际是 base URL；v2 不携带 URL，
  `provider_id` 无可信别名时为 `null`；精确 `origin_*` 同样为 null/unknown，不从请求名推断。
- `llm.recent` 仍使用字段白名单，prompt、response 与未列出的列不会进入快照。

此处无配置项；身份字段行为不受配置开关控制。

## 4. `[http_server]` 本地只读端点

```toml
[http_server]
enabled = true
prefix = "/telemetry"
cors_origins = []
allow_on_demand = true
require_auth = false
```

### `enabled` — 端点总开关

| 项 | 值 |
|---|---|
| 类型 | `bool` |
| 默认 | `true` |

`false` 时关闭七个遥测端点，包括 `/health` 和 `/observations`。请求通过所需鉴权和参数校验后返回 `404`。
框架生成的 `/docs`、`/redoc` 和 `/openapi.json` 仍可通过配置的前缀访问。

### `prefix` — 路由挂载前缀

| 项 | 值 |
|---|---|
| 类型 | `str` |
| 默认 | `"/telemetry"` |

TOML 中**必须加引号**：`prefix = "/telemetry"`（不加引号会被解析为非法值）。

**规范化规则**（构造期自动应用）：

| 输入 | 结果 |
|---|---|
| `"telemetry"` | `/telemetry`（自动补前导 `/`） |
| `"/telemetry/"` | `/telemetry`（去尾部 `/`） |
| `""` 或 `"   "` | `/telemetry`（空值回落默认） |
| `"/"` | `/telemetry`（去尾部后为空，回落默认） |

> ⚠️ **前缀冲突无检测**：框架 `router_manager` 的挂载去重只比对组件签名，
> **不检查 path**。若其他插件也挂在同一前缀，Starlette 按注册顺序匹配，
> **谁先挂载谁吃掉全部路径**，后者静默 404 且无任何告警。

### `cors_origins` — CORS 白名单

| 项 | 值 |
|---|---|
| 类型 | `list[str]` |
| 默认 | `[]` |

**语义**：

| 取值 | 行为 |
|---|---|
| `[]`（默认） | **不挂载 CORS 中间件**，浏览器跨域读取被同源策略阻止 |
| `["http://localhost:5173"]` | 仅放通白名单内的 origin |
| `["*"]` | **会被丢弃并告警**——插件主动拦截该值（等同放通全部来源），实际效果退回"不挂载 CORS" |

> CORS 只约束浏览器；curl / 服务端请求不受影响。若端点需要对外，
> CORS 不是访问控制手段——请用 `require_auth` 或反向代理。

### `allow_on_demand` — 允许 HTTP 触发采集

| 项 | 值 |
|---|---|
| 类型 | `bool` |
| 默认 | `true` |

**语义**：`false` 时 `GET /collect` 返回

```json
{ "collected": false, "reason": "on-demand collect disabled by config" }
```

定时采集与 `Service.collect()` 不受影响。

> ⚠️ `/collect` 会查询源数据库；`/observations` 仅读取独立观测队列，不访问源库。插件已为采集实现 single-flight
> 合并并发请求，但**非并发的连续调用**每次都会真实查库。
> 轮询场景请改用 `/snapshot`（纯读）。

### `require_auth` — 强制鉴权

| 项 | 值 |
|---|---|
| 类型 | `bool` |
| 默认 | `false` |

此项控制是否为 `/snapshot`、`/collect`、`/history`、`/compliance` 和 `/status` 强制挂载框架的 `VerifiedDep`。

| 条件 | 这五个端点的鉴权行为 |
|---|---|
| 核心 `[http_router].api_keys` 非空 | 要求有效的 `X-API-Key`，与本项取值无关 |
| 核心密钥列表为空，本项为 `true` | 拒绝请求并返回 `401` |
| 核心密钥列表为空，本项为 `false`（默认） | 无需密钥，启动日志会提示未启用鉴权 |

`/observations` 始终要求有效密钥，核心密钥列表为空时返回 `401`。
`/health` 始终免鉴权，仍受 `http_server.enabled` 控制。
修改 `config/core.toml` 的 `[http_router].api_keys` 后需重启 Neo-MoFox。

## 5. `[delivery]` 可靠投递

遥测远端投递只有 `telemetry-batch/2`。启用需要 `enabled=true`、`server_url` 非空和有效单头凭据；默认为关闭。不会回退到旧 `/ingest`。修改本节后须重载插件或重启。

| 字段 | 类型 | 默认值 | 约束 / 语义 |
|---|---|---|---|
| `enabled` | `bool` | `false` | 唯一远端投递开关；false 时仍可使用本地采集/运维 API，不打开 Spool |
| `server_url` | `str` | `""` | HTTPS origin 或反代前缀，不附加 `/ingest`；HTTP 仅限 loopback；不允许 userinfo、query、fragment、反斜线或 `.` / `..` 路径段 |
| `auth_header_name` | `str` | `"X-Api-Key"` | 单一鉴权请求头名称，必须符合 HTTP token，不能使用协议保留头 |
| `auth_token` | `str` | `""` | 接收端 client key；非空、最多 8192 个可打印 ASCII 字符，否则暂停网络发送；明文配置，限制文件权限，禁止提交/日志输出 |
| `spool_path` | `str` | `"data/telemetry_exporter/outbox.sqlite3"` | 持久 SQLite Spool 文件；WAL + FULL 与进程排他锁 |
| `max_bytes` | `int` | `536870912`（512 MiB） | 最低 1 MiB；预算满时保留未确认内容并背压 |
| `reserve_bytes` | `int` | `16777216`（16 MiB） | 最低 1 byte；为 ACK 和回收事务保留空间，且必须小于 `max_bytes` |
| `retry_base_seconds` | `float` | `1.0` | 0.1–60；指数退避起点，加入 jitter 并尊重更长 `Retry-After` |
| `retry_max_seconds` | `float` | `60.0` | 1–3600；本地退避上限 |
| `upload_timeout_seconds` | `float` | `10.0` | 0.1–10；单个数据 HTTP 请求总截止，不是整批总时长 |
| `heartbeat_interval_seconds` | `float` | `30.0` | 5–60；独立 nonce 心跳周期 |
| `heartbeat_timeout_seconds` | `float` | `5.0` | 0.1–5；单次心跳请求截止 |
| `source_page_size` | `int` | `1000` | 1–1000；每页持久提交源记录数，不截断总历史积压 |

### 5.0 独立 `[observations]` 配置

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `enabled` | `bool` | `false` | 显式启用插件自有非计费观测留存；不修改核心，不自动复用为正式facts |
| `store_path` | `str` | `data/telemetry_exporter/observations.sqlite3` | 独立SQLite文件；不得等于源统计库、delivery Spool及其WAL/锁路径 |
| `max_bytes` | `int` | `67108864`（64 MiB） | 最低1MiB；不自动删除未ACK内容；未成功接管的事件明确计入拒收/缺口状态 |
| `upload_interval_seconds` | `float` | `2.0` | 0.1–3600秒；后台tick与事实两投递线独立，尊重持久重试时间 |

仅启用观测不会启用远端：外发仍要求 `[delivery].enabled`、合法凭据和接收端能力支持。库中只含LLM统计白名单及已收到日志的计数样本，不包含正文、完整metadata、URL或key。流式after不是流终态；usage缺失为null；事件与持久统计无可信关联，不合并计量。

### 5.1 校验与数据边界

- client key 缺失/无效时暂停网络发送并保留 Spool；401/403 不丢队列。HELD、源游标倒退和 fencing 不能用凭据重试解除；容量背压时仍保留全部未 ACK 内容，不以删除数据释放空间。
- Spool 损坏、锁冲突或 FULL 持久化不可用时拒绝启动；不要删库或换路径绕过。迁移前先停写并核对未 ACK 批次。
- 采集、首次投递、到期重试独立调度；两个发送线路各最多一批在途，同批唯一领取，注册/暂停/围栏共享，SQLite 短写串行。该分流不增加配置项，也不改变冻结字节或服务端连续应用规则。
- `collector.interval_seconds` 控制源扫描，不改变固定 300 秒 wire 窗口。已观察记录在正常无积压时，远端可见延迟包含最多 5 分钟封窗，再加上传与应用耗时；从源提交算起还要考虑采样等待。
- 首次启动以当前源水位为基线，不回补此前本地历史。源 ID 倒退会进入 `reset_required`，不自动换 source epoch。
- 数据以 v2 已观察请求明细为唯一用量真源；聚合从同一集合计算，不能再将明细与聚合相加。
  `records_complete` 不等于源完整；仍须检查 coverage。安全快照只取 runtime/streams/logs/plugins/events/instance
  与 `llm.summary` 的白名单字段，不发送本地 delta/recent/分组，也不以窗口 summary 补计用量。
- `request_name` 转义后最多 256 字符；模型 ID/name 原样最多65536 Unicode字符，超过旧边界需接收端 `batch_features` 中的 `model_identity_extended` 及 `model_identity_max_chars` 支持；日志 epoch 需 `log_counter_identity`。缺能力则保留为可恢复 HELD 并持久退避复查，不重写已冻结批。供应商 base URL、源聊天流 ID、prompt、response、日志正文和 API key 不进入 payload。
- 小批单请求上限 1 MiB，片大小上限 256 KiB，最多 256 片，冻结批上限 64 MiB；协商限制只能取更小值。上传失败重发相同冻结内容，只有 HTTP 200/201 且匹配的整批 `stored` / `already_stored` ACK 才回收。
- 切换后旧服务器表不参与统计，也不自动删现有 DB；不要删除客户端 Spool 或服务器数据库来“复位”。
  `/telemetry retry-delivery` 只重试当前已加载凭据，不解除 HELD/fencing，也不强制立即上传。

### 5.2 启用示例

```toml
[collector]
interval_seconds = 60.0
source_timeout_seconds = 5.0
recent_limit = 0
collect_llm_delta = true
collect_log_counts = true

[http_server]
enabled = false

[delivery]
enabled = true
server_url = "https://telemetry.example.com"
auth_header_name = "X-Api-Key"
auth_token = "PASTE_CLIENT_KEY_HERE"
spool_path = "data/telemetry_exporter/outbox.sqlite3"
max_bytes = 536870912
reserve_bytes = 16777216
retry_base_seconds = 1.0
retry_max_seconds = 60.0
upload_timeout_seconds = 10.0
heartbeat_interval_seconds = 30.0
heartbeat_timeout_seconds = 5.0
source_page_size = 1000
```

示例中的 URL 与 key 均为占位内容。生产环境使用 TLS；Spool、WAL/SHM、锁文件及备份包含敏感运行数据，须限制访问。
