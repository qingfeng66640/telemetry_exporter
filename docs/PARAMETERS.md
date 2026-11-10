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
| `[collector]` / `[privacy]` / `[exporter]` / `[delivery]` | **下次插件加载**（`/reload telemetry_exporter` 或重启） |
| `[http_server].enabled` / `prefix` / `cors_origins` | **下次插件加载**——这些值在 Router 构造期被烘焙进 FastAPI 挂载路径 |
| `[http_server].require_auth` | **下次插件加载**——FastAPI 的 `dependencies` 是注册期静态的，无法按请求切换 |

> ⚠️ **配置热重载不会重建 Hub 单例**。修改配置后必须 `/reload`
> 或重启，否则改动不生效。legacy 熔断与 v2 凭据暂停/HELD 的恢复不同，不能靠改配置自动清除。

默认保留 legacy 模式且 HTTP 外发关闭。§2–§7 保留旧快照/外发规则，
可靠模式的完整参数、与旧配置的差异及启用示例见 §8；旧的任意 2xx 成功、失败不重放、
多鉴权头和熔断规则**不适用于 reliable_v2**。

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
它会回显实际生效的 `collect_interval` 与 `exporter_active`。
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

**语义**：每隔多少秒自动采集一次。`0.0` = **禁用定时采集**，
此时只有 `GET /collect`、`/telemetry collect`、`Service.collect()`
会触发采集，`scheduler_running` 恒为 `false`。

**副作用与注意事项**

- 每次采集读取 LLM 滑动窗口聚合（含 `by_stream` / `by_request_name`，
  两者由框架 SQL 返回且**无行数上限**）；默认开启的 `collect_llm_delta`
  另执行显式区间查询。近期明细查询是否执行由明细条数配置决定（见下方专节）。
- 实际触发频率受单次采集耗时限制：`await collect()` 是串行的，
  配 `0.001` 不会产生 1000 次/秒，但会持续压库。
  **建议不低于 5 秒**。
- 循环若因致命异常（`BaseException`）退出会留下 `FATAL` 日志，
  且 `scheduler_running` 变 `false`——可通过 `/health` 的
  `scheduler_last_tick_at` 是否停滞来发现。

### `source_timeout_seconds` — 单数据源超时

| 项 | 值 |
|---|---|
| 类型 | `float` |
| 默认 | `5.0` |
| 范围 | `0.1` – `120.0` |

**语义**：采集过程中每个数据源的等待上限，包含日志订阅自检与
`llm_delta` 区间采集。超时则该段降级为
`{"available": false, "reason": "timeout after Ns"}`，**其余段不受影响**。
这不是整次采集的总耗时上限。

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

**内存估算**（本机实测，Python 3.11，含对象开销而非仅 JSON 字节）：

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

**语义**：采集近期 LLM 请求明细的最大条数。`0` = 不采集，
此时**不会**执行 `SELECT *` 查询。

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
- 采集间隔与外发间隔是两回事；外发可携带多个未尝试采集区间合并后的增量。
  实际尝试失败仍丢弃、不重放，不能据此保证完整账单。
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
> **不代表**此刻还有多少问题未解决。插件重启后归零。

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

## 3. `[privacy]` 隐私与脱敏

```toml
[privacy]
hash_identifiers = true
hash_salt = ""
expose_model_identity = false
```

### `hash_identifiers` — 标识符哈希化

| 项 | 值 |
|---|---|
| 类型 | `bool` |
| 默认 | `true` |

**语义**：`stream_id`、动态 `request_name` 变体，以及旧 `api_provider` / `base_urls`（实际为 URL）是否以 `h_<16位sha256>` 输出。`model_name` / `model_identifier` 始终明文。

| 取值 | 影响 |
|---|---|
| `true`（默认） | 对上述非模型标识符哈希；保留"同一条流跨快照可比对"的诊断价值，不可反推原文 |
| `false` | **明文输出**上述非模型标识符 |

> ⚠️ 设为 `false` 意味着聊天流 ID 将随每次采集与外发明文出境，且若 `expose_model_identity=false`，旧 URL 哈希字段的值也会是明文。仅在完全受信的本地环境使用。

### `hash_salt` — 哈希盐值

| 项 | 值 |
|---|---|
| 类型 | `str` |
| 默认 | `""`（进程内随机） |

**语义**：

| 取值 | 效果 |
|---|---|
| `""`（默认） | 使用 `secrets.token_hex(16)`，**仅本次运行有效**，跨重启哈希不可比对 |
| 自定义字符串 | 跨重启 / 跨实例哈希**一致**，可长期关联同一会话 |

> ⚠️ **权衡**：固定盐使接收方能无限期追踪同一会话的行为；
> 更进一步，由于框架的 `stream_id` 本身是公开公式
> `sha256(f"{platform}_{user_id}_private")`（`src/core/models/stream.py`），
> 持有"盐 + 快照"的一方可对候选 ID 批量比对，**确认"用户 X 在时刻 T 有活动"**。
>
> 默认随机盐下字典攻击不可行（需枚举 128 bit 盐）。
> 需要跨重启关联时再显式配置固定盐，并自行评估风险。

### `expose_model_identity` — 兼容旧配置：暴露旧 URL 字段

| 项 | 值 |
|---|---|
| 类型 | `bool` |
| 默认 | `false` |

该配置名为兼容旧版保留，**不再控制模型身份**：`model_name` / `model_identifier`（以及增量中的 `model_names` / `model_identifiers`）始终按原值输出。

| 取值 | `by_model` / `recent` 中的旧 URL 字段 |
|---|---|
| `false`（默认） | `api_provider` / `base_urls` 被移除，替换为 `*_hash` |
| `true` | 明文输出 `api_provider` / `base_urls` |

> ⚠️ `api_provider` 在框架侧实际存的是 **`base_url`**
> （`src/kernel/llm/observation.py:181`），不是安全的供应商别名 `provider_id`。
> 可靠 v2 无可信别名时 `provider_id` 保持 `null`，不会把 URL 冒充供应商 ID。
> 开启本选项可能暴露内网反代地址（如 `http://192.168.1.50:8000/v1`）。
>
> 默认下 URL 哈希字段只有在 `hash_identifiers = true`（默认）时是真哈希；
> 若关闭 `hash_identifiers`，字段名仍带 `_hash`，值却是明文。要遮蔽 URL，两个选项都保持默认。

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

**语义**：`false` 时**全部 6 个端点**（含 `/health`）返回 `404`。
用户既然显式关闭，就不应还能读到任何插件状态。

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

> ⚠️ `/collect` 是唯一产生数据库负载的端点。插件已实现 single-flight
> 合并并发请求，但**非并发的连续调用**每次都会真实查库。
> 轮询场景请改用 `/snapshot`（纯读）。

### `require_auth` — 强制鉴权

| 项 | 值 |
|---|---|
| 类型 | `bool` |
| 默认 | `false` |

**语义**：是否强制挂载框架的 `VerifiedDep` 鉴权。

实际生效逻辑：

| 条件 | 是否挂鉴权 |
|---|---|
| 核心 `core.toml` 已配 `[http_router].api_keys` | 是（与本项无关） |
| 本项 `true` | 是 |
| 本项 `false` 且核心未配 | 否（启动日志会告警"当前无鉴权"） |

> ⚠️ **启用前必须先在 `config/core.toml` 配置 `api_keys`**。
> 框架的 `_validate_api_key` 在密钥列表为空时会**拒绝所有请求**：
> 设 `require_auth = true` 而核心无密钥 → 端点全部 401。
> 这是刻意的 fail-closed 设计（宁可不服务，也不裸奔）。

`/health` **始终免鉴权**，否则启用鉴权后探针不可用。

## 5. `[exporter]` HTTP 外发

```toml
[exporter]
enabled = false
endpoint = ""
interval_seconds = 300.0
timeout_seconds = 10.0
backoff_factor = 2.0
max_backoff_seconds = 3600.0
max_consecutive_failures = 5
auth_header_name = "X-Api-Key"
auth_token = ""
auth_headers = {}
```

> **默认完全关闭**：`enabled = false` 且 `endpoint = ""`。
> 两者任一为空都不会发出任何网络请求。

### `enabled` — 外发总开关

| 项 | 值 |
|---|---|
| 类型 | `bool` |
| 默认 | `false` |

### `endpoint` — 外发目标 URL

| 项 | 值 |
|---|---|
| 类型 | `str` |
| 默认 | `""` |

**语义**：POST 目标。留空时即使 `enabled = true` 也不发送。

> ⚠️ **不要把凭据写在 URL 里**（如 `https://user:pass@host/...` 或
> `?token=...`）。虽然插件的 `last_error` 与日志已做脱敏
> （剥离 userinfo 与 query），但 URL 本身仍会出现在网络层。
> 凭据请放 `auth_token`（单个头）或 `auth_headers`（多个头）。

### `auth_header_name` — 鉴权请求头名称

| 项 | 值 |
|---|---|
| 类型 | `str` |
| 默认 | `"X-Api-Key"` |
| 随报文位置 | HTTP 请求头（不进快照） |

与 [`auth_token`](#auth_token--鉴权令牌) 配合使用，发送
`<auth_header_name>: <auth_token>`。

> Omphalos 默认使用 `X-Api-Key`，两边必须一致。
> 错误凭据不会认领 client 或入库；Omphalos 的业务拒绝仍返回 202，
> 需查服务端错误指标。`demo_receiver` 则返回 401，会推进客户端退避/熔断。

### `auth_token` — 鉴权令牌

| 项 | 值 |
|---|---|
| 类型 | `str` |
| 默认 | `""`（留空） |
| 随报文位置 | HTTP 请求头（不进快照） |

插件发送的鉴权令牌值。生产接入时，在 Omphalos 管理后台为该 client 生成
独立 key；明文只返回一次，将它安全粘贴到此项。client 归属由 key 决定，
不是由 `instance_id` 或其他报文字段决定。

> ⚠️ **明文存储**在 `config.toml` 里。该文件及其备份、版本库都应按机密文件对待。
>
> ⚠️ **头名与头值都必须是 ASCII**。
>
> 非 ASCII（中文、`café` 等）时，插件会**跳过该鉴权头并打一条 ERROR 日志**
> （头名非法或头值不可 ASCII 编码时，httpx 会在发包前直接抛异常）。
> 该错误**不计入**发送失败计数，但请求仍会发出——只是不带鉴权头。
> 于是接收端返回 401，连续 401 仍会退避并最终熔断。
>
> 排查线索：日志里那条 `鉴权头 ... 含非 ASCII 字符` 的 ERROR。
>
> 请对 `auth_header_name` 与 `auth_token`（以及 `auth_headers` 的键和值）都只用 ASCII。
> 头名还必须是合法的 HTTP token（不能含空格、冒号等）。
>
> ⚠️ **留空 = 不添加该单头令牌**（`auth_headers` 仍可独立提供凭据）。
> 生产环境不能为迁就空令牌而关闭服务端鉴权。没有有效 key 的 Omphalos 请求
> 即使收到 202 也不会业务入库；demo 的 401 则会推进客户端退避/熔断。

**与 `auth_headers` 的关系**：两者都会发送；**同名时以 `auth_headers` 为准**
（`auth_headers` 是更细粒度的覆盖入口）。

**典型用法**——接收端生成 key，粘到这里：

```toml
[exporter]
auth_header_name = "X-Api-Key"
auth_token = "把接收端生成的 key 粘到这里"
```

### `auth_headers` — 鉴权请求头映射（进阶）

| 项 | 值 |
|---|---|
| 类型 | `dict[str, str]` |
| 默认 | `{}` |

**示例**：

```toml
[exporter.auth_headers]
Authorization = "Bearer your-token"
X-Api-Key = "your-key"
```

> 插件会与 `Content-Type: application/json` 合并后发送。
> 这些值**不会**进入快照、不会进入日志、不会进入 `/status` 响应。
>
> ⚠️ **6 个保留头会被静默剔除并告警**（大小写不敏感）：
> `content-type`、`content-length`、`host`、`transfer-encoding`、
> `content-encoding`、`expect`。即"能设任意头"并不成立——
> 这几个由 HTTP 客户端与插件自身控制，配置了也不会生效。
> 若某个头没出现在告警日志里却也没生效，先核对它是否属于上述保留头。
>
> ⚠️ TOML 中含特殊字符的密钥建议用单引号，避免转义问题。
> 配置文件本身是明文，请确保其权限与备份策略可控。

**优先用 `auth_token` / `auth_header_name`**，只有需要多个头
（如同时要 `Authorization` 和 `X-Api-Key`）时才用 `auth_headers`。

### `interval_seconds` — 外发周期（节流）

| 项 | 值 |
|---|---|
| 类型 | `float` |
| 默认 | `300.0` |
| 范围 | `0.0` – `86400.0` |

**语义**：两次**发起的请求**之间的最小间隔。`0.0` = 不节流（每次采集都发）。

默认采集 60 秒、外发 300 秒时，尚未实际尝试的 `llm_delta` 需保留并合并到
实际推送中，不能因节流跳过就丢掉这些采集区间。外发的 delta 因此可能不同于
本地单次采集快照。**实际尝试失败仍丢弃、不重放**，没有持久化补发队列，
仍不能保证完整区间或精确账单；`partial` 与区间覆盖规则见 `API.md` §3.10。

> ⚠️ **与退避会互相掩盖**：失败重试的门限是
> `max(interval_seconds, 退避时长)`。默认 `300.0 ≥ 10`（首次退避），
> 所以**指数退避阶梯在默认配置下不可观测**。从首次失败到第 5 次失败是
> 4 个间隔，约 **20 分钟**即触发熔断（另加请求耗时与采集调度粒度）。
>
> **想要快速熔断请把本项调小**（如 `10.0`）。

### `timeout_seconds` — 单次请求超时

| 项 | 值 |
|---|---|
| 类型 | `float` |
| 默认 | `10.0` |
| 范围 | `0.1` – `300.0` |

同时也是**退避计算的基础**：首次失败后等待
`timeout_seconds × backoff_factor⁰` 秒。

### `backoff_factor` — 退避倍数

| 项 | 值 |
|---|---|
| 类型 | `float` |
| 默认 | `2.0` |
| 范围 | `1.0` – `10.0` |

第 k 次失败后的等待时长
= `min(timeout_seconds × backoff_factor^(k-1), max_backoff_seconds)`。

`1.0` = 固定间隔重试（无指数增长）。

### `max_backoff_seconds` — 退避上限

| 项 | 值 |
|---|---|
| 类型 | `float` |
| 默认 | `3600.0` |
| 范围 | `1.0` – `86400.0` |

指数退避的上限。默认配置在第 5 次失败时即熔断，因此下表完整序列
只有在**调高 `max_consecutive_failures`** 之后才能继续观察到：

```
10s → 20s → 40s → 80s → 160s → 320s → 640s → 1280s → 2560s → 3600s(封顶) → 3600s → …
```

第 10 次及以后稳定在上限 3600 秒。

### `max_consecutive_failures` — 熔断阈值

| 项 | 值 |
|---|---|
| 类型 | `int` |
| 默认 | `5` |
| 范围 | `1` – `100` |

连续失败达到该次数后**熔断暂停**外发。

> ⚠️ **熔断不会自动恢复**。修复端点后需执行
> `/telemetry reset-exporter` 或重载插件。
> 之所以不自动恢复：自动半开探测会在端点故障期间持续刷请求。
>
> 熔断期间的状态可从 `/status` 的 `exporter.paused` 与 `/telemetry` 命令看到。

### `instance_id` — 本实例标识

| 项 | 值 |
|---|---|
| 类型 | `str` |
| 默认 | `""`（留空） |
| 随报文位置 | `source.instance_id` |

接收方需要它区分多台 Bot——否则无法知道某份快照来自哪台实例。

> ⚠️ **留空 = 进程内随机值，重启/重载后会变**。按此字段做实例追踪的
> 时序会在每次重启处断链。需要长期追踪请显式配置稳定值
> （实例编号、主机别名等）。
>
> ⚠️ **勿填真实主机名或含用户名的路径**：该值明文出现在每条外发报文里，
> 不经过标识符哈希化。

### `agent_name` — 展示用来源名

| 项 | 值 |
|---|---|
| 类型 | `str` |
| 默认 | `"mofox-bot"` |
| 随报文位置 | `source.agent` |

仅用于接收方界面显示来源，不参与逻辑判断。同样是**明文外发**字段，
不要填入敏感信息。

## 6. 配置示例

### 6.1 默认（纯本地观测，不外发）

```toml
[collector]
interval_seconds = 60.0
source_timeout_seconds = 5.0
history_size = 60
recent_limit = 0
collect_llm_delta = true
collect_log_counts = true

[privacy]
hash_identifiers = true
hash_salt = ""
expose_model_identity = false

[http_server]
enabled = true
prefix = "/telemetry"
cors_origins = []
allow_on_demand = true
require_auth = false

[exporter]
enabled = false
endpoint = ""
interval_seconds = 300.0
timeout_seconds = 10.0
backoff_factor = 2.0
max_backoff_seconds = 3600.0
max_consecutive_failures = 5
auth_header_name = "X-Api-Key"
auth_token = ""
auth_headers = {}
```

### 6.2 legacy 生产接入 Omphalos（仅外发，关闭本地 HTTP）

```toml
[collector]
interval_seconds = 60.0
source_timeout_seconds = 5.0
history_size = 60
recent_limit = 0
collect_llm_delta = true
collect_log_counts = true

[privacy]
hash_identifiers = true
hash_salt = ""                 # 跨重启关联哈希需另行评估固定盐风险
expose_model_identity = false

[http_server]
enabled = false

[exporter]
enabled = true
endpoint = "https://telemetry.example.com/ingest"
interval_seconds = 300.0
timeout_seconds = 10.0
backoff_factor = 2.0
max_backoff_seconds = 3600.0
max_consecutive_failures = 5
auth_header_name = "X-Api-Key"
auth_token = "PASTE_CLIENT_KEY_HERE"  # Omphalos 后台只返回一次的独立 key
instance_id = "bot-alpha"            # 稳定标识，不是授权凭证
auth_headers = {}
```

以上使用占位域名与凭据，不是已部署地址。Omphalos 的 202 仅反映接收边界，
请按 [`RECEIVER_GUIDE.md` §8](RECEIVER_GUIDE.md) 核对队列、快照与实际查询值。

## 7. legacy 配置检查清单

上线前逐项确认：

- [ ] `exporter.enabled = false` **或** `endpoint` 已正确填写
- [ ] 若 `endpoint` 非空，**凭据在 `auth_token` / `auth_headers` 而非 URL**
- [ ] `endpoint` 使用 TLS，生产路径为 Omphalos 的 `/ingest`
- [ ] 在 Omphalos 管理后台生成独立 client key，一次性明文已安全粘贴到 `auth_token`
- [ ] `auth_header_name` 与服务端一致（默认 `X-Api-Key`）；不使用 `instance_id` 授权
- [ ] 设置稳定且无敏感信息的 `instance_id`，不同 client 不共用 key
- [ ] 不需要本地查询时 `http_server.enabled = false`
- [ ] 不上传含密钥配置、`docs/client-config` 导出物或 keys；备份同样受控
- [ ] 若端点对外暴露：`core.toml` 已配 `[http_router].api_keys`，
      且 `http_router_host` 保持 `127.0.0.1`（由反向代理暴露）
- [ ] `prefix` 与其他插件不冲突
- [ ] `collector.interval_seconds` 不低于 5.0
- [ ] `history_size × recent_limit` 的内存可接受
- [ ] 理解 `model_name` / `model_identifier` 始终明文上报，会暴露模型选型
- [ ] 理解 `hash_salt` 非空 = 跨重启可关联
- [ ] 保持 `expose_model_identity = false` 与 `hash_identifiers = true`，以隐藏旧字段中的 base URL
- [ ] 启动日志出现「遥测插件就绪」且参数与预期一致

## 8. `[delivery]` 显式可靠模式

本节逐项对应当前 `DeliverySection`；不修改用户已有配置。旧 schema 仍为 1.1.0，
本模式使用独立 `protocol="telemetry-batch/2"`，不是插件版本升级或已验收声明。
以下表中范围为配置 `Field` 约束；跨字段和路径校验另见表后说明。

| 字段 | 类型 | 默认值 | 范围 / 语义 |
|---|---|---|---|
| `mode` | `Literal["legacy", "reliable_v2"]` | `"legacy"` | 仅这两个值；发送路径互斥，不自动降级 |
| `server_url` | `str` | `""` | 接收端 HTTPS origin 或反向代理前缀；HTTP 仅 loopback；留空不启动 v2 |
| `spool_path` | `str` | `"data/telemetry_exporter/outbox.sqlite3"` | 相对工作目录的数据库文件路径，不是目录；不在插件源码中 |
| `max_bytes` | `int` | `536870912`（512 MiB） | ≥ `1048576`；Field 未声明上界；总容量预算，超限背压 |
| `reserve_bytes` | `int` | `16777216`（16 MiB） | ≥ `1`；Field 未声明上界；预留回执和回收事务空间 |
| `retry_base_seconds` | `float` | `1.0` | `0.1` – `60.0`；指数退避起点，带抖动 |
| `retry_max_seconds` | `float` | `60.0` | `1.0` – `3600.0`；本地指数退避上限 |
| `upload_timeout_seconds` | `float` | `10.0` | `0.1` – `10.0`；每个数据 HTTP 请求的总截止时间，不是整批分片上传总时长 |
| `heartbeat_interval_seconds` | `float` | `30.0` | `5.0` – `60.0`；独立心跳周期；协议 nonce TTL 最大 120s，不是本地配置项 |
| `heartbeat_timeout_seconds` | `float` | `5.0` | `0.1` – `5.0`；单次心跳 HTTP 总截止时间 |
| `source_page_size` | `int` | `1000` | `1` – `1000`；每页读取并事务提交的源记录数，不是窗口明细截断上限 |

### 8.1 校验与模式差异

- 只有同时选择可靠模式、`exporter.enabled=true`、server URL 非空才构造运行时并打开 Spool；
  默认 legacy/off 不创建可靠队列或发出 v2 请求。URL 不能含 userinfo、query、fragment、
  控制字符、反斜线或 `.` / `..` 路径段；填 origin/代理前缀，**不要附加 `/ingest` 或 `/ingest/v2`**。
- Spool 启动时还要求容量为不超过 `2^53-1` 的正整数，且预留量严格小于总量；
  这是运行期校验，不是额外的 Field 上界。文件损坏、已有空文件或排他锁冲突会拒绝启动，
  不自动删库重建。默认最小容量约束不表示任何最小值组合都能容纳实际数据。
- v2 仅使用 `exporter.auth_header_name` / `exporter.auth_token`；**不读取 `auth_headers`**。
  缺少/非法凭据时暂停网络发送，不会去掉非法头继续匿名发包。头名必须为合法 HTTP token，
  不得占用 Host/Content-Length/Content-Type/Transfer-Encoding/Connection/Content-Encoding/Expect，
  或 `X-Telemetry-Owner` / `X-Telemetry-Writer` / `X-Telemetry-Fence`；头值须为可打印 ASCII，最长 8192 字符。
- 旧 `exporter.endpoint`、节流周期、超时、退避倍数、最大失败次数、实例展示字段均不驱动 v2。
  429、5xx、断网或总超时会持久重试批次；`Retry-After` 大于本地退避时可延长等待，
  不受本地退避上限截短；普通注册重试计数/等待保留在运行时内存，不是持久批次状态。
- `collector.interval_seconds` 仍控制 v2 源观察频率，不改变固定 300s 封窗。
  正值小于 0.1s 时运行时按 0.1s 下限调度；0 仅停止自动源观察，封窗、上传与心跳仍运行。
  `/telemetry collect`、HTTP `/collect`、`Service.collect()` 在 v2 运行时会等待一次可靠明细采集并返回本地快照；并发调用合并，不强制封窗或发送旧协议。
- `collector.source_timeout_seconds` 也限制 v2 基线、单页读取和安全快照采集等待；超时不推进源水位。
  `collect_llm_delta` 与 `recent_limit` 在 v2 中不启用旧 delta/近期明细；完整逐请求记录走 v2 源读取器。
- privacy 设置仍用于本地快照；v2 明细固定 `identity_mode="plain"`，真实模型 ID 不因旧隐私开关变为哈希。
  精确组件来源无可信字段时保留 null/unknown；本次“发起服务/调用功能”由已采集的 `request_name` 展示。
  v2 请求名仍按安全规则处理，不从它推断 origin 字段；供应商私有 URL、prompt、response、日志正文、API key 不进入 payload。
  当前 v2 `snapshot_metrics.llm` 仅保留安全 summary，不携带旧分组列表或 recent。

### 8.2 启用示例（仅占位，需接收端支持 v2）

```toml
[delivery]
mode = "reliable_v2"
server_url = "https://telemetry.example.com"
spool_path = "data/telemetry_exporter/outbox.sqlite3"
max_bytes = 536870912
reserve_bytes = 16777216
retry_base_seconds = 1.0
retry_max_seconds = 60.0
upload_timeout_seconds = 10.0
heartbeat_interval_seconds = 30.0
heartbeat_timeout_seconds = 5.0
source_page_size = 1000

[exporter]
enabled = true
auth_header_name = "X-Api-Key"
auth_token = "PASTE_CLIENT_KEY_HERE"

[http_server]
enabled = false
```

首次读取当前源 ID 上界作基线，不导入旧历史。普通重启/换 key 不重置 source epoch；
源 ID 倒退进入 `source_state="reset_required"`，并持久化 `source_reset_required` 闩锁；
重启、源 ID 再次追平或人工重试凭据都不能清除该闩锁，不自动换 epoch。
`/telemetry reset-exporter` 在 v2 中只执行人工 `resume_credentials`，重试**已加载**凭据；
改 key 后仍需重载，不解除 fenced writer、注册冲突或 HELD 毒批，也不证明队列已经恢复交付。

### 8.3 存储与运维检查

- Spool 在实际写连接使用 WAL + `synchronous=FULL`，单进程排他锁与服务端 writer fencing 配合；
  未收到匹配的整批 stored ACK 前不回收冻结内容，不能因重试次数或容量不足删除未 ACK 数据。
- 文件含真实模型标识、源记录和私有 owner token；数据库、`-wal`、`-shm`、`.lock` 及备份均应限制访问。
  创建时的 POSIX 模式不等于 Windows ACL 保证；部署者须落实权限。路径不出现在 v2 状态/心跳中。
- 对 `delivery.delivery.overcapacity`、`held_batches`、最旧未确认时间、source unavailable/reset 与暂停状态告警。
  超容量保持现有数据、不推进失败事务的水位；未知物理满盘下不承诺还能继续写回执。
- 切换模式前停止旧路径并核对未确认批；不要删除 Spool、换路径或克隆运行来“修复”问题。
  owner 轮换、源重建、gap 跳过、流退役和 HELD 解除没有自动管理流程。
  只有经人工核对/退役并保留所需备份后才考虑移除运行文件，不能把删除当作恢复步骤。

接入、整批确认与独立心跳规则见 [`RECEIVER_GUIDE.md` §12](RECEIVER_GUIDE.md#12-可靠模式telemetry-batch2)，
状态字段见 [`API.md` §2.5.1](API.md#251-可靠模式的-delivery-状态)。
