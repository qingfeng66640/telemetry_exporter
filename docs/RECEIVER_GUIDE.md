# 接收方接入指南（telemetry_exporter → 你的端点）

本文档面向**接收方与部署运维**：Neo-MoFox 的 `telemetry_exporter`
主动向 **Omphalos** 推送遥测。默认 `delivery.mode="legacy"` 且外发关闭；
显式开启 legacy 后接入 `POST /ingest` + `X-Api-Key`。
Omphalos 是生产接入目标；`demo_receiver` 仅用于演示旧协议严格校验，**不是生产策略参考**。

> **先选模式**：§1–§11 保留 **legacy/v1** 快照协议、任意 2xx 成功与 at-most-once 规则。
> 新的 **`delivery.mode="reliable_v2"`** 请看 [§12](#12-可靠模式telemetry-batch2)：
> `/ingest/v2`、`telemetry-batch/2`、持久队列与整批 stored ACK；**不得套用旧 202 策略**。
> reliable_v2 已获准实施，以下描述当前客户端行为与接入合同，**不是双端已验收或已上线声明**。

> **方向说明**：遥测是**插件主动向外 POST**。
> 插件自带的那套 HTTP 端点（`/snapshot`、`/health` 等）是给**本地运维排查**用的，
> 与本文档无关。内网部署时通常**不需要**开放插件端点——
> 内网 Bot 推数据到你的内网接收服务就够了，甚至可以只开防火墙单向放行。
>
> - 想让**别人来拉**数据 → 看 [`API.md`](API.md)
> - 想**接收推送** → 看本文档

---

## 1. 你要做什么

```
Neo-MoFox 实例                    你的接收服务
┌──────────────────┐            ┌──────────────────────┐
│ telemetry_       │  POST JSON  │ POST /ingest          │
│ exporter 插件    │ ──────────► │  鉴权 → 校验 → 存储   │
│                  │            └──────────────────────┘
│ 周期采集 + 退避  │  ← 2xx 视为成功
│ 重试 + 熔断      │  ← 4xx/5xx 视为失败（触发退避）
└──────────────────┘            └──────────────────────┘
```

你的端点**只需返回一个 2xx**，插件就会认为本次推送成功。

## 2. 请求规格

| 项 | 值 |
|---|---|
| 方法 | `POST` |
| 路径 | 由你决定，在插件配置里填完整 URL |
| 请求头 | `Content-Type: application/json` + 你的鉴权头（`auth_header_name` + `auth_token`，或 `auth_headers`） |
| 请求体 | UTF-8 编码的 JSON |
| 超时 | 插件侧默认 10 秒（`exporter.timeout_seconds`），超时视为失败 |
| 协议 | `http://` 或 `https://`（**生产环境务必用 https**） |

### 2.1 请求体结构

```json
{
  "type": "telemetry.snapshot",
  "schema": "1.1.0",
  "source": {
    "instance_id": "bot-alpha",
    "agent": "mofox-bot"
  },
  "sent_at": 1792207073.652,
  "dedup_key": "bot-alpha:1763234567.89",
  "payload": {
    "schema_version": "1.1.0",
    "collected_at": 1763234567.89,
    "duration_ms": 42.31,
    "instance": { "...": "进程信息" },
    "llm":      { "...": "LLM 请求统计" },
    "runtime":  { "...": "运行状态" },
    "plugins":  { "...": "已加载插件" },
    "streams":  { "...": "聊天流" },
    "events":   { "...": "事件计数" },
    "logs":     { "...": "客户端 error/warning 日志计数" },
    "compliance": { "...": "不合规引用登记" }
  }
}
```

| 顶层字段 | 类型 | 说明 |
|---|---|---|
| `type` | str | 固定 `"telemetry.snapshot"`。**未来可能新增其他 type，请按此字段分发，不要写死** |
| `schema` | str | 报文（而非 payload）的结构版本，当前 `"1.1.0"` |
| `source.instance_id` | str | 实例标识。**多实例部署时靠它区分数据来自哪台 Bot** |
| `source.agent` | str | 展示用来源名，默认 `"mofox-bot"`，可在插件配置改 |
| `sent_at` | float | 插件发起推送的 Unix 时间戳（浮点秒） |
| `dedup_key` | str | 去重键，格式 `<instance_id>:<collected_at>`，见 §5 |
| `payload` | obj | 遥测快照本身，结构见 [`API.md` §3](API.md#3-快照数据结构) |

> `source.instance_id` 默认是**进程内随机值**（形如 `anon-1a2b3c4d`），
> **重启后会变**。若你需要跨重启追踪同一台实例，请在插件配置里显式设置
> `exporter.instance_id`。

### 2.1.1 ⚠️ 版本与演进契约：服务端必须容忍未知内容

插件的字段**只增不减**，且**新增字段不会改变既有字段的语义**。
这意味着你的接收端**迟早会遇到自己不认识的字段**——
那是**正常状态**，不是故障。请按下面的规则处理。

#### 两个版本号，别搞混

| 字段 | 位置 | 含义 | 升级时机 |
|---|---|---|---|
| `schema` | **报文**顶层 | 报文**信封**的版本 | 信封结构变化（增删顶层字段、改变 `type` 语义） |
| `payload.schema_version` | `payload` 内 | 快照**内容**的版本 | 快照内部增删字段 |

两者当前都是 `"1.1.0"`，已包含 `llm_delta`，但**各自独立演进**。
插件 manifest 版本仍为 **1.0.0**，最低核心版本也仍为 **1.0.0**；
不要用这两个部署版本替代 wire 版本，也不要仅因文档同步另升版本。

#### Omphalos 的处理边界

| 情况 | 生产接收规则 |
|---|---|
| 不认识的字段或段 | 容忍扩展，不因新增字段中断推送 |
| 不认识的 schema / type，或 payload 格式异常 | 不强行解释为正常指标；记录业务错误/丢弃情况，HTTP 仍返回 **202** |
| 无效或未授权的 key | 拒绝业务写入，不认领 client；HTTP 仍返回 **202**，避免触发客户端永久熔断 |
| 正常报文 | 经鉴权与校验后进入接收队列，HTTP 返回 **202**；后台消费结果另行检查 |

**202 只是接收边界/内存队列的结果，不代表校验成功、业务入库或持久化完成。**
业务拒绝与格式异常返回 202 是传输策略，**不是绕过鉴权**：被拒绝的数据不得
进入正常业务存储。必须检查服务端队列 `errors` / `drop`、快照 `count` /
`last_seen`，并查询实际数值，不能把插件的 `last_success_at` 当入库证明。

`demo_receiver` 采用不同的严格策略：鉴权失败 **401**，非法 type / payload /
跨主版本等返回 **400**。它可以演示客户端退避/熔断，**不能代替 Omphalos 的
生产策略或部署验收**。非 2xx 仍会推进插件失败计数，详见 §4。

应同时保留 `schema` 与 `payload.schema_version`，方便区分版本演进与数据降级；
不要只用精确版本白名单拒绝所有未来扩展，也不要把未知结构按旧指标硬解析。

### 2.2 ⚠️ 计数语义：窗口、增量、累计值分开处理

| 数据 | 可做什么 | 不可做什么 |
|---|---|---|
| `llm.summary` 等窗口聚合 | 按 `collected_at` 展示该时刻窗口值 | 跨报文累加，或把差分当真实新增消耗 |
| `llm_delta` 且 `partial=false` | 去重并校验区间无重叠及覆盖后，累加计数/token/成本 | 无视缺口宣称精确账单；直接相加比率/平均值 |
| `llm_delta` 且 `partial=true` | 原始展示、诊断初次/重载回扫 | 并入精确区间净消耗，或与正常段相加 |
| `logs` | 累计展示；同 epoch 内计算已观测差分（§2.4） | 当作瞬时活跃问题数，或保证区间真实新增总数 |

`llm.summary.data.window_hours` 是窗口小时数（框架默认 **5 小时**，可配置）。
按 300s 推送一次、5h 窗口直接累加，重叠数据可能被反复计入约 **60 倍**。
窗口差分又混合了新进入与过期离开的请求，不能替代 `llm_delta`。

`llm_delta.data` 含 `window_start`、`window_end`、`partial`、`summary`、
`by_model`、`by_request_name`，以及 `semantic="committed_records_since_observation"`。
正常段的 **`(start, end]` 是观测边界**：本地通过已提交记录 ID 水位保证各记录只计一次，
迟到写入会归到下一次观测，不按请求 timestamp 回填历史账单；ID 水位不会出境。
首次加载/重载回扫框架窗口（默认 5h）是 **partial**，不是精确增量。
服务端 coverage 应保留 semantic（新口径 / mixed / unspecified）、observation_deltas，
并明确 `request_time_billing=false`；未知旧口径不能追认为新观测口径。
字段、分组上限与失败形状见 [`API.md` §3.10](API.md#310-llm_delta显式区间增量)。

默认采集 60s、外发 300s 时，一个 wire delta 可能合并多个未尝试采集区间。
接收端应读它自己的边界，不用 `sent_at` 或采集周期反推；本地 `/snapshot`
与 wire 的 delta 可能不同。实际推送失败不重放，覆盖不足须标为**已观测值/有缺口**，
而不是把缺口补零，或承诺可靠计费。

### 2.3 各段的可用性标记并不统一

**不是每个段都有 `available` 字段。** 严格的解析器直接 `seg["available"]`
会 KeyError → 500 → 熔断。

| 段 | 有 `available`？ | 成功时数据键 |
|---|---|---|
| `llm.summary` / `by_model` / `by_request_name` / `by_stream` / `cache_hit_rate` | ✅ 有 | `data` |
| `llm.recent` | ❌ **看 `enabled`** | `requests` |
| `runtime.*`（三项） | ✅ 有 | **`stats`**（不是 `data`！） |
| `plugins` | ✅ 有 | `names` / `count` |
| `streams.running` | ✅ 有 | `count` —— **判断活跃度用这个** |
| `streams.bound_chatters` | ✅ 有 | `entries` / `count` / `semantic` |
| `streams.known_streams` | ✅ 有 | `count` / `scope` |
| `events` | ✅ 有 | `data` |
| `logs` | ✅ 有 | `data` —— **累计值**，见 §2.4 |
| `instance` / `compliance` | ❌ 无信封，**恒可用** | 顶层即数据 |

安全解析方式（用 `.get` 而不是 `[]`）：

```python
# body 是已解析的报文；payload 是其中的快照
payload = body["payload"]

def pick(seg, key="data"):
    if not isinstance(seg, dict) or not seg.get("available"):
        return None
    return seg.get(key)

tokens = pick(payload["llm"]["summary"])                        # -> dict 或 None
stats  = pick(payload["runtime"]["task_manager"], "stats")     # 注意 key 是 stats
recent = payload["llm"]["recent"]
rows   = recent.get("requests") if recent.get("enabled") else None
```

> **`available: true` 只代表"这次取数调用没超时没抛错"，不代表数据非空。**
> `{"available": true, "count": 0, "names": []}` 是合法的"确实没有"，
> 要和"不可用"区分开。
>
> **`reason` 只含异常类型名**（如 `"OperationalError"`），**不含原始异常文案**
> ——原文可能含本机路径与用户名。它随报文外发，因此不要指望从中读出根因；
> 详细错误只在 Bot 本地日志（`遥测采集失败:` 开头的行）里。

### 2.4 `logs` 段：累计计数，不是瞬时值

`payload.logs` 统计客户端的 error / warning 日志条数：

```json
{
  "logs": {
    "available": true,
    "data": {
      "error": 12, "warning": 48, "critical": 1, "total": 381,
      "last_event_at": 1763234560.12,
      "by_level": { "ERROR": 12, "WARNING": 48, "CRITICAL": 1, "INFO": 320 },
      "other_levels": 0,
      "bad_timestamps": 0,
      "semantic": "cumulative_since_plugin_load",
      "scope": "this_process"
    }
  }
}
```

| 字段 | 说明 |
|---|---|
| `error` / `warning` / `critical` | 各级别的**累计**条数 |
| `total` | 所有级别累计条数（含 INFO/DEBUG）。⚠️ **不等于** `error+warning+critical`，不可用它代替错误总数 |
| `last_event_at` | 最后一条日志的 Unix 时间戳；`null` 表示"从未有日志"**或**"时间戳无法解析" |
| `by_level` | 按级别分桶的计数。普通级别最多 32 个；关键级别（ERROR/WARNING/CRITICAL）**恒在**（即使为 0）且不占配额，故 `by_level["ERROR"]` 与顶层 `error` **恒等**——可安全地直接取，不会 KeyError |
| `other_levels` | 级别名不合规或超出 32 个配额而被归并的条数（原始字符串**不会**出现在报文里） |
| `bad_timestamps` | 时间戳**存在但无法解析**（或非有限值 NaN/Inf）的条数 |

> ⚠️ **这是累计值，只增不减。**
> 它统计"自插件加载以来**曾经**出现过多少条 error/warning"，
> **不代表**此刻还有多少问题没解决。插件重启后计数归零
> （`scope: "this_process"` 已标注这一点）。

> ⚠️ **不要把跨报文差分直接当成区间真实新增总数。**
> Omphalos 可以同时展示累计值与**同 epoch 的已观测增量**：先按 client 去重、
> 排序，确认基线有效且计数未回落，再计算差值。重启/重载要切断计数生命周期，
> 无基线时不能把首个累计值当本区间新增。插件没有可证明连续性的 epoch 字段，
> 稳定 `instance_id` 也不代表进程没重启。漏报、订阅中断或区间边界缺少样本
> 均可能使结果低估；必须保留缺口/未知标记，不能保证区间真实总数。

> ⚠️ **本段不含日志内容。**
> 只有条数，没有消息文本、logger 名或元数据——日志正文可能含用户数据
> 与本机路径，不会随报文出境。

#### 2.4.1 服务端该怎么用这一段

`logs` 是**运维健康度信号**。Omphalos 的累计显示与区间差分应分清口径：

| 你想做什么 | 怎么做 |
|---|---|
| 展示累计日志 | 展示最新有效 `logs.data.error` 等计数，标为本次计数生命周期累计 |
| 展示区间已观测增量 | 同 epoch、已去重排序、有有效基线且计数不回落时做差；同时显示实际覆盖时间与缺口 |
| 判断是否有过错误 | `available: true` 且 `error > 0` 表示有过错误，不代表现在仍在报错 |
| 处理不可用 | `available: false` 显示未知，不能渲染成 0 |

例如同 epoch 的计数从 120 到 130，可说两次有效观测间增加 10 条；
若这两点跨越几天，就不能称为“最近一分钟新增 10 条”。若所选区间的
起点没有基线，或中间重启而未被识别，差分不能保证真实区间总数。
**累计值不直接用于新增告警，区间差分也必须保留上述观测限制。**

##### 建议的存储与告警

保存由 key 绑定的 `client_id`、实例展示标识、`collected_at`、`received_at`、
原始累计计数与 `available`；不要只存差分而丢掉基线证据。epoch 是服务端对
计数生命周期的判定，不是该协议已有的独立字段。跨 client 或跨 epoch 不差分。

| 告警 | 判据 | 说明 |
|---|---|---|
| 累计出现过错误 | 最新有效累计值超过阈值 | 不是当前未解决问题数 |
| 已观测错误增长 | 同 epoch 的有效样本差值/覆盖时长超过阈值 | 明示采样范围，不宣称精确区间总量 |
| **采集失联** | 距上次有效快照超过配置的 stale 阈值 | 阈值应适配推送周期、采集耗时与网络裕量 |
| **日志统计不可用** | 连续多条 `available = 0` | 不能解释成系统健康 |

日志漏报、重启与无基线可能低估增量。服务端的队列错误/丢弃也须单独监控，
否则“返回 202”可能掩盖从未入库的问题。

## 3. 鉴权

> **服务端必须实现鉴权**，并**必须能生成 key 交给客户端（插件）使用**。
> 无鉴权的接收端意味着：任何能访问该端点的人都能伪造遥测数据、
> 撑爆你的存储、或用假数据污染你的监控。§8 检查清单里有对应条目。

插件不会替你决定鉴权机制 —— 它只是把配置里的键值对原样作为 HTTP 头发出：

| 配置项 | 作用 | 默认 |
|---|---|---|
| `exporter.auth_header_name` | 鉴权头**名称** | `"X-Api-Key"` |
| `exporter.auth_token` | 鉴权头**值**（令牌） | `""`（不发鉴权头） |
| `exporter.auth_headers` | 进阶：多个头 | `{}` |

### 3.1 Omphalos 管理后台生成 client key

服务端使用 CSPRNG（Python `secrets.token_urlsafe(32)`）生成 key，
数据库仅保存其哈希和显示前缀，不保存完整明文 key。不要用时间戳或普通随机数代替。

1. 在服务端管理后台为该 client 生成**独立 key**；不要多个 client 共用凭据。
2. 明文 key **只返回一次**，安全交给运维并粘贴到插件的 `exporter.auth_token`。
   不要把真实 key 放进本文、工单、截图或版本库。
3. 配置生产 TLS 端点与稳定实例标识，重载插件后进行 §8 的入库验收。

```toml
[exporter]
enabled = true
endpoint = "https://telemetry.example.com/ingest"
auth_header_name = "X-Api-Key"
auth_token = "PASTE_CLIENT_KEY_HERE"  # 替换为后台只显示一次的 key
instance_id = "bot-alpha"
```

**client 归属按 key 认领**，服务端不能信任报文中的 `instance_id`、`agent`
或自定义头作为授权身份。`instance_id` 是稳定展示与关联标识，不是鉴权凭证。
业务鉴权失败返回 202 仍必须拒绝业务写入；它不代表授权成功。

> ⚠️ **不要把 token 写在 URL 里**（`?token=xxx`）。
> 插件虽会脱敏自身的错误日志，但 URL 会出现在网络层与中间设备日志中。
> 用请求头。

### 3.2 Bearer Token

```toml
[exporter]
auth_header_name = "Authorization"
auth_token = "Bearer your-token"
```

### 3.3 多个头

```toml
[exporter.auth_headers]
X-Api-Key    = "your-key"
Authorization = "Bearer your-token"
X-Tenant     = "team-a"
```

适合多团队共用一个接收服务时区分来源。
**同名时 `auth_headers` 优先于 `auth_token`**（更细粒度的覆盖入口）。

> ⚠️ 配置里的密钥是**明文**存放的。确保 `config.toml` 的文件权限可控，
> 且备份策略不外泄。轮换密钥需改配置后 `/reload` 插件。
>
> ⚠️ **头名与头值都必须是 ASCII**（头名还须是合法 HTTP token）。
>
> 非 ASCII 时，插件会**跳过该鉴权头并打一条 ERROR 日志**（不再抛
> `UnicodeEncodeError`）。该错误**不计入**发送失败，但请求仍会发出——
> 只是不带鉴权头，于是你收到 401，连续 401 仍会退避并最终熔断。
>
> 排查线索：插件日志里那条 `鉴权头 ... 含非 ASCII 字符` 的 ERROR。
>
> ⚠️ **以下 6 个头会被剔除并告警**（插件固定 `Content-Type: application/json`）：
> `Content-Type`、`Content-Length`、`Host`、`Transfer-Encoding`、
> `Content-Encoding`、`Expect`。前两个由插件固定，后四个由 httpx 自动生成或
> 属于传输层语义，手动设置会造成请求走私或解析歧义。
> 其他自定义头（如 `X-Api-Key`、`Authorization`、`X-Tenant`）都会原样发出。
>
> ⚠️ **`auth_token` 留空 = 插件不发送独立鉴权头**（进阶 `auth_headers` 仍可提供凭据）。
> 生产服务端不得因此关闭鉴权：Omphalos 对缺失/无效 key 返回 202 但不写业务数据；
> 严格返回 401 的 demo 接收端则会触发失败计数，连续失败可熔断。
>
> ⚠️ **重复同名头取"第一个"**。若客户端或中间代理发了两个 `X-Api-Key`
> （如 `good,bad`），框架按**首个**取值判断：`good,bad` → 通过，
> `bad,good` → 401。不是"任一匹配即通过"。正常情况下插件只发一个，
> 但多了一层代理时值得知道。

### 3.4 当前**不支持**的方式

| 方式 | 状态 | 说明 |
|---|---|---|
| mTLS（客户端证书） | ❌ **不可用** | `httpx.AsyncClient` 未传 `cert=`，插件无法出示客户端证书 |
| 自定义 CA | ❌ **不可用** | 走系统信任链。自签证书必须装进 **Bot 主机的系统信任库** |
| 请求签名 / HMAC / nonce | ❌ 未实现 | 只有静态头，**抓包即可无限重放**。请在接收端自行做重放检测 |
| gzip 压缩 | ❌ 未启用 | 报文为未压缩 JSON |

## 4. 你该怎么响应（最重要的一节）

### 4.1 成功

**返回任意 2xx**（200/201/202/204 均可），插件即视为本次推送成功，
清零失败计数、推进外发周期。

```text
return Response(status_code=202)   # 202 Accepted 很合适
```

### 4.2 失败

**返回 4xx 或 5xx**（或直接不响应 / 超时），插件会：

1. 失败计数 +1；
2. 按指数退避推迟下一次外发（见 §6）；
3. 连续失败达 `max_consecutive_failures`（默认 5 次）→ **熔断暂停**。

**注意**：插件不区分 4xx 与 5xx。
即使你返回 `400 Bad Request`（报文其实有问题），它也会重试。
若报文有问题你不想被反复重试，**请返回 2xx 并把错误记在自己的日志里**，
或者返回 4xx 并在修复后用 `/telemetry reset-exporter` 恢复。

### 4.3 各状态码的实际后果

| 你返回 | 插件行为 | 建议 |
|---|---|---|
| `2xx` | 成功，继续 | ✅ 正常情况。**解析失败也请返回 2xx**（见 §7.2） |
| `401` / `403` | **算失败**，持续重试 | 密钥不对会导致持续重试直到熔断。修好后 reset |
| `3xx`（含 302/307） | **算失败**，且 httpx **不会跟随跳转**（`follow_redirects` 默认关） | 若挂在 SSO/OAuth 后面或反代做 HTTP→HTTPS 跳转，务必为该路径关闭跳转 |
| `404` | 算失败 | 路径不对 |
| `429` | 算失败，但**退避会替你限流** | 可用来做额外限流，配合退避效果更好 |
| `5xx` | 算失败 | 服务端问题 |
| 超时 | 算失败 | 见下方 `timeout_seconds` 的真实语义 |
| 连接被重置 / TLS 失败 | 算失败 | 插件不会崩，只会退避 |

> 框架用的是 `httpx` 的 `raise_for_status()`：**只有 200–299 才算成功**，
> 1xx/3xx/4xx/5xx 一律 raise。

### 4.4 `timeout_seconds` 不是墙钟上限

`httpx.Timeout(10)` 意味着 connect / read / write / pool **各自最多 10 秒**，
不是整个请求总共 10 秒。一个慢速滴流的端点可以远超你预期。

更隐蔽的一点：**它同时被复用为退避基数**
（退避 = `timeout_seconds × factor^k`）。把 `timeout_seconds` 从 10 调到 30
来迁就慢端点，会**同步**把首轮退避从 10 秒抬到 30 秒。

> 建议：接收端响应 P99 控制在 **3 秒以内**，让 `timeout_seconds` 保持默认 10。

> **一个反直觉但重要的点**：你返回 4xx 并**不能**让插件停止重试。
> 插件把所有非 2xx 一视同仁。如果你想「拒绝且不再重试」，
> 唯一办法是让它认为成功（2xx），或修好问题后人工 reset。

## 5. legacy 投递语义：at-most-once，且有缺口

> ⚠️ **这是本链路最容易被误解的地方，请务必读完。**

**插件不重放已尝试的快照。** 需要区分“采集完成但尚未尝试发送”与“实际 HTTP 尝试”：

| 阶段 | `llm_delta` 的处理 |
|---|---|
| 节流、退避、熔断或已有请求在途，本次未尝试 | 保留未尝试增量，合并到一个有界待发区间，不保存所有历史快照 |
| 实际尝试发送 | 用待发聚合替换 wire 中的 delta，发送前消费这份待发聚合 |
| 该尝试失败（超时、连接错误、非 2xx） | **丢弃，不回填、不重放**；后续推送只承载新的未尝试增量 |
| 插件重载/进程退出 | 内存待发状态不持久化，可能丢失；重新回扫的数据为 partial |

默认 60s 采集、300s 推送不会仅因节流就丢掉中间尚未尝试的增量；
这不是可靠重试队列。wire 快照仍以当次采集的 `collected_at` 形成 `dedup_key`，
但其 delta 可覆盖多个采集区间；本地历史保留原始采集快照，不被外发聚合改写。
旧快照调用不会消费更新的待发段；已经尝试过的 `collected_at` 不再用于新 HTTP 尝试。
同毫秒采集时间碰撞时，新段继续保留到具有新去重键的快照，避免同键承载不同增量。
人工 reset 清除退避/熔断状态，但不清除当前外发器的快照身份水位。
含 partial 或不连续区间的聚合仍须视为 partial，**整段不能并入精确净消耗**。

**链路仍是 at-most-once，且有缺口**：传输失败、采集/订阅缺口、重载和服务端
队列丢弃均不能靠自动补发恢复。缺口应暴露并告警，不是零用量，
更不能把遥测当作可靠计费/精确账单。各类指标的可加性见 §2.2。

### 5.1 幂等与 client 隔离

接收端须防御人工重放或代理重复投递。**去重作用域是 `(client_id, dedup_key)`**，
其中 `client_id` 由有效 key 绑定，不能取自报文。不得对 `dedup_key` 做全局唯一去重：
两个 client 可使用相同 `instance_id` 和采集时间，全局去重会误吞另一 client 的快照。

- 先验证 `dedup_key` 的类型与格式（`<非空实例标识>:<浮点时间戳>`，示例见 §7.1）。
  缺失、`bot:None` 等非法键不能作为恒定去重键；应明确拒绝业务写入或禁用该条去重，
  不得静默吞掉该实例的所有后续数据。
- 持久化与防重复写入应使用同一事务/唯一约束，不能先永久标记成功再尝试入库。
  内存队列的入队去重也不等于数据库已持久化。
- 验收：同 client + 同键只产生一条快照；不同 client + 同键各自保留。
- `instance_id` 可能含 `:`，不要直接 `split(":")`；将整个合法 `dedup_key`
  与 `client_id` 组成作用域键。保留期应覆盖接收方自己的重放风险，不能假设 TTL 一到就安全。

## 6. 重试与熔断的时间线

理解这个才能正确设置你的端点 SLA。

> **重要**：默认配置下 `exporter.interval_seconds = 300` 大于首次退避 10s，
> 所以退避阶梯在默认配置下**几乎观察不到** —— 每次失败后都要等满 300s
> 才再试（节流闸门叠加了退避）。5 次失败约 **20 分钟**后熔断。
> 若想让重试更快，把 `exporter.interval_seconds` 调小（如 30）。

### 6.1 退避序列

第 k 次失败后，推迟 `min(timeout_seconds × backoff_factor^(k-1), max_backoff_seconds)`：

默认配置（`timeout=10`, `factor=2`, `max_backoff=3600`）下：

```
失败 1 → 等 10s
失败 2 → 等 20s
失败 3 → 等 40s
失败 4 → 等 80s
失败 5 → 等 160s   ← 此时达到默认熔断阈值，停止外发
```

（若未熔断，序列继续：320s、640s、1280s、2560s、3600s 封顶。）

### 6.2 推送节流

无论成功失败，两次**发起请求**的间隔不小于 `exporter.interval_seconds`
（默认 300 秒）。失败也计入这个节流。

> ⚠️ **节流会掩盖退避**：默认 `interval_seconds=300` 大于首次退避 10s，
> 所以实际上第 k 次重试发生在 `max(300, 退避时长)`。
> 想要快速重试或快速熔断，把 `exporter.interval_seconds` 调小（如 30）。

### 6.3 熔断

连续失败达 `max_consecutive_failures`（默认 5）后**停止外发**，
直到人工干预：

- 在 Bot 聊天里执行 `/telemetry reset-exporter`；
- 或 `/reload telemetry_exporter`；
- 或重启 Bot。

> ⚠️ **熔断不会自动恢复，也不会做半开探测**。
> 这是刻意设计——避免端点长期故障时持续刷请求。
> 代价是：端点短暂抖动触发熔断后，即使已恢复也必须人工介入。

## 7. 你的端点应该怎么写

### 7.1 Omphalos 接收边界与后台消费

接入现有 Omphalos，而不是把一个内存队列 demo 当成生产服务：

1. 从 `X-Api-Key` 解析并验证服务端生成的 key，使用其绑定的 `client_id`；
   不用 `source.instance_id`、`agent` 或自定义租户头授权认领 client。
2. 校验报文。业务拒绝/格式异常返回 202，但**不写入正常业务数据**，
   并通过服务端错误/丢弃指标暴露原因。
3. 正常报文入接收队列后尽快返回 202。**内存入队不是落盘**，
   队列满、后台错误、进程退出等仍可能丢失数据。
4. 后台消费按 `(client_id, dedup_key)` 去重并持久化。应验收相同 client 的
   重复键不重复入库，而不同 client 的同名键互不吞数（§5.1）。
5. 结合队列 `errors` / `drop`、快照 `count` / `last_seen` 与查询真实值验收。
   HTTP 202、插件 `last_success_at` 或队列长度单独看都不能证明最终入库。

这里描述的是接入与验收契约，不是新的服务端 API，也不表示已完成
Docker、systemd、nginx 或 TLS 生产部署验证。

下面仅演示**格式守卫与 client 作用域的入队交接**，不是 Omphalos 源码，
也不是可直接上线的服务：凭据表是占位，队列在内存且没有后台消费者。
真正消费者须在持久化事务中用 `scope_key` 去重；不能把“入队”写成“落盘”。

```python
import re
from collections import deque
from typing import Any

from fastapi import FastAPI, Request, Response

app = FastAPI()
CLIENT_KEYS = {"EXAMPLE_ONLY_REPLACE_ME": "example-client"}
queue: deque[tuple[tuple[str, str], dict[str, Any]]] = deque()
metrics = {"errors": 0, "drop": 0}
_DEDUP_KEY_RE = re.compile(r"^.+:\d+\.\d+$")


@app.post("/ingest")
async def ingest(request: Request) -> Response:
    """仅演示接收边界；202 不表示鉴权通过或持久化完成。"""
    client_id = CLIENT_KEYS.get(request.headers.get("X-Api-Key", ""))
    if client_id is None:
        metrics["errors"] += 1
        return Response(status_code=202)  # 拒绝业务写入，不认领 client
    try:
        body = await request.json()
    except ValueError:
        metrics["errors"] += 1
        return Response(status_code=202)
    if not isinstance(body, dict) or not isinstance(body.get("payload"), dict):
        metrics["errors"] += 1
        return Response(status_code=202)
    key = body.get("dedup_key")
    if not isinstance(key, str):
        metrics["errors"] += 1
        return Response(status_code=202)
    if _DEDUP_KEY_RE.fullmatch(key):
        scope_key = (client_id, key)  # 不得仅用 key 做全局去重
        if len(queue) >= 1000:
            metrics["drop"] += 1
        else:
            queue.append((scope_key, body))  # 仅入内存，后台事务负责去重/入库
    else:
        metrics["errors"] += 1  # 非法键拒绝业务写入，不能当恒定去重键
    return Response(status_code=202)
```

#### 7.1.1 提取 `logs` 段（安全解析示范）

上面的代码把整份报文丢进队列。真正**入库/告警**时，请这样取：

```python
def extract_log_counts(payload: dict) -> dict | None:
    """提取 logs 段。取不到返回 None（= "未知"），**不要返回 0**。

    ⚠️ `None`（未知）与 `0`（确实没有）是两种完全不同的状态。
    把未知当 0，会在插件出问题时让你误判系统健康。
    """
    logs = payload.get("logs")
    if not isinstance(logs, dict) or not logs.get("available"):
        return None

    data = logs.get("data")
    if not isinstance(data, dict):
        return None

    def num(v):
        # ⚠️ 只接受真正的 int；bool 在 Python 里是 int 的子类，要排除
        return v if isinstance(v, int) and not isinstance(v, bool) else None

    return {
        "error": num(data.get("error")),
        "warning": num(data.get("warning")),
        "critical": num(data.get("critical")),
        "total": num(data.get("total")),
        "available": True,
    }
```

用法：

```python
counts = extract_log_counts(payload)
if counts is None:
    logging.warning("日志统计不可用（unknown）")   # ⚠️ 不是 "没有错误"
elif counts["error"]:
    logging.warning("实例累计报错 %s 条", counts["error"])
```

> `by_level` 一般**不需要**入库——顶层 `error`/`warning`/`critical`
> 已是权威值，而 `by_level` 的键是动态的（最多 32 个普通级别）。
> 只有当你确实要按级别分面统计时才存它。

### 7.2 必须遵守的几点

1. **尽快返回 2xx**。插件超时默认 10 秒，超时即算失败。
   **先返回 202，再异步处理**（入队 → 后台消费）——
   不要在请求里解析大报文、做重活。
2. **解析失败也返回 2xx**。报文不是你预期的格式，不代表接收端故障。
   返回 4xx/5xx 会触发持续重试直到熔断，反而让**所有**数据停止。
   记自己的日志就够了。
3. **鉴权失败要谨慎**。返回 401 会推进退避。若你的认证服务本身故障，
   会把插件一路推到熔断。可考虑返回 202 并把报文丢进"待鉴权队列"。
4. **逐段判断，先看键存不存在**。`payload` 里**并非每段都有 `available`**，
   直接 `seg["available"]` 会 KeyError → 500 → 熔断（见 §2.3）。
5. **不要把原始报文整体打进日志**。它含插件清单（暴露部署信息）、
   哈希标识符、技术栈版本。日志系统的访问控制通常比数据仓更弱。
6. **必须做请求体大小限制**，建议**≥ 2 MB** 并放在网关层
   （应用层超限会返回 413 → 算失败 → 熔断）。

> **实测报文体积**（Python 3.11 / httpx 0.28.1）：
>
> | `recent_limit` | `by_stream` 行数 | 报文大小 |
> |---|---|---|
> | 0 | 10 | 3.7 KB |
> | 200 | 40 | 88 KB |
> | 200 | 1000 | 287 KB |
> | 200 | 5000 | 1.13 MB |
>
> 主导项是 `by_stream` —— 框架的 `get_by_stream()` 是
> `GROUP BY stream_id` 且**没有 LIMIT**，行数等于窗口内出现过的全部聊天流。
> nginx 默认 `client_max_body_size 1m`，部分网关默认 100KB，
> **超限会返回 413/400 并一路重试到熔断**。

### 7.3 建议的响应头

插件不读取任何响应头，可自由设置。若做 OpenTelemetry 关联，
可以带上：

```
X-Request-Id: <你的请求 ID>
```

## 8. 完整接入检查清单

接收方（Omphalos）：

- [ ] `POST /ingest` 与插件 `endpoint` 一致，生产链路使用 **TLS**，无重定向依赖
- [ ] 管理后台为每个 client 生成独立 key，只返回一次的明文已安全交付
- [ ] 按 key 绑定/认领 client，不信任 `instance_id` 作为授权身份
- [ ] 业务拒绝、格式异常返回 **202**，但不写入正常业务数据；正常响应 P99 < 3 秒
- [ ] 理解 **202 ≠ 持久化**；检查队列 `errors` / `drop`，不只看 HTTP 状态
- [ ] 容忍未知字段/段；未知结构不硬解析为正常指标，不用 demo 的 401/400 代替生产策略
- [ ] 同 client 同 `dedup_key` 不重复入库；不同 client 同键各自入库
- [ ] `llm.summary` 不相加；非 partial delta 去重并校验覆盖后才相加；partial 不参与精确净消耗
- [ ] `logs` 同时区分累计显示与同 epoch 已观测差分，不宣称区间真实总数
- [ ] `available=false` 显示未知而不是 0；对长期不可用、失联单独告警
- [ ] stale 阈值覆盖实际采集/推送间隔、耗时与网络裕量，不能短于正常推送周期
- [ ] 请求体大小限制与实际报文容量匹配；不在日志中记录原始报文或令牌

发送方（插件侧）：

- [ ] `exporter.enabled=true`，配置 TLS `/ingest` URL、`X-Api-Key` 与有效 `auth_token`
- [ ] 设置稳定且无敏感信息的 `exporter.instance_id`；不共用其他 client 的 key
- [ ] 禁用不需要的本地 HTTP：`http_server.enabled=false`
- [ ] `collector.interval_seconds > 0` 用于定时上报；默认采集 60s、推送 300s
- [ ] `collector.collect_llm_delta=true`，接受初次/重载默认 5h 回扫的 partial 只作可见性
- [ ] `source_timeout_seconds` 与查询负载匹配，日志自检/delta 超时要独立降级
- [ ] HTTP 超时与退避设置合理；实际尝试失败不重放，熔断需人工 reset
- [ ] 不上传真实配置、`docs/client-config` 导出物或 keys，备份亦按机密管理

端到端验收（不能只凭客户端显示成功）：

- [ ] 推送后等待后台消费，确认该 client 快照 `count` 增长、`last_seen` 更新
- [ ] 查询真实 token/成本/日志值，核对原始区间、partial 与累计/观测差分口径
- [ ] 检查队列 errors/drop 与未知/降级标记；验证 client 间去重隔离
- [ ] 覆盖节流合并、实际失败不重放、重载 partial 与日志无基线场景

Docker、systemd、nginx 和 TLS 配置需在目标环境另行部署与验收；
本清单不是已完成部署或已通过联调的声明。

## 9. 内网部署建议

你提到插件可能在**内网**运行 —— 这其实是这个插件的常见形态：

| 场景 | 建议 |
|---|---|
| Bot 在内网，接收服务也在内网 | 直接配内网 URL，**无需开放插件自身的 HTTP 端点** |
| 需要限制出网 | 用防火墙只放行「Bot → 接收端」这一条，插件端点保持 `127.0.0.1` |
| 插件端点是否需要 | 默认**建议关闭**：`http_server.enabled = false`。它只在本地排查时开 |
| 跨网段 | 走 https；自签证书需在 Bot 侧配置 CA（本插件暂不支持自定义 CA，会走系统信任链） |

**结论**：内网部署下，把插件当纯粹的**数据产生方**，
你的接收服务是唯一的对外暴露面 —— 这样攻击面最小，也最符合遥测的原始意图。

## 10. 故障排查

| 现象 | 原因与处理 |
|---|---|
| 接收端没收到任何请求 | ① 检查 `exporter.active`（`/status`）；② **`collector.interval_seconds` 是否为 0**——为 0 时定时采集不启动，外发永不触发，但 `active` 仍显示 `true` |
| 收到但 `available: false` 很多 | 正常降级（框架未初始化或超时）。看 `reason` |
| 某段时间后突然没数据了 | 触发熔断了。查接收端日志，修复后 `/telemetry reset-exporter` |
| 明明端点正常却一直重试 | 返回了非 2xx。注意 **3xx / 401 / 403 / 404 也都算失败** |
| 收到 302/307 | 检查反向代理、SSO/OAuth 跳转中间件。httpx 不跟随跳转 |
| 收到无法解析的报文 | 返回了 2xx 但 body 不是预期结构（网关拦截页、健康检查页）。查自己的网关 |
| 数据里实例分不清 | 设置 `exporter.instance_id`（默认随机值重启即变） |
| 数量级明显不对（偏大/偏小） | 是否把**滑动窗口值**当增量累加了。见 §2.2 |
| 日志里有 `UnicodeEncodeError` | `auth_token` / `auth_headers` 里有非 ASCII 字符（头值必须 ASCII） |
| 解析报 KeyError | 假设了每段都有 `available`。见 §2.3 的对照表 |
| `logs` 段一直 `available: false` | 插件侧取不到日志计数（事件订阅失效或被框架清空）。**不是**"没有错误"——别当 0 处理。见 §2.4.1 |
| `logs.data.error` 一直是 0 | 确认插件侧 `collector.collect_log_counts` 没被关掉；也确认 Bot 真的没在报 error |
| `logs.data.by_level` 与顶层 `error` 不一致 | 正常：不该发生。`by_level["ERROR"]` 与顶层 `error` **恒等**。若不一致说明插件侧有 bug，请上报 |
| 插件日志里有 `外部端点地址` | 那是脱敏后的 `scheme://host/path`；完整 URL 与凭据不会出现在任何日志或响应中 |

## 11. 报文字段参考

完整的 `payload` 字段说明（每个字段的类型、含义、脱敏状态）见
[`API.md` §3](API.md#3-快照数据结构)。

本文档只覆盖**推送方向**的契约；`payload` 内部结构两边共用同一份定义。

### 11.1 快照顶层键速查

服务端**只关心这几个键**就能完成接入；其余段按需取用。

| 键 | 类型 | 必现 | 一句话说明 |
|---|---|---|---|
| `schema_version` | str | ✅ | 快照内容版本（与报文顶层 `schema` 是两回事） |
| `collected_at` | float | ✅ | 采集开始时刻（Unix 秒，浮点） |
| `duration_ms` | float | ✅ | 本次采集耗时（毫秒） |
| `instance` | obj | ✅ | 进程信息（Python 版本、平台）。**无信封，恒可用** |
| `llm` | obj | ✅ | LLM 请求统计（token / 缓存 / 成本 / 延迟）。内部各段有 `available` |
| `llm_delta` | obj | ✅ | 显式区间增量；仅去重且确认非 partial 的有效段可计净消耗 |
| `runtime` | obj | ✅ | watchdog / task_manager / stream_loop 统计。内部各段键是 `runtime.xxx` |
| `plugins` | obj | ✅ | 已加载插件名清单（**部署信息，慎记日志**） |
| `streams` | obj | ✅ | 聊天流。`running.count` = 当前活跃流；`bound_chatters.count` 只增不减 |
| `events` | obj | ✅ | 事件总线计数 |
| `logs` | obj | ✅ | 客户端 error/warning **累计条数**。见 §2.4 / §2.4.1 |
| `compliance` | obj | ✅ | 插件的不合规引用登记。**无信封，恒可用** |

> `logs` 段是**后加**的。若你的接收端写死了字段白名单做严格校验，
> 升级插件后会直接 4xx → 退避 → 熔断。**请按 §2.1.1 容忍未知字段。**

### 11.2 三个最常被用错的字段

| 字段 | ✅ 正确用法 | ❌ 错误用法 |
|---|---|---|
| `llm.summary.data.total_tokens` | 当**该时刻的窗口快照点**直接用/入库 | 每次推送累加进数据库（会重复计入 **60 倍**，倍数取决于 `window_hours` 与推送周期） |
| `streams.bound_chatters.count` | 当**历史触达面**参考 | 当活跃度（**只增不减**，跑过 500 个群的 Bot 此刻也显示 500） |
| `logs.data.error` | 当**累计值**入库；同 epoch 有基线差分只能表达已观测增长 | 把缺口链路差分宣称为精确新增，或把累计非零当成当前仍在报错 |

判断活跃度请用 `streams.running.count`；累计 `logs.data.error > 0` 只能说明
本次插件加载以来曾记录错误。判断近期增长须确认 `logs.available`、采样基线、
重置与覆盖范围；未知不等于零，计数也不代表问题尚未解决。

## 12. 可靠模式：telemetry-batch/2

本节是显式 `delivery.mode="reliable_v2"` 的接入说明，与前述 legacy 路径分开。
基于已批准的双方实施合同（`artifacts/telemetry-v2-contract.md`，位于宿主框架工作区，
**不随本插件仓库单独分发**）和当前客户端源码，
已完成本机隔离的双端联合检查，**不代表生产部署或生产环境验收已完成**；不修改核心 `src/`。

### 12.1 启用与迁移

- 默认仍是 legacy + `exporter.enabled=false`。v2 需同时选择模式、开启外发，
  配置 `delivery.server_url`（HTTPS origin/代理前缀，不含 `/ingest` 后缀）与有效凭据。
  HTTP 仅接受 loopback；禁止 URL 内嵌凭据、query/fragment，不跟随重定向。
- v2 目前仅使用 `exporter.auth_header_name` + `exporter.auth_token`，默认头 `X-Api-Key`；
  不读取 `auth_headers`。旧 endpoint、外发周期、熔断配置不驱动可靠路径。
  参数的精确类型、默认值、范围与可复制占位示例见 [`PARAMETERS.md` §8](PARAMETERS.md#8-delivery-显式可靠模式)。
- 重载时先停止旧 Hub/在途任务，v1/v2 互斥；不会静默向旧 `/ingest` 降级，也不会迁入旧待发聚合。
  首次读取当前源 ID 上界作基线，**不上传此前历史**。源初始不可用时先标 unknown/unavailable，
  待源可读再取当时基线，不能把这段期间说成完整覆盖。
- 默认 Spool 为工作目录下 `data/telemetry_exporter/outbox.sqlite3`。切换模式、换路径或重建源前
  必须核对未 ACK 数据；关闭 v2 不等于排空队列，legacy 也不会代发可靠批。

### 12.2 身份、来源与保密边界

- 服务端以有效 API key 解析 `client_id`，不接受 body 中伪造的 client 身份。
  `stream_id` / `source_epoch` 为持久的小写标准 UUID；`seq` 从 0 开始，
  `batch_id="{stream_id}:{seq}"`，`record_id="{source_epoch}:{source_record_id}"`。
  记录唯一性是 `(client_id, source_epoch, source_record_id)`，不能靠换 stream 重计。
- source epoch 与源游标在 Spool 中持久化，普通重启或换 key 不重置。
  当前检测到源 ID 倒退会停在 `source_state="reset_required"` 并标覆盖异常，
  **不自动换 epoch**；源重建/接管须人工核查，当前没有自动重建管理入口。
- **模型标识保留真实值**：`model_id` 来自实际 `model_identifier`，`model_name` 保留，
  `identity_mode="plain"`。客户端本地快照与 legacy 也始终按原值输出 `model_identifier` / `model_name`，
  不受兼容配置 `expose_model_identity` 支配。当前 `provider_id=null`：核心 `api_provider` 是 base URL，
  不能当作安全供应商别名；legacy 默认继续哈希该 URL。
- 本次“发起服务/调用功能”指 **`request_name`（请求名称）**，与 WebUI 使用同一源字段；
  已随逐请求明细采集、上报、持久化并展示。动态请求名沿用脱敏规则，常量命名局限见 README。
- `origin_plugin` / `origin_service` / `origin_component` 是独立的精确组件归属信息；
  当前源无可信来源列，因此均为 `null`，`attribution_status="unknown"`。
  不从 request_name 或任意 metadata 猜来源；这组字段未知不等于本次请求名称功能未完成。
- payload 禁止 prompt、response、日志正文、API key、供应商私有 URL 和内部路径；
  明细/模型标识必须走服务端受管理员 session 鉴权的逐条查询，不能由旧公开 API 旁路泄露。

### 12.3 固定观察窗与计量事实

anchor 为 UTC 整秒且被 300 整除；`window_start=anchor+seq*300`，
`window_end=window_start+300`，半开区间 **`[start,end)`**。
记录以 Spool 采样事务的 `observed_at_ms` 归窗，不以源 timestamp 作为请求开始时间回填。
`request_recorded_at_ms` 仅是源记录时间；迟到提交归后续观测窗口。
采样周期可配置，**不能改变 300s 窗口或合并跨窗明细来绕过容量限制**。

content 字段为 `protocol`、`stream_id`、`source_epoch`、`seq`、`batch_id`、
`window_start`、`window_end`、`payload`；payload 有且仅有：

| 字段 | 含义 |
|---|---|
| `semantic` | 固定 `committed_records_since_observation`，不是请求时间账单 |
| `records_complete` | true 表示该批**已观察**明细全部带齐，不保证源零遗漏 |
| `coverage` | `{status: complete/partial/unavailable, reasons: [短code]}`；首次 partial_start、重启、源失败/缺口均须保留 |
| `request_records` | 完整明细，按 source_record_id 排序，不做 Top-N 截断 |
| `aggregate_rows` | 同一批明细的 window/model/origin 三维完整聚合，不是第二份消耗 |
| `snapshot_metrics` | 白名单安全状态快照；当前保留 runtime/streams/logs/plugins/events/instance 与 llm.summary，不带旧分组/recent 或任意正文 |

明细含稳定 ID、模型/来源、请求名、成功/异常类型、延迟毫秒、retry_count、is_streaming、
输入/输出/总 token、缓存 read/miss/write、cost/currency 与质量标记。
`source_record_granularity="source_record"`，不能把 retry_count 虚构成逐 attempt 记录。
当前 `usage_status` / `cache_usage_status` 均为 `legacy_ambiguous`，
`cache_metric_basis="read_plus_miss"`；未知字段保留 null，不把核心默认 0 当作供应商可靠报告的 0。
cost 为非负规范十进制字符串或 null，currency 当前为 null，不当作跨币种账单。

聚合由同批记录计算，任何参与值未知时该项合计为 null；真实空集合计数/token/延迟为 0、cost 为 "0"。
window key 为 `all`，model/origin key 为维度值的规范 JSON 数组字符串，row_id 为维度/key 的 SHA256。
服务端须重算核对全部聚合，**不能把聚合再加到明细上**；ratio 应由兼容的有效分子分母派生。
快照中的窗口 summary 与累计 logs 仍不可跨批直接累加；源不可用的空批不是完整零用量。
可靠投递不补造源缺口，也不是精确计费保证。

### 12.4 注册与单写者

`POST /ingest/v2/streams` 注册 `{protocol,stream_id,source_epoch,anchor,window_seconds:300,writer_id,owner_token}`。
Spool 初建时生成 256bit 随机 owner token，私有持久化；writer_id 每次运行时启动生成，
同次注册重试沿用，不能收到 fenced 后换 ID 抢回。

服务端注册回传绑定字段、`fence_term`、`next_expected_seq`、`applied_through_seq` 和 `limits`。
同 owner/同 writer 幂等；同 owner 的显式新 writer 登记增加 term 并围栏旧 writer；
旧 writer 重放不得复活，不同 owner/绑定冲突必须人工处理。
后续数据写入带 client 鉴权头以及 `X-Telemetry-Owner`、`X-Telemetry-Writer`、`X-Telemetry-Fence`。
回执 GET 同样需要 client/owner 鉴权；客户端发送当前 writer headers。

本地进程排他锁是第一道防线，服务端持久 fencing 是第二道。
复制同一 Spool 秘密并主动启动两个实例仍可能互相围栏，必须报警处理；
**没有租约过期抢占或心跳续租计量资格**。密钥、owner、session、challenge 不能写日志。

### 12.5 编码、上传与 limits

canonical JSON 为 `json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')`，
不含 BOM/换行，拒绝重复键/未知字段/浮点/NaN/Infinity；时间和计数是整数，排除 bool，
跨语言安全上限 `2^53-1`。SHA256 为小写 64 位十六进制，覆盖**完整 content 字节**，不是仅 payload。
冻结的字节与摘要落盘后重试不能重写。

| 请求 | 接入含义 |
|---|---|
| `POST /ingest/v2/batches` | 小批 `{content, payload_sha256}` |
| `PUT /ingest/v2/streams/{stream_id}/batches/{seq}/manifest` | 声明 content 大小、整体摘要及按序分片长度/摘要 |
| `PUT .../parts/{index}` | 连续切片的原始字节，`application/octet-stream`；同片幂等，不同内容冲突 |
| `POST .../commit` | `{payload_sha256}`；完整拼接、核验后才可产生整批 stored 回执 |
| `GET .../receipt` | 对账回执；incomplete/missing_parts/404 都不是 ACK |

当前客户端上限：单请求 1 MiB、单片 256 KiB、整批 64 MiB、最多 256 片、manifest 32 KiB。
注册 `limits` 的 `single_bytes` / `part_bytes` / `max_content_bytes` / `max_parts` / `manifest_bytes`
与这些上限**取较小值**，不能无限扩大。服务器等待池/准入容量是接收端配置，不是插件 delivery 字段。
当前上传重试可重新发送 manifest 和全部分片再 commit，不依赖缺片查询优化；
part receipt **不允许**回收任何整批未确认内容。
超限进入 HELD/容量背压并通过状态告警；不截明细、不改已冻结内容，不扩大窗口。

### 12.6 stored ACK 不等于 applied

整批只有 HTTP **200/201** 且 JSON 回执匹配以下全部字段才确认：
`protocol`、`stream_id`、`seq`、`batch_id`、`payload_sha256`、
`status=stored|already_stored`、`ordering_state=applied|waiting_predecessor|pending_apply`、
`applied_through_seq`、`missing_expected_seq`（可 null）。

- **stored 才是客户端回收条件，不等 applied**。服务端必须在批次/staging/身份占用/receipt 的
  WAL + FULL 事务提交后才回执；客户端校验后在 Spool 事务中登记 ACK 并回收 content，保留回执元数据。
- B 先到可以 stored，但 `waiting_predecessor` 等 A；不能以最大 seq 推进应用水位。
  后台依序原子应用明细/聚合/游标，缺一 client 的批不能堵其他 client。
- 同 seq/hash 重传返回既有回执；不同 hash 冲突。同一记录跨批重复占用须拒绝，不能吞明细再照加聚合。
  stored 未 applied 的内容/去重身份不能 TTL 清理，接收端重启须恢复未应用工作。
- **202、204、HTML、缺字段/身份或 hash 不匹配、3xx 均不确认**，客户端保留批次。
  禁止“解析失败也 2xx”的 legacy 接收策略；旧 `/ingest` 的 202 永远不是 v2 ACK。

| 情况 | 当前客户端动作 |
|---|---|
| 429 / 5xx / 断网 / 总超时 | 持久记录批次尝试与下次重试时间；指数退避抖动，尊重更长 Retry-After；不按旧失败次数熔断 |
| 401 / 403 或缺少/非法本地凭据 | 共享凭据暂停，数据与心跳都停发；保留 Spool；需人工重试已加载凭据 |
| 409 / 410 / 413 / 422，或本地批次/容量协议校验失败 | 对应批/注册 HELD，内容不变；需核查，不能自动删除/跳 gap |
| writer_fenced / server_fenced | 暂停并保留相关批，不能自动换 writer 抢回 |
| 其他非 ACK 响应（含 202/3xx/404）或回执格式不匹配 | 保留数据、按重试路径处理，不跟随跳转、不降级 v1 |

注册的重试等待在运行时内存，批次重试状态持久化；崩溃后的 inflight 批恢复待发，
仍用同一冻结内容。本地 ACK/退避写回遇短暂锁错误时保留自有结算责任，下一 tick 优先重试；
不得把未结算 inflight 永久遗忘，也不扫描抢占其他正常在途任务。
HELD 批不会自动解除，但不阻止其他可发送批被 stored；
接收端仍可能因缺前序而等待应用。

### 12.7 独立 nonce 心跳

流注册后，`POST /ingest/v2/heartbeat/session` 获取 session/challenge，
**握手本身不刷新 alive**。`POST /ingest/v2/heartbeat` 使用一次性 challenge、单调 heartbeat_seq、
当前样本与 writer headers；服务端验证未用/未过期 nonce 后才刷新接收时间并返回下一 challenge。
默认 **30s 周期 / 120s TTL**；心跳总 HTTP 截止默认/最大 5s，数据每请求默认/最大 10s。

- 心跳有独立 task、HTTP 连接池/信号量，只读取轻量状态缓存，**不等源查询、Spool I/O、批次上传或应用**。
  仍需有效注册/凭据/writer；独立不是绕过鉴权围栏。
- 不入 Spool、不重放旧样本。响应丢失、session/nonce 过期或明确 409 时重新握手；
  旧 nonce 不能刷新 alive。fenced 则暂停，不重建 writer 自动夺回。
- health 中 watchdog/loop/collector 的 bool/null 表示各自已知状态，null 不是 healthy。
  watchdog/loop 缓存按本地单调时钟在120秒后过期为null；source reset后仍走轻量内存状态刷新，
  不能因明细暂停而永远发送旧true。collector_running指任务仍存活（含休眠），不是正在执行查询。
  delivery 只带 outbox 批数/字节、最旧未 ACK 时间、最近观察窗与缓存 applied 水位。
- 服务端重启后 current alive 应为 unknown/reconnecting，不能把历史接收记录当实时存活。
  历史写入失败影响历史 coverage，不应改写计量账；服务端整体不可达时客户端状态为未知。

### 12.8 受权管理查询与告警

接收端管理面提供 `/admin/api/v2/clients/{id}/requests`、`/aggregates`、`/batches`、`/delivery`，
**每次查询须校验管理员 session 与 client 访问边界**，尤其逐条明细和真实模型标识。
这些是接收端 API，**不是插件本地新增路由**。必须读取持久表并分页；页大小不超过 200，
使用服务端返回的 cursor/分页信息继续，不把一次请求当全量。

管理列表使用 **`data` / `meta` 信封**；request 项的业务明细位于 **`data[].record`**，
aggregate 项的指标位于 **`data[].aggregate`**，不能假定是平铺记录或 `items` 顶层键。
具体 cursor、窗口/模型/来源过滤参数与 meta 字段以接收端当前 API 为准；
这里仅说明接入方向，不复制服务端实现或编造未核对的参数名。
来源 unknown 与质量标记必须和真实记录同时展示；查询 applied 事实时要另查 batch/delivery，
不能因已 stored 但尚待前序的记录未进入应用视图就判定丢失。

客户端 `/status` / Service / 命令的结构见 [`API.md` §2.5.1](API.md#251-可靠模式的-delivery-状态)。
对 overcapacity、held_batches、最旧未确认时间、凭据暂停、fenced、source_reset_required 告警。
`/telemetry reset-exporter` 仅人工调用 `resume_credentials`：不解围栏/HELD，不自动读取新 key，
不代表发送已经恢复。实际改 key 需重载，并保留同一 Spool/source epoch。

Spool 默认预算 512 MiB，预留 16 MiB 给 ACK/回收事务；实际写连接 WAL + FULL、排他进程锁。
超容量保持现有数据并背压，不删除未 ACK 内容；底层物理满盘下不能保证还能写回执。
数据库、WAL/SHM、锁文件及备份按私密运行数据管理，含 owner 秘密和真实模型信息；
Windows 须自行配置 ACL，不能把 POSIX mode 当作跨平台权限保证。
清理/迁移前先停写并核对未 ACK 和服务端待应用数据，禁止删库“复位”、在线克隆或自动跳 gap。
当前没有自动 owner 轮换、源 epoch 重建、毒批解除或流退役管理流程。

### 12.9 接入验收清单（待实际验证，不是完成记录）

- [ ] 丢 ACK、断网与进程重启后同内容重传，stored 才本地 ACK；202/HTML/错误身份不得确认
- [ ] 同 hash 幂等、异 hash 冲突、记录跨批占用拒绝；B 先 stored 等 A 后应用，其他 client 不被阻塞
- [ ] 分片缺失/重传/commit，接收端未完整 part 被回收后可重传；仅分片回执不释放客户端整批
- [ ] 观察窗 300s、首次 partial、有效零窗与 unavailable 分开；完整明细与各维度聚合逐项核对
- [ ] WAL/FULL 与事务前后崩溃恢复、Spool 超限背压；没有未 ACK 删除或 source 水位先行
- [ ] 持久重试、401/403 暂停、409/422 HELD、fencing 不自动抢回；源倒退不自动换 epoch
- [ ] 源/上传/应用阻塞时独立心跳仍可工作；旧 nonce 不刷新 alive，重启后历史不冒充实时状态
- [ ] 逐请求分页 data/meta 和 record/aggregate 嵌套真实可查；真实模型 ID 与 unknown 来源仅在受权管理面可见
- [ ] 无 prompt/response/logbody/key/private URL 泄漏；保留 README 所列 Router ERROR 与退出末尾日志计数限制

可靠模式不消除核心未排空日志事件任务的退出警告，也不消除冷启动重复 Router 挂载 ERROR；
这些是遗留框架边界，与新增可靠批次/心跳能力分开验收。

