# 接收方接入指南（telemetry_exporter → 你的端点）

本文档面向**接收方**：你要搭建一个端点，让 Neo-MoFox 的 `telemetry_exporter`
插件把遥测数据**推送给你**。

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
  "schema": "1.0.0",
  "source": {
    "instance_id": "bot-alpha",
    "agent": "mofox-bot"
  },
  "sent_at": 1792207073.652,
  "dedup_key": "bot-alpha:1763234567.89",
  "payload": {
    "schema_version": "1.0.0",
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
| `schema` | str | 报文（而非 payload）的结构版本，当前 `"1.0.0"` |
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

两者当前都是 `"1.0.0"`，但**各自独立演进**。
本轮新增的 `logs` 段就属于 `payload` 内部的新增字段——
`payload.schema_version` 仍是 `"1.0.0"`，因为它**没有改变任何既有字段的语义**。

#### 服务端的处理规则

| 情况 | 该怎么做 | 常见错误 |
|---|---|---|
| `payload` 里有你不认识的**字段** | **忽略它**即可 | ❌ 遇到未知字段就返回 4xx → 插件退避到熔断，所有数据全停 |
| `payload` 里有你不认识的**段**（如未来的 `xxx`） | **忽略整个段** | ❌ 写死字段白名单做严格校验 |
| `schema` 是你不认识的**次版本**（如 `1.1.0`） | **仍返回 2xx**，把报文**原样落盘**不解析 | ❌ 返回 4xx 拒绝 → 插件熔断 |
| `schema` 是你不认识的**主版本**（如 `2.0.0`） | 见下方「跨主版本：两种取舍」 | ❌ 未经思考就选一边 |
| `type` 不是 `"telemetry.snapshot"` | **仍返回 2xx**，按 `type` 分发到别的处理器 | ❌ 返回 400 |
| `payload` 不是对象 | **仍返回 2xx**（见下方脚注） | ❌ 返回 400 |

> **脚注：参考实现对"确实无法处理"的几项返回的是 400，不是 2xx。**
> `demo_receiver/server.py` 对未知 `type`、`payload` 非对象、跨主版本 schema
> 都返回 **400**——它选的是"看得见的失败"策略（理由见 `demo_receiver/README.md`
> 的「报文契约校验」一节）。本表写的是"更宽容"的推荐做法。
> **两种都成立，但你要明确选一种，并让你的实现与文档一致。**
> 特别注意：返回 4xx 会让插件退避并最终**熔断**（且不自动恢复），
> 代价是**所有**数据停止，而不只是少一份。

> **核心原则：你的接收端是"尽力存储"而非"严格校验"。**
>
> 报文看不懂 **≠** 接收端故障。返回非 2xx 会让插件把这次推送判为失败，
> 退避、最终熔断——**你的所有数据会同时停止**，而不是只少一份。
> 正确做法：**优先返回 2xx**，把看不懂的报文原样落盘或丢进"待处理"队列，
> 让人事后排查。

#### 跨主版本：两种取舍，选一种并想清楚

跨主版本（如 `2.0.0`）意味着**结构可能彻底不兼容**（字段被删、语义被改）。
这时有两种都说得通的策略，**你必须明确选一种**：

| 策略 | 做法 | 代价 | 适合 |
|---|---|---|---|
| **A. 照存不解析** | 返回 2xx，把报文原样落盘，交给离线任务/人工处理 | 你暂时看不懂这批数据；但**推送不中断** | 推送周期短、不能停数据流 |
| **B. 明确拒绝** | 返回 4xx，让插件退避并最终熔断 | 数据流**暂停**，直到你升级接收端 | 你宁可"看得见的失败"，也不愿"看不懂的数据被当成正常数据存下来" |

> ⚠️ **策略 B 的代价常被低估**：返回 4xx 后，插件会退避
> 10s → 20s → 40s → 80s → 160s，第 5 次失败即**熔断**，
> 且**熔断不自动恢复**——必须人工 `/telemetry reset-exporter`。
> 在此期间，你的接收端会**一条数据都收不到**。
>
> 如果你选 B，请确保有监控能告警"推送已熔断"。

参考实现（[`demo_receiver/server.py`](../../demo_receiver/server.py)）选的是 **B**：
同主版本的新版本 → 照存 + 告警；跨主版本 → 400。
`demo_receiver/README.md` 的「报文契约校验」一节写明了这是**刻意的取舍**。
若你的推送周期很长，更应改成 A。

#### 想知道"对方是不是升级了"怎么办

把 `schema` 和 `payload.schema_version` **一起存下来**。
收到不认识的版本时，你能在库里看到"某个实例从 1.0.0 变成了 1.1.0"，
而不是面对一堆"突然多出来的字段"却不知道来源。

参考实现（[`demo_receiver/server.py`](../../demo_receiver/server.py)）的做法是：
已登记的版本 → 照存；同主版本的新版本 → **照存 + 告警**（提示你该核对字段了）；
跨主版本 → 返回 400（那才是真的无法处理）。

### 2.2 ⚠️ 计数语义：滑动窗口，不是增量

**这是最容易造成数量级错误的地方。**

`payload.llm.*` 全部是**滑动窗口聚合值**，不是"自上次推送以来的增量"。
窗口长度见 `llm.summary.data.window_hours`（框架默认 **5 小时**，可由
`config/core.toml` 的 `[llm_stats].window_hours` 调整——**别假设是常数**，
直接读报文里这个字段）。

**错误做法（会导致系统性低估）**：

```text
# ✗ 错：把窗口值当增量累加
db.insert(tokens=body["payload"]["llm"]["summary"]["data"]["total_tokens"])
```

按 300s 推送一次、5h 窗口算，同一批 token 会被重复计入 **60 倍**。

**正确做法**：把窗口值当作**该时刻的快照点**直接使用；或按 `collected_at`
取点画时间序列。**永远不要跨报文做差分** —— 因为本链路
at-most-once 有缺口（§5），差分结果毫无意义。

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

> ⚠️ **不要跨报文做差分。**
> 与 §2.2 的 LLM 窗口值同理：本链路 at-most-once 有缺口，
> 相邻报文的差值既可能漏计也可能重复，差分不可信。
> 正确用法是把它当作**该时刻的累计快照点**直接入库画时间序列。

> ⚠️ **本段不含日志内容。**
> 只有条数，没有消息文本、logger 名或元数据——日志正文可能含用户数据
> 与本机路径，不会随报文出境。

#### 2.4.1 服务端该怎么用这一段

`logs` 是**运维健康度信号**，最常见的用法是**告警**，而不是入库做趋势图。

| 你想做什么 | 怎么做 |
|---|---|
| 告警"这个 Bot 一直在报错" | 存每条报文的 `logs.data.error`，**按时间顺序看绝对值**；阈值用绝对值（如 `error > 50`） |
| 展示"错误数趋势" | 把 `logs.data.error` 当**快照点**入库画时间序列，**不要**把相邻两条相减 |
| 判断"有没有问题" | `available: true` 且 `error > 0` → 有过错误；`available: false` → **取不到**，不是"没有错误" |

> ⚠️ **`available: false` 与 `error: 0` 完全是两回事。**
> 前者是"取不到数据"，后者是"确实没有错误"。
> 把 `available: false` 当成 0 处理，会让你在插件出问题时**误判系统健康**。
> 正确做法：把 `available: false` 渲染成"未知"，并对"长期取不到"单独告警。

> ⚠️ **累计值不能直接做"新增错误数"告警。**
> 某实例的 `error` 从 120 涨到 130，说明**累计多了 10 条**。
> 但这 10 条**可能跨了几天**（取决于推送周期与插件运行时长），
> 你无法据此判断"刚刚爆发了 10 个错误"。
> 要做增量告警，请看**你入库的时间序列斜率**，而不是报文差分。

##### 建议的存储方式

`logs` 段的字段都是**标量**，建议按"每实例 + 每时刻一行"存：

```sql
CREATE TABLE log_counts (
    instance_id    TEXT    NOT NULL,  -- body["source"]["instance_id"]
    collected_at   REAL    NOT NULL,  -- payload["collected_at"]
    received_at    REAL    NOT NULL,  -- 你自己的入库时刻
    error_count    INTEGER,           -- payload["logs"]["data"]["error"]
    warning_count  INTEGER,           -- payload["logs"]["data"]["warning"]
    critical_count INTEGER,           -- payload["logs"]["data"]["critical"]
    total_count    INTEGER,           -- payload["logs"]["data"]["total"]
    available      INTEGER NOT NULL   -- payload["logs"]["available"] ? 1 : 0
);
CREATE INDEX idx_log_counts_instance ON log_counts (instance_id, received_at);
```

`available` 单独存一列很关键：它是"这条记录到底有没有数据"的标志，
不要用 `error_count IS NULL` 代替（两者语义不同：一个是取不到，
一个是取到了但为 0）。

##### 告警建议

| 告警 | 判据 | 说明 |
|---|---|---|
| 该实例在报错 | `available = 1 AND error_count > 0` | 绝对值阈值，按你的容忍度定 |
| 错误在累积 | 最近 N 分钟的 `error_count` 单调上升 | 看趋势，不要看差分 |
| **采集失联** | 距上次 `received_at` 超过 N 个推送周期 | 这条**比错误数更重要** |
| **日志统计不可用** | 连续多条 `available = 0` | 说明插件侧订阅出问题，**不是**"系统没问题" |

最后两条经常被忽略。插件的 `logs` 段拿不到值时（如内核事件订阅失效），
会**诚实地报 `available: false`**——如果接收端把它当 0 处理，
最需要报警的时候反而没有信号。

##### 存储成本

`logs` 段很小（**几十字节**），远小于 `llm.by_stream` 等段。
即使每 30 秒存一行、10 个实例，一年也就约 1000 万行 / 几百 MB，
不是你的容量瓶颈。真正需要控制体积的是 `llm.by_stream`（见 §7.2）。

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

### 3.1 静态 Token（推荐，最简单）

**服务端**生成 key（示例用 Python 标准库，无需第三方依赖）：

```python
import secrets

def generate_api_key() -> str:
    """生成 32 字节随机 key（URL-safe，可直接放进 TOML 字符串）。"""
    return secrets.token_urlsafe(32)
```

> ⚠️ 必须用 `secrets`（CSPRNG），**不要用 `random`**——这是凭据，
> 可预测的伪随机数等同于没有鉴权。

把生成的 key 交给运维，配置到**插件**：

```toml
[exporter]
enabled = true
endpoint = "https://telemetry.example.com/ingest"
auth_header_name = "X-Api-Key"
auth_token = "服务端生成的 key"
```

你的端点校验该头即可：

```python
if request.headers.get("X-Api-Key") != EXPECTED_KEY:
    raise HTTPException(status_code=401)
```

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
> ⚠️ **`auth_token` 留空 = 插件不发送任何鉴权头**。此时你的端点**必须也不校验**，
> 否则每次推送都 401，连续 5 次即熔断且不会自动恢复。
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

## 5. 投递语义：at-most-once，且有缺口

> ⚠️ **这是本链路最容易被误解的地方，请务必读完。**

**插件不做任何重放。** 每次推送携带的都是在那一刻**新采集**的数据
（`hub.py` 每次 tick 都重新 `collector.collect()`）。
推送失败时，该快照**直接丢弃**，下一次是**全新的一份**。

因此：

| 你必须知道的 | 说明 |
|---|---|
| 链路性质 | **at-most-once**，且**有缺口** |
| 失败会补发吗 | **不会**。失败即丢失该时点数据 |
| `dedup_key` 会重复吗 | 几乎不会（每份快照 `collected_at` 不同）。它只是**防御性**去重键 |
| 能靠重试补数吗 | **不能**。不要设计任何依赖补发的逻辑 |
| 指标怎么算 | 直接用窗口值，**不要跨报文做差分或累加** |

**接收方应把本链路当作"带缺口的采样流"**：任何一段时间没有数据都是正常的
（端点故障、熔断、插件未采集），而不是"数据丢了需要补"。

### 5.1 幂等（防御性，非必需）

虽然实际几乎不会重复，但网络层重传、或人工重复触发 `/collect` 都可能
产生重复。用 `dedup_key` 做一层防御：

```python
# body 是已解析的报文
dedup_key = body["dedup_key"]
ok = redis.set(f"tel:{dedup_key}", 1, nx=True, ex=86400)
if not ok:
    return Response(status_code=202)   # 重复，确认成功即可
```

- 键：`dedup_key`（格式 `<instance_id>:<collected_at>`）
- **注意**：先持久化成功，再落去重键；反之会在崩溃时丢数据
- TTL 24 小时足够
- `instance_id` 是配置的自由文本，可能含 `:`。**不要**直接 `split(":")` 解析
  `dedup_key`，整体当键用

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

### 7.1 最小可用实现（FastAPI）

要点：**校验 → 入队 → 立刻返回 202**。请求内绝不做重活。

```python
import json
import logging
import secrets

from fastapi import FastAPI, HTTPException, Request, Response

app = FastAPI()

#: 鉴权头名——必须与插件的 exporter.auth_header_name 一致
AUTH_HEADER = "X-Api-Key"
#: 鉴权 key——用 secrets 生成，不要写死（见 §3.1）
EXPECTED_KEY = secrets.token_urlsafe(32)

#: 换成你的 MQ / 后台任务设施
queue: list[dict] = []

# 内存去重（生产建议 Redis；这是防御性的，实际几乎不会命中）
seen: set[str] = set()

#: dedup_key 的合法格式：<instance_id>:<collected_at 浮点数>。
#: ⚠️ 格式非法的 key（如 "bot-x:None"）**不能**拿去重——它对同一实例的
#: 每份快照都相同，去重会把该实例后续所有快照静默丢弃。
import re
_DEDUP_KEY_RE = re.compile(r"^.+\:\d+\.\d+$")

#: 你已完全理解的报文 schema 版本。
#: 未登记的版本走"照存 + 告警"，不拒绝（见 §2.1.1）。
KNOWN_SCHEMAS = {"1.0.0"}


def _is_same_major(schema: str, known: str = "1.0.0") -> bool:
    """判断两个 semver 是否同主版本。解析不了就当作**不同**（更保守）。

    只有在你想区分「同主版本的小版本升级」与「跨主版本的破坏性变更」、
    并对两者采取**不同**处理时，才需要这个函数——例如：

        if _is_same_major(schema):
            queue.append(body)          # 小版本升级：照存 + 告警
            return Response(status_code=202)
        return JSONResponse(              # 跨主版本：明确拒绝（策略 B）
            {"ok": False, "error": "unsupported schema"}, status_code=400
    """
    import re

    m = re.match(r"^(\d+)\.(\d+)\.(\d+)$", str(schema))
    n = re.match(r"^(\d+)\.(\d+)\.(\d+)$", known)
    return bool(m and n and m.group(1) == n.group(1))


@app.post("/ingest")
async def ingest(request: Request):
    # 1) 鉴权：失败返回 4xx 会被插件当"发送失败"反复重试并最终熔断，
    #    所以认证服务异常时应返回 2xx 或短暂挂起，避免污染退避状态。
    #
    #    头名从配置来（与插件的 exporter.auth_header_name 对应），
    #    不要用 Header(default=None) 把头名写死——那样插件换了头名就收不到。
    #    用 secrets.compare_digest 做常量时间比较，避免时序侧信道。
    provided = request.headers.get(AUTH_HEADER)
    if not provided or not secrets.compare_digest(provided, EXPECTED_KEY):
        raise HTTPException(status_code=401)

    raw = await request.body()
    try:
        body = json.loads(raw)
    except Exception:
        # 报文解析不了不代表接收端坏了；仍返回 2xx，避免触发无谓重试
        logging.warning("收到无法解析的报文: %s", raw[:200])
        return Response(status_code=202)

    # 2) 未知 type / 未来 schema：落盘不解析，仍返回 2xx
    if body.get("type") != "telemetry.snapshot":
        logging.info("忽略未知 type=%s", body.get("type"))
        return Response(status_code=202)

    # 2b) 未来 schema 版本：同样落盘不解析，仍返回 2xx。
    #     ⚠️ 不要因为"看不懂"就返回 4xx——那会让插件退避到熔断，
    #     你的**所有**数据同时停止，而不是只少一份。
    #     已登记的版本才做严格校验；未登记的当"未来的自己"处理。
    #     （本例实现的是**策略 A：照存 + 202**。参考实现 server.py
    #      选的是**策略 B：跨主版本返 400**。二者皆可，但要选一种。）
    payload = body.get("payload")
    if not isinstance(payload, dict):
        logging.info("payload 不是对象，落盘不解析")
        return Response(status_code=202)

    schema = body.get("schema")
    if schema not in KNOWN_SCHEMAS:
        # 未登记的 schema。
        # ⚠️ 这里有**两种**都说得通的策略（见 §2.1.1），必须明确选一种：
        #   A) 照存不解析、返回 2xx —— 推送不中断（推荐给推送周期短的场景）
        #   B) 返回 4xx、让插件退避熔断 —— 看得见的失败（参考实现选的是 B）
        # 下面实现的是 A。若你想改成 B，把 return 换成 4xx 即可，
        # 但请记得：熔断**不会自动恢复**，需人工 reset。
        logging.warning("未登记的 schema=%s，已落盘待人工核对", schema)
        queue.append(body)     # 原样落盘，人工/离线任务处理
        return Response(status_code=202)

    # 3. 去重：同一份快照重复投递时只入队一次。
    #    ⚠️ 只对**格式合法**的 dedup_key 去重——格式非法的（如 "bot:None"）
    #    对该实例的每份快照都相同，拿它去重会把后续快照全部静默丢弃。
    #    合法格式：<任意非空>:<浮点数>，例如 "bot-alpha:1763234567.89"。
    key = body.get("dedup_key", "")
    if _DEDUP_KEY_RE.fullmatch(key) and key not in seen:
        queue.append(body)          # 换成你的 MQ 写入
        seen.add(key)
    elif key and not _DEDUP_KEY_RE.fullmatch(key):
        # 格式非法 -> **不去重**，照常入库
        logging.warning("dedup_key 格式非法，跳过去重: %r", key)
        queue.append(body)

    return Response(status_code=202)   # 尽快返回，别让插件超时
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

接收方：

- [ ] 端点为 `POST`，路径与插件 `endpoint` 配置一致
- [ ] 生产环境使用 **https**（自签证书须装进 Bot 主机信任库；插件不支持自定义 CA）
- [ ] **已实现鉴权**（静态 token / Bearer / 自定义头；**mTLS 不可用**）
- [ ] **能生成随机 key 交给客户端使用**（用 `secrets` 等 CSPRNG，**不要用 `random`**）
- [ ] **密钥放在请求头，不是 URL**；且头值必须是 ASCII
- [ ] 返回 **2xx**（建议 202），且响应 P99 < 3 秒
- [ ] **解析失败也返回 2xx**，不要用 4xx/5xx 表达"看不懂"
- [ ] 解析用 `.get()` 防御，**不得假设每段都有 `available`**
- [ ] **容忍未知字段与未知段**：不认识的字段/段一律忽略并**返回 2xx**（见 §2.1.1）
- [ ] 对**跨主版本 schema** 明确选一种策略（A 照存 / B 拒绝），
      并知道选 B 会导致**熔断且不自动恢复**
- [ ] 理解这是 **at-most-once 有缺口**链路，**不依赖重试补数**
- [ ] 指标用**窗口值**直接用，**不跨报文差分或累加**
- [ ] `logs` 段的 `available: false` 渲染成"**未知**"而非 0（见 §2.4.1）
- [ ] 对"连续多条 `available = 0`"与"采集失联"**单独告警**（比错误数更重要）
- [ ] 请求体大小限制按 **MB 级**设置，放在网关层
- [ ] **不记录原始报文**（含插件清单、哈希标识、技术栈版本）
- [ ] 监控：按 `source.instance_id` 的 `last_seen` 静默告警
- [ ] 容忍 `instance_id` 每次重启/重载变化（默认随机）
- [ ] `instance_id` 全局唯一（两台 Bot 配同值会导致数据静默混同）

发送方（插件侧配置）：

- [ ] `exporter.enabled = true` 且 `endpoint` 非空
- [ ] **`collector.interval_seconds` 不为 0**（为 0 则永不外发，但 `/status` 仍显示 `active: true`）
- [ ] 设置 `exporter.instance_id`（需跨重启追踪时，且必须唯一）
- [ ] `exporter.interval_seconds` 与你的容量匹配（默认 300 会掩盖退避）
- [ ] `exporter.timeout_seconds` 保持默认（调大会同步放大首轮退避）
- [ ] 理解熔断需人工 `/telemetry reset-exporter`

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
| `logs.data.error` | 当**累计值**入库画时间序列 | 跨报文相减求"新增错误数"（缺口链路，差分不可信） |

判断活跃度请用 `streams.running.count`；判断"有没有在报错"请用
`logs.data.error` 的**绝对值**（并确认 `logs.available` 为 true）。

