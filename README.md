# telemetry_exporter

采集本 Neo-MoFox 实例的核心运行信息、LLM 请求总览与活跃聊天流，通过只读 HTTP 端点
暴露，并可选地按周期 POST 到自建端点。

## 文档

**先确认你属于哪一种：**

| 你要做的事 | 看哪份 |
|---|---|
| **接收方** —— 建端点收遥测数据 | **[`docs/RECEIVER_GUIDE.md`](docs/RECEIVER_GUIDE.md)** ← 推送方向，主文档 |
| 调用方 —— 查询插件本地状态 | [`docs/API.md`](docs/API.md) |
| 配置插件 | [`docs/PARAMETERS.md`](docs/PARAMETERS.md) |
| 框架维护者 | [`COMPLIANCE.md`](COMPLIANCE.md) |

> **遥测是插件主动向外 POST**。插件自带的那套 HTTP 端点
> （`/snapshot`、`/health` 等）仅供**本地运维排查**，
> 内网部署时通常应保持 `http_server.enabled = false`，不需要对外开放。

- 插件版本（manifest）：1.0.0
- legacy wire `schema` / 本地快照 `schema_version`：1.1.0（与插件版本、最低核心版本独立）
- 可靠模式 `protocol`：`telemetry-batch/2`（不是把旧 schema 改为 2；插件 manifest 版本不变）
- 组件签名：`telemetry_exporter:service:telemetry`、`telemetry_exporter:router:telemetry_api`、`telemetry_exporter:command:telemetry`
- 最低核心版本：1.0.0
- Python 依赖：`httpx>=0.27.0`

## 模式与启用边界

| 模式 | 投递与确认 | 默认行为 |
|---|---|---|
| `delivery.mode="legacy"` | 旧 `/ingest` 快照；任意 2xx 视为发送成功；实际尝试失败不重放 | 默认模式，`exporter.enabled=false`，不外发 |
| `delivery.mode="reliable_v2"` | `/ingest/v2` 固定 300s 观察批次；SQLite Spool；仅匹配的整批 `stored` / `already_stored` 回执确认 | 必须显式选择，并开启外发、配置 `delivery.server_url` 与有效单头凭据 |

两种发送路径互斥，v2 不降级到 v1。可靠模式已完成本机隔离的双端联合检查，
**不表示已经部署、发布或完成生产环境验收**。v2 的 `model_id` 保留真实值。
本项目所说的“发起服务/调用功能”以 WebUI 同源的 **`request_name`（请求名称）**为准：
该字段已随逐请求明细采集、上报、持久化并在受权管理面展示；动态部分仍遵循脱敏规则。
`origin_plugin` / `origin_service` / `origin_component` 是另一组精确组件归属字段，
当前为 `null`、`attribution_status="unknown"`；不从请求名猜测，也不将它们列为本次请求名称需求的缺口。

插件目录为 `plugins/telemetry_exporter/`，沿用框架插件加载方式和上述依赖；
配置生成于 `config/plugins/telemetry_exporter/config.toml`。改配置后需重载插件或重启。
启用/迁移、Spool 与密钥保护、异常恢复详见 [`docs/RECEIVER_GUIDE.md` §12](docs/RECEIVER_GUIDE.md#12-可靠模式telemetry-batch2)。

## 采集内容

下表描述本地快照与 legacy 外发；v2 的完整逐请求明细、聚合与安全快照是独立的批次 payload，
不是复用 legacy `llm_delta`。v2 会关闭旧 delta 采集和近期快照明细，保留本地运维快照能力。

| 段 | 内容 | 来源 |
|---|---|---|
| `llm.summary` | 请求数、成功率、token（prompt/completion/total）、缓存命中 token、缓存命中率、总成本、平均延迟 | `llm_api`（合规） |
| `llm.by_model` | 按模型聚合的同口径统计 | `llm_api`（合规） |
| `llm.by_request_name` | 按 `request_name` 聚合 | `llm_api`（合规） |
| `llm.by_stream` | 按聊天流聚合 | `llm_api`（合规） |
| `llm.cache_hit_rate` | 全局缓存命中率 | `llm_api`（合规） |
| `llm.recent` | 近期请求明细（**默认关闭**，白名单裁剪） | `llm_api`（合规） |
| `llm_delta` | 已入库记录 ID 水位产生的观测增量（**默认开启**）；迟到写入归下一观测，初次/重载回扫标记 `partial=true` | `src.kernel.llm`（已登记） |
| `streams.running` | **活跃聊天流数量**（当前持有驱动循环的流） | `src.core...stream_loop_manager`（已登记） |
| `streams.bound_chatters` | 曾绑定 chatter 的流（**只增不减**，非活跃度） | `chat_api`（合规） |
| `streams.known_streams` | 本进程内存流表大小 | `stream_api`（合规） |
| `plugins` | 已加载插件清单 | `plugin_api`（合规） |
| `events` | 事件总线计数 | `event_api`（合规） |
| `logs` | 客户端 error / warning 日志**累计条数**（只增不减；**不含**日志正文） | `event_api` 订阅 `log_output` 事件（事件名常量未受治理，已登记） |
| `runtime.*` | watchdog / task_manager / stream_loop 统计 | **不合规引用**，见 [COMPLIANCE.md](COMPLIANCE.md) |
| `compliance` | 不合规引用清单与逐项可用性 | 插件内静态登记 |

任何单个数据源失败都只影响它自己那一段，该段输出
`{"available": false, "reason": "..."}`，不会导致整次采集失败。

> **legacy 三种计数口径不能混用**：`llm.summary` 是滑动窗口，不能跨报文累加；
> 非 partial 的 `llm_delta` 在去重、区间无重叠与覆盖校验后，可累加计数/token/成本，
> 但丢失的推送不会补发，**不是可靠计费或精确账单保证**。首次/重载回扫
> 默认 5 小时的 `partial=true` 数据只作原始可见性，不与正常段相加。
>
> **`logs` 段**是自插件加载以来、当前进程已观测到的累计条数，
> 不代表当前未解决问题数。同一计数生命周期（epoch）内可做**已观测增量**差分，
> 但漏报、重启、无基线会使区间值低估，不能直接当作区间真实总数。
> 段内只有条数，不含日志消息、logger 名或元数据。
> 框架日志事件为异步广播；强制退出或未排空任务即关闭事件循环时，末尾回调可能未执行，
> 并出现 `safe_execute was never awaited` 警告。停止订阅不等于排空框架已创建的事件任务，
> 不能承诺退出瞬间的末尾日志计数完整；正常源超时与取消仍按独立降级处理。
> 接收口径见 [`docs/RECEIVER_GUIDE.md` §2](docs/RECEIVER_GUIDE.md)。

## 使用

### 命令

| 命令 | 说明 | 权限 |
|---|---|---|
| `/telemetry` | 输出调度器、注册表、外发器与 delivery 状态摘要 | OPERATOR |
| `/telemetry collect` | 采集本地快照并打印摘要；v2 运行时同时等待可靠明细采集，不强制封窗或立即上传 | OPERATOR |
| `/telemetry compliance` | 打印不合规引用清单 | OPERATOR |
| `/telemetry reset-exporter` | legacy 清熔断/退避；v2 仅人工重试已加载凭据，不解除 fencing/HELD | OPERATOR |

### HTTP 端点（只读）

默认前缀 `/telemetry`：

| 端点 | 说明 | 鉴权 |
|---|---|---|
| `GET /telemetry/snapshot` | 最近一次快照（未采集时为 `null`） | 有 |
| `GET /telemetry/collect` | 触发一次实时采集（可由配置关闭） | 有 |
| `GET /telemetry/history` | 保留的历史快照 | 有 |
| `GET /telemetry/compliance` | 不合规引用清单 | 有 |
| `GET /telemetry/status` | 详细运行状态（含外发器状态与错误） | 有 |
| `GET /telemetry/health` | 最小本地存活探针（legacy 调度器；v2 运行任务，不证明远端 alive/ACK） | **无**（探针需要免鉴权） |

> `http_server.enabled = false` 时以上端点**全部返回 404**。
>
> `/health` 刻意不返回 `exporter.status()`：其中的 `last_error` 即使已脱敏，
> 也可能暴露内网端点地址。需要诊断外发请用 `/status`。

### 鉴权

框架提供 `src.core.utils.security.VerifiedDep`，但它的行为是
「`[http_router].api_keys` 为空时**拒绝所有请求**」。因此本插件的策略是：

- 核心配置了 `api_keys` → 自动挂载 `VerifiedDep`（鉴权生效）；
- 插件配置 `http_server.require_auth = true` → 强制挂载
  （**必须同时在 `core.toml` 配置密钥**，否则端点全部 401，这是有意的 fail-closed）；
- 两者都没有 → 不挂载，但启动日志会显式告警"当前无鉴权"。

`/health` 始终免鉴权，否则启用鉴权后探针不可用。

### 热重载

框架的 `unload_plugin` **不会**卸载插件的 Router，且 `ON_ALL_PLUGIN_LOADED`
只在启动时发布一次。因此本插件自行保证：

- `on_plugin_loaded` 幂等补挂路由（冷启动与 reload 通用）；
- `on_plugin_unloaded` 先卸载路由再停后台任务，并清理框架的配置缓存
  （否则 reload 会命中旧类实例，配置被静默回落成默认值）。

`/reload telemetry_exporter` 之后端点仍可用，配置仍生效。

**已知非阻断限制**：框架冷启动随后全量挂载 Router 时，会因本插件已补挂而记录一次
`Router 已挂载: telemetry_exporter:router:telemetry_api` ERROR。本地端点和主动推送仍可用，
不会创建第二个 Mount，但这条日志会使 `logs.error` 增加 1，可能触发未区分启动阶段的告警。
当前框架 API 未暴露可靠的启动阶段标志；本插件不猜测状态，也不修改核心代码来隐藏它。

### 供其他插件调用

```python
from src.app.plugin_system.api import service_api

telemetry = service_api.get_service("telemetry_exporter:service:telemetry")
status = await telemetry.get_status()
snapshot = await telemetry.collect()
```

> `Service` 不是单例，`get_service()` 每次返回新实例；本服务只做无状态转发。

## 配置

配置文件：`config/plugins/telemetry_exporter/config.toml`

```toml
[collector]
interval_seconds = 60.0        # 定时采集周期，0 表示禁用
source_timeout_seconds = 5.0  # 单数据源超时
history_size = 60              # 保留的历史快照数
recent_limit = 0               # 近期明细条数，0 表示不采集（默认）
collect_llm_delta = true        # 显式区间增量；初次/重载回扫为 partial

[privacy]
hash_identifiers = true        # 哈希化 stream_id 等标识符
hash_salt = ""                 # 留空使用进程内随机盐
expose_model_identity = false  # 兼容旧配置；默认隐藏 api_provider/base_urls 中的 base URL

[http_server]
enabled = true
prefix = "/telemetry"
cors_origins = []              # 白名单；留空表示不启用 CORS
allow_on_demand = true         # 是否允许 GET /collect 触发实时采集
require_auth = false           # 强制鉴权（启用前必须在 core.toml 配 api_keys）

[exporter]
enabled = false                # 外发总开关
endpoint = ""                  # 外发 URL，留空则不发送
interval_seconds = 300.0       # 外发周期（真正的节流），0 表示每次采集都发
timeout_seconds = 10.0
backoff_factor = 2.0            # 连续失败后的退避倍数
max_backoff_seconds = 3600.0   # 退避上限（秒）
max_consecutive_failures = 5   # 连续失败多少次后熔断
auth_headers = {}              # 例如 { Authorization = "Bearer ..." }
```

### 接入 Omphalos（legacy 生产路径）

- 目标为 Omphalos 的 `POST /ingest`，使用 `X-Api-Key`。在服务端管理后台
  生成独立 client key；明文只返回一次，安全粘贴到 `exporter.auth_token`。
- client 归属由 **key** 决定，不信任报文 `instance_id` 作为授权身份；
  `instance_id` 仍应配置为稳定、无敏感信息的实例标识。
- 使用 TLS，关闭不需要的插件本地 HTTP（`http_server.enabled=false`）。
  不要上传真实配置、`docs/client-config` 导出物或任何 keys。
- Omphalos 对业务拒绝/格式异常也返回 **202**，以免触发插件永久熔断。
  **202 不代表持久化**：验收须检查服务端队列 errors/drop、快照 count/last_seen
  及查询真实值。`demo_receiver` 的 401/400 是演示策略，不是生产参考。
- 默认采集 60s、推送 300s；未尝试的 delta 可合并到实际推送，实际尝试失败仍
  丢弃不重放。间隔、stale 阈值和完整上线清单见
  [`docs/RECEIVER_GUIDE.md`](docs/RECEIVER_GUIDE.md)。

### 启用可靠模式（需支持 telemetry-batch/2 的接收端）

以下只用占位配置，不会自动迁移旧历史或改写已有配置：

```toml
[delivery]
mode = "reliable_v2"
server_url = "https://telemetry.example.com"  # origin/代理前缀，不附加 /ingest

[exporter]
enabled = true
auth_header_name = "X-Api-Key"
auth_token = "PASTE_CLIENT_KEY_HERE"
```

默认运行数据在 `data/telemetry_exporter/outbox.sqlite3`；Spool 用 WAL + FULL 和进程排他锁，
保留未 ACK 批并持久重试。默认 512 MiB 预算、16 MiB 回执保留空间，超限保持数据、背压并需告警。
数据库及 WAL/SHM、锁文件和备份含私有 owner token/真实模型数据，应限制访问（Windows 需落实 ACL）。
**不要删库、换路径或自动换 writer 来绕过故障**；先停写、核对未 ACK/待应用批并人工处理迁移。
首次以当前源水位作基线；源 ID 倒退只标 `reset_required`，不自动换 source epoch。

默认独立 nonce 心跳每 30s 一次、TTL 120s，不依赖源查询或批次应用；
它不入队、不重放旧样本。stored 不等 applied：B 可先 stored 后等待 A。
凭据暂停、fencing、HELD 和容量状态看 `delivery`，不要用旧 `exporter.active` 代替。
详见 [参数表](docs/PARAMETERS.md#8-delivery-显式可靠模式) 与 [接收/恢复契约](docs/RECEIVER_GUIDE.md#12-可靠模式telemetry-batch2)。

### 隐私默认值（本地快照与 legacy）

`model_name` / `model_identifier` 在本地快照、legacy 外发与 v2 明细中均按原值保留，
不受旧隐私开关影响；这会暴露模型选型。v2 的 `provider_id` 缺少可信别名来源时为 null，
精确组件来源未知则为 null/unknown；这不影响 `request_name` 用于展示调用功能。
v2 payload 禁止 prompt/response/日志正文/API key/供应商私有 URL，逐条请求查询必须鉴权。

- `hash_identifiers = true`：`stream_id` 以 `h_<16位sha256>` 输出，同一运行内稳定可比对，
  不可反推原始值。未配置 `hash_salt` 时使用进程内随机盐，**跨重启不可比对**。
- `expose_model_identity = false`（兼容旧配置名）：仅隐藏旧字段 `api_provider` / `base_urls`
  （实际是 base URL，不是安全供应商别名）；默认用 `hash_identifiers` 处理，关闭哈希时 `_hash` 字段值也会是明文。
  模型名与模型 ID 始终明文。设为 `true` 会直接暴露该 URL，可能包含内网地址。
- `llm.recent` 默认关闭；开启后按**显式白名单**裁剪字段，
  未列入白名单的列（含任何未来新增列）一律丢弃。
- `instance` 段只输出 `python_version` / `platform` / 解释器**文件名**，
  不含解释器绝对路径与 `pid`（绝对路径在典型部署下含本机用户名）。
- **`request_name` 只信任显式常量白名单**：保留可证明为常量的片段，
  其余一律整体哈希。理由见下：
  - 框架**会把常量后缀追加在外部文本之后**——`src/core/utils/context_compression.py:194`
    用 `f"{request.request_name}:context_compression"`，且 `chatter.py:397-398`
    无条件挂载该 handler。于是 `sub_agent:{name}` 会变成
    `sub_agent:{name}:context_compression`。
  - 因此**不能**按「只哈希最后一段」处理（那会泄漏 `{name}`）。
  - 现策略：先剥离末尾已知常量后缀 `context_compression`；
    若主体匹配「常量前缀 + 外部变体」形态（当前仅 `sub_agent`），
    保留前缀、哈希变体；其余整串哈希。未能安全识别的形态一律选择哈希。
  - 例：`sub_agent:alice:context_compression` → `sub_agent:h_<hash>:context_compression`；
    `booku_memory_embedding` → 原样保留；`a:b:c:d` → 整串哈希。
  - 关闭 `hash_identifiers` 后全部输出明文。
- **已知局限**：形如 `admin` / `root` 的纯小写单词会被当作常量功能名原样保留
  （它们满足常量命名形态）。若 `request_name` 完全来自外部配置字符串
  （如 `neo_default_chatter` 的 `str(cfg.request_name)`），
  该值可能原样出现——**不要把用户输入直接配置成 request_name**。

## 限制

1. **本插件含不合规引用**（含 watchdog / task_manager / stream_loop 统计和 LLM 区间查询），
   因为框架尚未提供对应的插件 API。完整清单与补齐方案见 [COMPLIANCE.md](COMPLIANCE.md)。
   严禁为消除它们而修改 `src/`。
2. 通用遥测事件（`src/kernel/telemetry/`）**无法**被插件读取——框架未提供 `telemetry_api`。
   本插件的 `runtime.*` 只覆盖运行状态，不含遥测事件流。
3. HTTP 外发使用 `httpx` 自建客户端，框架当前无受治理的插件上报 API。
   默认关闭；未配置端点时不会发出任何网络请求。
4. CORS 默认关闭，且永不放通 `*`。
5. 端点默认**无鉴权**（除非核心配了 `api_keys` 或显式 `require_auth=true`）。
   若需对外暴露，建议：配置 `core.toml` 的 `[http_router].api_keys`，
   并把 `http_router_host` 保持为 `127.0.0.1`，用反向代理做 TLS 与访问控制。
6. **legacy 外发熔断不会自动恢复**：连续失败达 `max_consecutive_failures` 后暂停，
   修复端点后执行 `/telemetry reset-exporter` 或重载插件。
   插件配置热重载**不会**自动清除熔断状态（Hub 单例不因配置变更重建）。
7. **历史快照占用内存**：`history_size` 与 `recent_limit` 相互放大，
   且主导项 `by_stream` 无行数上限。实测 `history_size=1000 × recent_limit=200`
   在 50 个活跃流时约 66 MB，500 个流时约 200 MB。插件启动时对
   `history_size >= 500 且 recent_limit >= 100` 会给出告警。
   如无长期趋势需求，建议下调 `history_size`。完整内存表见
   [`docs/PARAMETERS.md`](docs/PARAMETERS.md)。
8. `source_timeout_seconds` 约束的是采集**墙钟时间**，不是数据库实际工作量：
   超时不会终止底层 SQLite 查询线程（框架走 `run_in_executor`）。
9. 采集的 `by_stream` / `by_request_name` 由框架 SQL 直接返回，**无行数上限**
   （`src/kernel/llm/stats/collector.py`）。聊天流数量极大时单条快照可能较大，
   这是历史内存占用的主要来源。
10. **并发采集会被合并（single-flight）**：同时到达的多个采集请求只触发一次真实
    采集与一次入库，其余复用同一快照对象。插件卸载会取消在途采集，
    且卸载后不再外发。
11. **legacy 外发节流与退避会互相掩盖**：失败重试的门限是
    `max(exporter.interval_seconds, 退避时长)`。默认配置下
    `interval_seconds=300` 大于首次退避（10s），所以**指数退避阶梯实际不可观测**，
    从首次失败到第 5 次失败约 4×300s ≈ 20 分钟即熔断（另加请求耗时与调度粒度）。
    想要快速熔断请把
    `exporter.interval_seconds` 调小（如 10）。
12. **这是假名化而非匿名化**：同一进程内 `stream_id` 哈希稳定，
    接收方可长期关联同一会话的时间线。若配置了固定 `hash_salt`，
    跨重启/跨实例也可关联——此时持有盐的一方可对候选 ID 做字典比对。
    默认随机盐下不可关联。
13. `collector.interval_seconds` 下限为 0。配得极小（如 0.001）时，
    实际频率由单次采集耗时决定（不会失控），但会持续产生聚合 SQL 压力；
    建议不低于 5 秒。

## 与 agent_status_exporter 的区别

两者互补，不重叠：

| | agent_status_exporter | telemetry_exporter |
|---|---|---|
| 数据来源 | 订阅事件自建计数 | 读取框架真实统计 |
| LLM token/缓存/成本 | 无 | 有 |
| 活跃流 | 事件累计推断 | `stream_loop_manager` 实时计数（已登记） |
| 用途 | 多 agent 可视化页面 | 运行状况观测与外发 |
