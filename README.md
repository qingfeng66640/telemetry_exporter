# telemetry_exporter

采集本 Neo-MoFox 实例的核心运行信息、LLM 请求总览与活跃聊天流，通过只读 HTTP 端点
暴露，并可选地通过 `telemetry-batch/2` 持久批次协议上报到自建接收端。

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
- 本地快照 `schema_version`：1.1.0（仅本地运维快照）
- 可靠模式 `protocol`：`telemetry-batch/2`（不是把旧 schema 改为 2；插件 manifest 版本不变）
- 组件签名：`telemetry_exporter:service:telemetry`、`telemetry_exporter:router:telemetry_api`、`telemetry_exporter:command:telemetry`、`telemetry_exporter:event_handler:telemetry_reply_context`（按可信入站适配器回复命令）
- 最低核心版本：1.0.0
- Python 依赖：`httpx>=0.27.0`

## 投递与启用

插件仅使用 **`telemetry-batch/2`** 可靠协议：300 秒观察窗口、SQLite 持久队列、固定内容分片重试、整批 durable ACK 与独立 nonce 心跳。网络/源端正常且无积压时，服务端统计在批次封窗并应用后可见；窗口本身最长 5 分钟。

外发默认关闭。启用时在同一 `[delivery]` 配置节填写 `enabled`、`server_url` 和凭据。没有配置可靠接收端时，本地采集、快照与运维 API 仍可使用；不会发送旧 `/ingest`。

采集、首次投递、到期重试为三条独立任务线路；封窗和 nonce 心跳继续独立。首次与重试各最多一批在途，同一批不能被两线同时领取；慢重试不阻塞新批首次发送，慢首次发送不阻塞已到期重试或源采集。两线共享注册、凭据暂停与围栏控制，SQLite 事务仍串行，服务端正式投影仍须等待前序连续应用。

本文描述当前实现，不表示已部署、发布或完成生产环境验收。v2 `model_id` 保留真实值。本项目所说的“发起服务/调用功能”以 WebUI 同源的 **`request_name`** 为准：该字段随逐请求明细采集、上报、持久化并在授权管理面展示。精确组件归属字段当前为 null/unknown；不从请求名推断。

首次建立 Spool 源基线时使用当前源记录 ID，不回补启用前本地历史。旧接收端快照不再进入统计；服务端原有前端入口改读 v2 正式投影，旧表数据不混入、不重复计量，也不自动删除现有数据库。旧 `POST /ingest` 返回 410；`GET /ingest/health` 仅作 disabled 兼容探针，不证明 v2 健康。

插件目录为 `plugins/telemetry_exporter/`；配置生成于 `config/plugins/telemetry_exporter/config.toml`。改配置后重载插件或重启。Spool、密钥保护、故障恢复与验收见接收指南和参数表。

## 不改核心的补充观测

`[observations]` 为独立的**非计费**信息留存，默认关闭，需显式设置 `enabled = true`。只保留现有 LLM before/after/failed 事件的统计白名单，以及已收到的日志计数样本，不读取请求/响应/推理正文、异常消息、metadata 或供应商 URL。数据库默认 `data/telemetry_exporter/observations.sqlite3`，不得与源库或事实 Spool 共用文件。远端发送还需要 `[delivery]` 启用，并由接收端 capabilities 明确支持；旧接收端不支持时保留本地，不降级、不冒充 ACK。

事件与统计行没有可信关联 ID，补充观测不会自动匹配或补入 `request_records`、aggregate 或账单。非流式 after 只表示源报告的返回；流式 after 是 **not_terminal**，不能证明流最终成功或 usage 完整。reasoning 仅保存事件实际提供的计数，缺失为 null，不逆推。

本地 `GET /telemetry/observations` 始终强制框架密钥鉴权；没有核心密钥也不会沿用旧快照端点的开放兼容策略。Service 提供 `get_observations()`；远端明细仅在管理员接口可见。本地查询的是待确认 outbox，不是永久历史：未 ACK 内容不自动删除，精确 ACK 后会回收；最多保留 64 个日志计数周期的末样本去重锚点，锚点淘汰后旧样本可作为新观测再次接管。容量不足时明确报告未接管的新观测，不声称事件源零遗漏。

源读取采用单语句视图，并可保存已读统计锚点来检测 ID 追平后的内容变化；锚点只是风险检测，不是源 generation。锚点被清理、核心未持久观测、采前删除、流式终态缺失和事件回调执行前丢失仍不可补回。模型 ID/name 最高 65536 Unicode 字符，保持原值；扩展身份须接收端声明兼容，其他标签及 `request_name` 规则不变。

## 采集内容

下表描述**本地运维快照**。`recent_limit` 与 `collect_llm_delta` 仍控制本地采集，
但 `llm.recent`、分组统计及 `llm_delta` 不进入 v2 用量真源。v2 独立读取已提交请求记录，
以 `request_records` 及其同源 window/model/origin 聚合上报；`snapshot_metrics` 仅携带
runtime/streams/logs/plugins/events/instance 与 `llm.summary` 的白名单字段，用于状态展示。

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

> **本地观测与远端计量不能混用**：`llm.summary` 是滑动窗口，不能跨批累加；
> 本地 `llm_delta` 使用内存水位，首次/重载回扫框架窗口（默认 5 小时），
> `partial=true` 只作原始可见性。这不是远端回补，也不是持久投递队列。
> v2 用量来自独立 `request_records`，聚合是同一集合的另一个视图，不能再与明细相加；
> `records_complete` 不保证源零遗漏，仍须检查 coverage，不能声称精确账单保证。
>
> **`logs` 段**是当前计数周期已观测到的累计条数，不代表当前未解决问题数。
> 可选 `counter_epoch`（UUID）与 `counter_started_at`（本地 Unix 秒、wire 为规范十进制秒字符串）
> 标识计数生命周期；构造或显式 reset 会轮换 epoch。只可在同一计数 epoch 内做**已观测增量**差分，
> 不能用传输 `stream_id` 代替。缺 epoch/基线、跨周期、重载未观测尾部或订阅缺口须保留 partial，
> 可靠投递不补未采集日志，不能承诺零丢失或精确全量。
> 段内只有条数，不含日志消息、logger 名或元数据。
> 框架日志事件为异步广播；强制退出或未排空任务即关闭事件循环时，末尾回调可能未执行，
> 并出现 `safe_execute was never awaited` 警告。停止订阅不等于排空框架已创建的事件任务，
> 不能承诺退出瞬间的末尾日志计数完整；正常源超时与取消仍按独立降级处理。
> 接收口径见 [`docs/RECEIVER_GUIDE.md` §1.3](docs/RECEIVER_GUIDE.md#13-固定观察窗与计量事实)。

## 使用

### 命令

| 命令 | 说明 | 权限 |
|---|---|---|
| `/telemetry` | 输出调度器、注册表与 delivery 状态摘要 | OPERATOR |
| `/telemetry collect` | 采集本地快照并打印摘要；v2 运行时同时等待可靠明细采集，不强制封窗或立即上传 | OPERATOR |
| `/telemetry compliance` | 打印不合规引用清单 | OPERATOR |
| `/telemetry retry-delivery` | 人工重试当前已加载凭据，不解除 fencing/HELD，不重新读取配置 | OPERATOR |
| `/telemetry recover-held [limit]` | 有界复查旧 `http_422`，默认20/最多50；仅安排原字节重试，不表示 stored/applied | OPERATOR |

### HTTP 端点（只读）

默认前缀 `/telemetry`：

| 端点 | 说明 | 鉴权 |
|---|---|---|
| `GET /telemetry/snapshot` | 最近一次快照（未采集时为 `null`） | 有 |
| `GET /telemetry/collect` | 触发一次实时采集（可由配置关闭） | 有 |
| `GET /telemetry/history` | 保留的历史快照 | 有 |
| `GET /telemetry/compliance` | 不合规引用清单 | 有 |
| `GET /telemetry/status` | 本地调度器、注册表与 v2 delivery 诊断；无 exporter 字段 | 有 |
| `GET /telemetry/observations` | 独立非计费观测的有界分页查询 | **始终强制鉴权，无密钥拒绝** |
| `GET /telemetry/health` | 本地 scheduler 与 v2 runtime 存活诊断，不证明远端 alive/ACK | **无**（探针需要免鉴权） |

> `http_server.enabled = false` 时以上端点**全部返回 404**。
>
> `/health` 不返回 URL、凭据或错误文案。`ok` 只按当前本地任务判定，
> 不代表凭据有效、远端 alive 或批次已 stored/applied；详细诊断请用 `/status`。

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

配置文件：`config/plugins/telemetry_exporter/config.toml`。`delivery.enabled` 默认 false；打开后唯一远端路径为 telemetry-batch/2。

```toml
[collector]
interval_seconds = 60.0
source_timeout_seconds = 5.0
history_size = 60
recent_limit = 0
collect_llm_delta = true
collect_log_counts = true

[http_server]
enabled = true
prefix = "/telemetry"
allow_on_demand = true
require_auth = false

[delivery]
enabled = false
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

### 可靠接入

只填写占位配置；生产须使用 TLS，并从接收端管理界面生成专属 client key。HTTP 仅允许 loopback。不要把凭据放进 URL、日志、源码或版本库。

采集周期默认 60 秒，观察批次固定 300 秒。批次以 SQLite WAL + FULL 持久化，固定冻结内容重试；超出 512 MiB 默认预算时保留未确认数据并背压，不删除或截断数据。首启建立当前源水位基线，不回补此前本地历史。

配置与运维细节见 [`docs/PARAMETERS.md`](docs/PARAMETERS.md) 和 [`docs/RECEIVER_GUIDE.md`](docs/RECEIVER_GUIDE.md)。

### 身份字段传递（本地与 v2 边界）

本地 `model_name` / `model_identifier`、`request_name`、`api_provider` / `base_urls`
保留源值，不做哈希；其中 provider 字段实际是 base URL，须保护本地 API。
本地聊天 `stream_id` 沿用框架生成的哈希值，但**不进入 v2 payload**；
v2 的同名 `stream_id` 是 Spool 持久传输流 UUID，两者不是同一身份。

- v2 模型身份保留真实值；`request_name` 不哈希，ASCII 控制字符转义为字面 `\uXXXX`，
  转义后的字符串最多 256 字符，不拆开一个转义单元。请勿在标签中写入秘密。
- v2 不携带供应商 URL；缺少可信供应商别名时 `provider_id=null`。
  `origin_plugin` / `origin_service` / `origin_component` 为 null，归属状态 unknown，不从请求名推断。
- v2 payload 禁止 prompt/response/日志正文/API key，逐条请求查询必须鉴权。
- `llm.recent` 默认关闭；开启后按**显式白名单**裁剪字段，未列入白名单的列一律丢弃。
- `instance` 段只输出 `python_version` / `platform` / 解释器**文件名**，
  不含解释器绝对路径与 `pid`（绝对路径在典型部署下含本机用户名）。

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
6. **可靠投递的暂停与背压须明确处理**：401/403 暂停数据与心跳；
   `/telemetry retry-delivery` 仅重试当前凭据，不解除 HELD、注册冲突或 fencing。
   更换 key 后须重载，保留同一 Spool；不要删库或换路径绕过故障。
   已确认兼容 HELD 可持久退避复查能力。对仅存旧 `http_422` 的历史冻结，后台从最早未确认批开始，
   每轮至多检查一批；核对本地冻结数据以及接收端 `delivery-errors/1` 和所需能力后，才重投原批。
   暂时失败遵守持久冷却及更长的 Retry-After；永久非法、鉴权与围栏不会由自动恢复解除。
   `/telemetry recover-held [limit]` 仅作应急。能力声明不是接收证明，`STORED` 也不等于 `APPLIED`。
   **升级顺序**：先核对运行中接收端的 health/capabilities、构建指纹及所需能力，再升级客户端并合法启动，
   沿用同一 Spool。禁止删 DB、跳 seq、清 source epoch。步骤见 [接收指南](docs/RECEIVER_GUIDE.md)。
   支持 `live_running_streams/1` 的接收端可通过独立心跳展示当前活跃聊天流和最近 30 分钟趋势，不等历史补缺；正式用量和历史图表仍只读按序应用的结果。旧接收端继续使用原有心跳。
7. **历史快照占用内存**：`history_size` 与 `recent_limit` 相互放大，
   且主导项 `by_stream` 无行数上限。既有估算参考中 `history_size=1000 × recent_limit=200`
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
11. **stored 不等于 applied**：整批匹配回执才允许本地回收；缺前序时服务端可先 stored，
    正式统计要等按序 applied。独立 nonce 心跳的 alive 也不证明统计完整。
12. 真实模型标识与请求标签可以关联请求；本地 provider URL 与聊天流 ID 不进入 v2。
    接收端公开 recent 查询返回 `admin_auth_required`，逐请求明细使用管理员鉴权 API；
    原有前端功能由 v2 正式投影供数，不能再接回旧表填补历史。
13. `collector.interval_seconds` 下限为 0。配得极小（如 0.001）时，
    本地调度受单次采集耗时限制，v2 周期另有 0.1 秒下限，但仍会持续产生 SQL 压力；
    建议不低于 5 秒。

## 与 agent_status_exporter 的区别

两者互补，不重叠：

| | agent_status_exporter | telemetry_exporter |
|---|---|---|
| 数据来源 | 订阅事件自建计数 | 读取框架真实统计 |
| LLM token/缓存/成本 | 无 | 有 |
| 活跃流 | 事件累计推断 | `stream_loop_manager` 实时计数（已登记） |
| 用途 | 多 agent 可视化页面 | 运行状况观测与外发 |
