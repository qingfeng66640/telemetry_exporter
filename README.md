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

- 版本：1.0.0
- 组件签名：`telemetry_exporter:service:telemetry`、`telemetry_exporter:router:telemetry_api`、`telemetry_exporter:command:telemetry`
- 最低核心版本：1.0.0
- Python 依赖：`httpx>=0.27.0`

## 采集内容

| 段 | 内容 | 来源 |
|---|---|---|
| `llm.summary` | 请求数、成功率、token（prompt/completion/total）、缓存命中 token、缓存命中率、总成本、平均延迟 | `llm_api`（合规） |
| `llm.by_model` | 按模型聚合的同口径统计 | `llm_api`（合规） |
| `llm.by_request_name` | 按 `request_name` 聚合 | `llm_api`（合规） |
| `llm.by_stream` | 按聊天流聚合 | `llm_api`（合规） |
| `llm.cache_hit_rate` | 全局缓存命中率 | `llm_api`（合规） |
| `llm.recent` | 近期请求明细（**默认关闭**，白名单裁剪） | `llm_api`（合规） |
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

> **`logs` 段的口径**：是**自插件加载以来的累计条数**，只增不减，
> 衡量"历史上出现过多少条 error/warning"，**不代表**此刻还有多少问题
> 未解决。接收方不能把它当瞬时活跃度，也不能跨报文做差分
> （本链路 at-most-once 且有缺口）。
> 段内**只有条数**，不含任何日志消息、logger 名或元数据。

## 使用

### 命令

| 命令 | 说明 | 权限 |
|---|---|---|
| `/telemetry` | 输出调度器、注册表、外发器状态摘要 | OPERATOR |
| `/telemetry collect` | 立即执行一次采集并打印摘要 | OPERATOR |
| `/telemetry compliance` | 打印不合规引用清单 | OPERATOR |
| `/telemetry reset-exporter` | 清除外发熔断与退避状态 | OPERATOR |

### HTTP 端点（只读）

默认前缀 `/telemetry`：

| 端点 | 说明 | 鉴权 |
|---|---|---|
| `GET /telemetry/snapshot` | 最近一次快照（未采集时为 `null`） | 有 |
| `GET /telemetry/collect` | 触发一次实时采集（可由配置关闭） | 有 |
| `GET /telemetry/history` | 保留的历史快照 | 有 |
| `GET /telemetry/compliance` | 不合规引用清单 | 有 |
| `GET /telemetry/status` | 详细运行状态（含外发器状态与错误） | 有 |
| `GET /telemetry/health` | 最小存活探针（含调度器心跳） | **无**（探针需要免鉴权） |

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

[privacy]
hash_identifiers = true        # 哈希化 stream_id 等标识符
hash_salt = ""                 # 留空使用进程内随机盐
expose_model_identity = false  # 是否输出模型标识与 api_provider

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

### 隐私默认值

- `hash_identifiers = true`：`stream_id` 以 `h_<16位sha256>` 输出，同一运行内稳定可比对，
  不可反推原始值。未配置 `hash_salt` 时使用进程内随机盐，**跨重启不可比对**。
- `expose_model_identity = false`：`model_name` / `model_identifier` / `api_provider`
  一并转为哈希字段，避免泄露模型选型。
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

1. **本插件含不合规引用**（watchdog / task_manager / stream_loop 统计），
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
6. **外发熔断不会自动恢复**：连续失败达 `max_consecutive_failures` 后暂停，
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
11. **外发节流与退避会互相掩盖**：失败重试的门限是
    `max(exporter.interval_seconds, 退避时长)`。默认配置下
    `interval_seconds=300` 大于首次退避（10s），所以**指数退避阶梯实际不可观测**，
    熔断触发时间约 5×300s ≈ 25 分钟而非 ~5 分钟。想要快速熔断请把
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
| 活跃流 | 事件累计推断 | `chat_api` 实时注册表 |
| 用途 | 多 agent 可视化页面 | 运行状况观测与外发 |

## legacy 增量投递的修正边界

- `llm_delta` 按已提交记录 ID 水位读取新增统计；请求时间相同或迟到写入不因时间筛选丢失。
- 初次与重载回扫为 `partial=true`，只作诊断；正常段仍是观测区间，不是发生时间账单。
- 节流、退避、熔断和在途跳过不消费未尝试增量，合并缓冲有界；实际 HTTP 尝试开始后消费，失败不重放。
- 模型与请求名分组沿用脱敏，缓存命中／未命中计数一并保留；未知与截断不可当成零。
- 日志订阅自检与增量源均受 `source_timeout_seconds` 限制；超时或取消不推进源水位。
- 这不是持久可靠补传；滑动窗口不跨报文累加，partial 或有覆盖缺口的区间不能宣称精确计费。
