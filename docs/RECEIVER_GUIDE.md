# 接收方接入指南（telemetry_exporter → Omphalos）

本文仅描述唯一支持的 `telemetry-batch/2` 可靠投递合同。插件以 300 秒观察批次、持久 Spool、固定字节分片重试和整批 durable ACK 发送；没有旧快照外发协议或静默降级。

> 本文记录协议、恢复和运维边界，不代表已部署或完成生产验收。服务端主统计使用 v2 正式投影；旧快照/rollup 数据不参与新统计。切换前本地请求历史不回补。

遥测由插件主动推送到 Omphalos。插件本地 `/snapshot`、`/health` 等端点仅供运维，不是接收 API。生产使用 TLS，并将 client key 与 Spool 文件按敏感信息管理。

## 接收目标

接收端实现下文列出的 `/ingest/v2/*` API，验证 API key、owner/writer/fence、批次摘要和逐片摘要；只有持久化整批后才能返回 `stored` / `already_stored` 回执。旧 `POST /ingest` 返回 410，不能再接收快照；`GET /ingest/health` 仅显示 disabled，不能用作 v2 存活或投递成功证明。

## 1. 可靠投递：telemetry-batch/2

本节描述 `delivery.enabled=true` 时唯一的远端链路；本地快照 schema 与远端协议独立。
下列步骤和验收项是使用说明，不是生产部署或验收完成记录；无需修改核心 `src/`。

### 1.1 启用与迁移

- 默认 `delivery.enabled=false`，不开 Spool、不发送网络数据，本地采集仍可用。
  启用时在同一 `[delivery]` 填 `enabled=true`、`server_url` 与有效凭据；不再选择模式。
  URL 为 HTTPS origin/代理前缀，不含 `/ingest` 后缀；HTTP 仅接受 loopback。
  禁止 URL 内嵌凭据、query/fragment，不跟随重定向。
- 唯一凭据配置为 `delivery.auth_header_name` + `delivery.auth_token`，默认头 `X-Api-Key`。
  旧 `[exporter]`、`delivery.mode`、多头凭据及熔断配置已移除，不能再按旧配置步骤启用。
  类型、默认值、范围与占位示例见 [`PARAMETERS.md` §5](PARAMETERS.md#5-delivery-可靠投递)。
- 重载先停止旧 Hub/在途任务，远端不会回退 `/ingest`，也不迁入旧待发聚合。
  首次建立 Spool 源基线时读取当前 ID 上界，**不回补启用前历史**。源初始不可用时标 unavailable，
  待源可读再取当时基线，不能把等待期间说成完整覆盖。已有 Spool 重启沿用持久源游标。
- 默认 Spool 为工作目录下 `data/telemetry_exporter/outbox.sqlite3`。关闭投递不等于排空队列；
  换路径或重建源前必须核对未 ACK 数据，不能删库绕过。旧服务端数据不参与新统计，
  但不会自动删除现有 DB；既有前端入口改读 v2 正式投影，详见 §1.8。
- 本地 `recent_limit` 与 `collect_llm_delta` 保留；它们不驱动远端明细或聚合，
  本地 delta 的 partial 历史回扫也不构成 v2 历史回补。

### 1.2 身份、来源与保密边界

- 服务端以有效 API key 解析 `client_id`，不接受 body 中伪造的 client 身份。
  `stream_id` / `source_epoch` 为持久的小写标准 UUID；`seq` 从 0 开始，
  `batch_id="{stream_id}:{seq}"`，`record_id="{source_epoch}:{source_record_id}"`。
  记录唯一性是 `(client_id, source_epoch, source_record_id)`，不能靠换 stream 重计。
  此处 `stream_id` 是传输 UUID；框架聊天流的同名哈希 ID 仅留本地，不进入 v2 payload。
- source epoch 与源游标在 Spool 中持久化，普通重启或换 key 不重置。
  当前检测到源 ID 倒退会停在 `source_state="reset_required"` 并标覆盖异常，
  **不自动换 epoch**；源重建/接管须人工核查，当前没有自动重建管理入口。
- **模型标识保留真实值**：`model_id` 来自实际 `model_identifier`，`model_name` 保留，
  `identity_mode="plain"`。本地快照也保留 `model_identifier` / `model_name`。
  当前 `provider_id=null`：核心 `api_provider` 是 base URL，不是安全供应商别名；
  该 URL 仅可能出现在本地快照，不进入 v2。
- 本次“发起服务/调用功能”指 **`request_name`（请求名称）**，与 WebUI 使用同一源字段；
  随逐请求明细采集、上报、持久化并在管理员查询中展示，不哈希；ASCII 控制字符转义为字面 `\uXXXX`，
  转义后的字符串最多 256 字符，截断不拆开转义单元。不要把秘密写入该标签。
- `origin_plugin` / `origin_service` / `origin_component` 是独立的精确组件归属信息；
  当前源无可信来源列，因此均为 `null`，`attribution_status="unknown"`。
  不从 request_name 或任意 metadata 猜来源；这组字段未知不等于本次请求名称功能未完成。
- payload 禁止 prompt、response、日志正文、API key、供应商私有 URL 和内部路径；
  逐请求明细必须走服务端管理员 session 鉴权查询，不能经公开 recent 旁路泄露；
  模型标识为真实值，部署时须同时评估前端聚合展示的访问边界。

### 1.3 固定观察窗与计量事实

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
安全快照是字段级白名单，不是整份本地 snapshot：不带 recent、模型/请求名/聊天流分组、
llm_delta、chatter entries 或任意正文；`runtime.*` 键会规范为 runtime 下的短键。
保留的小数编码为规范十进制字符串，reason 规范为 `source_unavailable`。
窗口 summary 不可跨批累加；源不可用的空批不是完整零用量。可靠投递不补造源缺口，也不是精确计费保证。

日志 `snapshot_metrics.logs.data` 仍是计数周期内的已观测累计值，不是当前未解决问题数。
可选 `counter_epoch` 为计数生命周期 UUID，`counter_started_at` 为该周期开始的规范十进制 Unix 秒字符串；
两字段在 v2 中必须同时存在或同时省略，不能只发送其一。
构造或显式 reset 会轮换 epoch。服务端只按同一 `counter_epoch`、有效基线和去重排序后的样本计算差值，
**不能用传输 stream_id 代替计数 epoch**。缺少 epoch、周期变化、计数回落或重载间未观测尾部须标 partial。
可靠重试只保护已冻结快照，无法恢复未采集日志；不承诺日志零丢失或精确全量。

### 1.4 注册与单写者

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

### 1.5 编码、上传与 limits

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

### 1.6 stored ACK 不等于 applied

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
  不得采用“解析失败也 2xx”的接收策略；旧 `/ingest` 现已返回 410，不是 v2 回执端点。

| 情况 | 当前客户端动作 |
|---|---|
| 408 / 429 / 5xx / 断网 / 总超时 | 持久记录批次尝试与下次重试时间；指数退避抖动，尊重更长 Retry-After；不按旧失败次数熔断 |
| 401 / 403 或缺少/非法本地凭据 | 共享凭据暂停，数据与心跳都停发；保留 Spool；需人工重试已加载凭据 |
| 400 / 422 / 426 + 明确兼容码，或本地确认缺所需能力 | 对应批/注册持久退避，到期受控复查；原内容不变，能力声明不是 ACK |
| 409 冲突、410 / 413、非法/未知 422，或本地内容校验失败 | 对应批/注册保守 HELD；历史仅 `http_422` 须显式限量检查，不自动删除/跳 gap |
| writer_fenced / server_fenced | 暂停并保留相关批，不能自动换 writer 抢回 |
| 其他未知4xx（含404/418） | 保守 HELD，不根据任意错误字符串或远端 category 解冻 |
| 其他非 ACK 响应（含202/3xx）或回执格式不匹配 | 保留数据、按重试路径处理，不跟随跳转、不降级 v1 |

采集、首次投递、到期重试分别运行；首次与重试各最多一批在途，不共享数据上传锁。
首次线只领取 `attempts=0` 的待发批，失败后转入持久重试；重试线领取 `attempts>0` 且已到期的批。
每批只由一线持有，HTTP 两个数据配额和各线结算责任独立；SQLite 短事务仍串行。
注册控制面单独串行，凭据暂停和 fencing 对两线共同生效，不能为并发绕过围栏。

注册与批次的重试状态均持久化；注册发网前先保留代次与期限，白名单兼容拒收到期可沿用本 boot 身份/writer 自动重试，
不是永久注册 HELD。服务端更长 Retry-After 为下界，新 boot 不能跳过原期限；鉴权、围栏与永久/未知注册拒收不自动解除。
旧队列无需改写冻结载荷，
崩溃后的 inflight 批恢复到重试线，仍用同一冻结内容。本地 ACK/退避写回遇短暂锁错误时保留自有结算责任，下一 tick 优先重试；
不得把未结算 inflight 永久遗忘，也不扫描抢占其他正常在途任务。
停止时会取消并等待两线（含公开单步入口正在执行的任务），分别结算已取得的 ACK/失败结果。
正常停止若本地结算持续失败，会明确报错并保留 Spool、执行器和未结算责任供再次停止。宿主取消恢复任务时，改用显式本地资源退休，不在完成回调中反复重生：原冻结批与游标不改，尚未落盘的内存 ACK 不冒充已提交，状态标记 `restart_recovery_required`，下次启动依赖原字节及接收端幂等恢复。资源关闭本身失败仍保留旧持有者，新加载不得绕过；持有者由插件自有、无后台任务的进程内锚点保留，不依赖已结束任务的metadata，因此TaskManager清理和插件模块purge也不会丢失此责任。确认资源关闭后才释放锚点；内部受控恢复可用 `recover_pending(for_restart=True)` 单次重入，不重建重试循环。不要强行删库、换路径绕过或启动第二个写者。观测日志尾部未成功接管时明确标记 `log_tail_not_admitted` 并告警，此内存缺口不承诺跨进程恢复。
显式资源退休也必须先落盘已知的注册结果（包括鉴权暂停、围栏和接收端要求的等待期限）；仍无法写入时保留队列所有权，不允许新实例以未结算的注册预约开始联网。此保护不替代对进程强杀或故障存储的恢复预案。
仅白名单确认的兼容 HELD 可持久退避复查 fresh capabilities；真实上传附带的 Retry-After 同时约束重投与该批的下一次能力复查。能力查询本身返回 404 等未确认兼容的路由错误时，批次保持待重试且不会绕过能力检查上传；能力通过也只安排原 bytes 再试，不是 ACK。
对只有旧 `http_422` 记录的历史冻结，后台只尝试最早未确认批；先核对冻结 bytes/hash、身份与窗口，并要求接收端声明 `delivery-errors/1` 与本批所需能力。`/telemetry recover-held [limit]` 保留为应急；实际重投时新的非法/未知422、410/413、鉴权与围栏不会被自动解除。
具体限频、schema 5 与安全状态见 [API §2.5.1](API.md#251-可靠模式的-delivery-状态)。HELD 不阻止其他可发送批被 stored；
接收端仍可能因缺前序而等待应用。

### 1.6.1 独立非计费补充观测

客户端显式开启 `[observations]` 后，现有LLM事件和已观察日志计数进入独立本地库；远端仅在 `/ingest/v2/capabilities` 声明支持时发送 `POST /ingest/v2/observations`。请求包含 `protocol`、`observation` 与其canonical摘要 `payload_sha256`，上限1MiB；观测包含稳定UUID、kind、observed_at_ms与固定白名单data。

只有HTTP200/201及恰含 `protocol`、`observation_id`、`payload_sha256`、`status=stored|already_stored`、`billing=false` 的匹配回执才回收；服务端必须独立持久提交后回执。同client/id不同摘要冲突，重复相同内容幂等。观测不进入facts、aggregate或正式计费，管理员查询与公开面隔离。

`llm_before` 不含结果，`llm_after` 流式时为not_terminal、success=null；`llm_failed` 是源报告的错误，不代表所有流式终态都被覆盖。缺失usage为null，不补零、不猜统计行关联。`log_counts` 仅有固定级别累计数与counter周期，不含日志正文。

观测HTTP连接池单独限1，与事实首次/重试两配额分离，但共享凭据暂停与fencing。接收端不支持时保留本地，不盲发、降级或假ACK。新本地明细端点 `/telemetry/observations` 始终强制鉴权，只查询未回收 outbox，不承诺永久历史。精确 ACK 后回收记录；每个日志周期仅保留末个已接管样本的冻结去重锚点，最多64周期且受容量预算约束。锚点命中复用原UUID、首次观察时间及摘要；淘汰后再次采样使用新UUID，不制造同ID异hash。

### 1.7 独立 nonce 心跳

流注册后，`POST /ingest/v2/heartbeat/session` 获取 session/challenge，
**握手本身不刷新 alive**。`POST /ingest/v2/heartbeat` 使用一次性 challenge、单调 heartbeat_seq、
当前样本与 writer headers；服务端验证未用/未过期 nonce 后才刷新接收时间并返回下一 challenge。
默认 **30s 周期 / 120s TTL**；心跳总 HTTP 截止默认/最大 5s，数据每请求默认/最大 10s。

- 心跳有独立 task、HTTP 连接池/信号量，只读取轻量状态缓存与可选实时内存计数，**不等源查询、Spool I/O、批次上传或应用**。
  仍需有效注册/凭据/writer；独立不是绕过鉴权围栏。
- 不入 Spool、不重放旧样本。响应丢失、session/nonce 过期或明确 409 时重新握手；
  旧 nonce 不能刷新 alive。fenced 则暂停，不重建 writer 自动夺回。
- health 中 watchdog/loop/collector 的 bool/null 表示各自已知状态，null 不是 healthy。
  watchdog/loop 缓存按本地单调时钟在120秒后过期为null；source reset后仍走轻量内存状态刷新，
  不能因明细暂停而永远发送旧true。collector_running指任务仍存活（含休眠），不是正在执行查询。
  delivery 只带 outbox 批数/字节、最旧未 ACK 时间、最近观察窗与缓存 applied 水位。
- 服务端重启后 current alive 应为 unknown/reconnecting，不能把历史接收记录当实时存活。
  历史写入失败影响历史 coverage，不应改写计量账；服务端整体不可达时客户端状态为未知。
- 仅在同端点鉴权的 capabilities 明确声明 `heartbeat_features` 含 `live_running_streams/1` 时发送可选 `live_streams`。发送当下独立读取活跃聊天流内存计数，附真实 `sampled_at_ms`；`running_count: 0` 是实测空闲，`null` 是本次采集不可用，省略字段不会续期。能力探测不阻塞心跳；旧端或探测过期/失败维持原格式。带扩展发送遇明确 HTTP 422 `invalid_heartbeat` / `invalid_fields` 时丢弃旧 nonce、暂退原格式并重新探测，鉴权、围栏和临时错误照常处理。
- 接收端实时展示通过 `GET /api/live/streams`（`view=current|trend`）独立读取，趋势按服务端受理时间分 30 秒桶、最近 30 分钟。实时样本不入客户端 Spool、不回填历史、不参与正式用量或推进 `APPLIED`；历史图表仍只读已按序应用的数据。

### 1.8 受权管理查询与告警

既有前端 `/api/*` 由 `FrontendV2Queries` 只读 v2 正式投影供数，保留原前端功能并标明 v2 来源；
不从旧快照/rollup 表补数，也不把未 applied 的 staging 当作正式用量。旧表可留存，但不参与新统计。
公开 recent 查询刻意返回 `admin_auth_required`，不能作为逐请求明细的免鉴权替代。

接收端管理面保留 `/admin/api/v2/clients/{id}/requests`、`/aggregates`、`/batches`、`/delivery`，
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
`/telemetry retry-delivery`（OPERATOR）仅人工重试当前已加载凭据：不解围栏/HELD/注册冲突，不自动读取新 key，
不代表发送已经恢复。实际改 key 需重载，并保留同一 Spool/source epoch。

Spool 默认预算 512 MiB，预留 16 MiB 给 ACK/回收事务；实际写连接 WAL + FULL、排他进程锁。
超容量保持现有数据并背压，不删除未 ACK 内容；底层物理满盘下不能保证还能写回执。
数据库、WAL/SHM、锁文件及备份按私密运行数据管理，含 owner 秘密和真实模型信息；
Windows 须自行配置 ACL，不能把 POSIX mode 当作跨平台权限保证。
清理/迁移前先停写并核对未 ACK 和服务端待应用数据，禁止删库“复位”、在线克隆或自动跳 gap。
当前没有自动 owner 轮换、源 epoch 重建、毒批解除或流退役管理流程。

### 1.8.1 升级顺序与历史 HELD 操作

以下是需由操作员执行的升级说明，不表示已部署或已恢复生产数据：

1. **服务端先行**：完整同步本次服务端相关模块，不能只替换一个 handler/codec 文件。真正停止旧进程并启动新进程；核对 health 与 `GET /ingest/v2/capabilities` 返回的 `runtime.instance_id`、`started_at_ms`、`build_fingerprint`、`product_version`，以及 capabilities 的 `batch_features` / `error_contract`。应确认新的启动身份和时间、预期构建及所需 features；只改磁盘文件、旧进程仍在运行不算升级成功。能力声明也不证明实际批次已被接收。
2. **再升级客户端**：完整同步插件源码（包括新增的 `v2_recovery.py` 等模块），停止旧实例并等待其释放 Spool 所有权，再通过正常启动路径进入合法新 boot。沿用原 Spool、stream/source epoch 和冻结 bytes/hash；不能运行第二个写者，也不能为绕过 fencing 主动换身份抢回。升级会将本地 Spool 元数据迁移到 schema 5；旧客户端不支持该 schema，不能直接用旧程序打开迁移后库。升级前应保留一致性备份，回退须另行评估，不能通过删库或重置身份回退。
3. **历史422默认自动补缺**：无需逐条发命令，后台每轮最多复查一个最早未确认的历史 `http_422`。复查之间至少相隔60秒，遵守持久退避和服务端更长的 Retry-After；用 `next_automatic_legacy_recovery_at_ms` 与 `earliest_blocking_recovery_reason` 诊断。仅应急时由 OPERATOR 执行 `/telemetry recover-held [limit]`（默认20，最多50）；`checked/scheduled` 是本轮数量，`still_held` 是剩余冻结总量，冷却时 checked=0 不表示已没有 HELD。
4. **安排、保存、应用分别核对**：scheduled 只代表原批回到待发送；stored 要有真实匹配的持久回执；applied 要核对接收端应用水位/管理面，不能把 stored 当 applied。客户端 `last_observed_applied_through_seq` 仅为最近回执水位，freshness=unknown 时不可当作实时应用进度。
5. **保留故障证据**：认证拒绝、围栏、非法批和永久失败需独立处理；禁止删 DB、跳 seq、清 source epoch 或删除冻结批来“恢复”。本命令不执行 owner 迁移或毒批强制放行。

### 1.9 接入验收清单（待实际验证，不是完成记录）

- [ ] 丢 ACK、断网与进程重启后同内容重传，stored 才本地 ACK；202/HTML/错误身份不得确认
- [ ] 同 hash 幂等、异 hash 冲突、记录跨批占用拒绝；B 先 stored 等 A 后应用，其他 client 不被阻塞
- [ ] 分片缺失/重传/commit，接收端未完整 part 被回收后可重传；仅分片回执不释放客户端整批
- [ ] 观察窗 300s、首次 partial、有效零窗与 unavailable 分开；完整明细与各维度聚合逐项核对
- [ ] WAL/FULL 与事务前后崩溃恢复、Spool 超限背压；没有未 ACK 删除或 source 水位先行
- [ ] 持久重试、401/403 暂停、兼容拒收受控恢复、非法/未知拒收保守 HELD、fencing 不自动抢回；源倒退不自动换 epoch
- [ ] 源/上传/应用阻塞时独立心跳仍可工作；旧 nonce 不刷新 alive，重启后历史不冒充实时状态
- [ ] 前端原有功能读取 v2 正式投影且不混旧表；公开 recent 返回 admin_auth_required；管理明细分页 data/meta 和 record/aggregate 嵌套可查
- [ ] 日志按 counter_epoch 而非传输 stream 差分；周期变化、缺基线与重载未观测尾部保留 partial，不宣称零丢失
- [ ] 无 prompt/response/logbody/key/private URL 泄漏；保留 README 所列 Router ERROR 与退出末尾日志计数限制

可靠模式不消除核心未排空日志事件任务的退出警告，也不消除冷启动重复 Router 挂载 ERROR；
这些是遗留框架边界，与新增可靠批次/心跳能力分开验收。

