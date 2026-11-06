# 合规说明（COMPLIANCE）

本文件登记 `telemetry_exporter` 中**不符合插件契约**的引用点。
机器可读版本见 [`compliance.py`](compliance.py)，快照中也会携带 `compliance` 段。

## 为什么存在不合规引用

框架用 `src/app/plugin_system/api/__init__.py` 的 `PLUGIN_API_VERSIONS`
作为**合法插件 API 的唯一事实源**。加载器会校验 manifest 的 `api_version` 字段，
任何不在该表中的 key 都会被拒绝。

当前框架**尚未提供**通用遥测出口：

- 没有 `telemetry_api` —— 插件无法合规读取 `src/kernel/telemetry/` 的事件与运行统计。
- 没有受治理的 HTTP 上报 API —— 插件无法合规向外部端点推送数据。

因此本插件在**五个文件**上必须直接 import 框架内部模块才能工作
（`compat.py` 取数、`registry.py` 后台调度、`router.py` 鉴权、
`plugin.py` 路由签名、`delta_collector.py` 已提交记录查询），另有**一处**引用了框架内部的事件名常量
（`log_counter.py` 的 `LOG_OUTPUT_EVENT`）。
**这些引用已全部集中登记，并逐项标注了「将来应由哪个 API 补齐」。**

## 硬约束

> **严禁**为了消除本文件中的任何一条引用而修改 `src/`。
> 补齐 API 出口属于框架层职责，不在插件职责范围内。

## 不合规引用清单

| # | 快照字段 | 代码 import 的模块 | 符号定义于 | 使用的符号 | 位置 | 将来应由谁提供 |
|---|---|---|---|---|---|---|
| 1 | `runtime.watchdog` | `src.kernel.concurrency` | `src.kernel.concurrency.watchdog` | `get_watchdog().get_stats()` | `compat.py` | `telemetry_api.get_watchdog_stats()` |
| 2 | `runtime.task_manager` | `src.kernel.concurrency` | `src.kernel.concurrency.task_manager` | `get_task_manager().get_stats()` | `compat.py` | `telemetry_api.get_task_manager_stats()` |
| 3 | `runtime.stream_loop_manager` | `src.core.transport.distribution.stream_loop_manager` | 同左 | `get_stream_loop_manager().get_stats()` | `compat.py` | `telemetry_api.get_stream_loop_stats()` |
| 4 | `http.auth` | `src.core.utils.security` | 同左 | `VerifiedDep` / `get_api_key` | `router.py` | `security_api`（鉴权依赖） |
| 5 | `http.core_config` | `src.core.config.core_config` | 同左 | `get_core_config().http_router.api_keys` | `router.py` | `config_api` 暴露核心配置只读视图 |
| 6 | `scheduling.task_manager` | `src.kernel.concurrency` | `src.kernel.concurrency.task_manager` | `get_task_manager().create_task()` | `registry.py` | `plugin_api` 暴露 `create_task` |
| 7 | `router.signature` | `src.core.components.types` | 同左 | `ComponentType` / `build_signature()` | `plugin.py` | `router_api` 直接返回 `{完整签名: Router 类}` |
| 8 | `logs.event_subscription` | *（无 import，见下）* | `src.kernel.logger` | `LOG_OUTPUT_EVENT` | `log_counter.py` | `log_api` 导出事件名常量或提供 `get_log_level_counts()` |
| 9 | `llm.delta_queries` | `src.kernel.llm` | `src.kernel.llm.stats.collector` | `get_llm_stats_collector()._db.execute_read()` / `llm_requests.id` / `sqlite_sequence.seq` | `delta_collector.py` | `llm_api` 提供已提交记录游标与有界分页查询（待补） |

> 「代码 import 的模块」是 import 语句**字面**写出的路径，「符号定义于」是符号
> 真正所在的子模块。两者不同是因为 `from src.kernel.concurrency import get_watchdog`
> 导入的是父包。做迁移动作时以「代码 import 的模块」定位，以「符号定义于」理解。

> **第 8 条是唯一一条「无 import」的登记项**：它引用的
> `src.kernel.logger.LOG_OUTPUT_EVENT` 只是一个**事件名字符串**
> （`"log_output"`），插件在 `log_counter.py` 里直接写字面量，
> **不 import** 该模块——这样框架改名/改值时插件退化成「收不到事件」
> 而非 import 崩溃。`module` 字段记录的是该常量的**定义位置**。
> 真正的不合规之处在于：框架没有通过 `log_api` 暴露这个事件名，
> 也没有提供按日志级别计数的现成 API。
>
> 订阅的**存活自检**采用**哨兵事件自检投递**：采集前用
> `event_api.publish_event` 发一条带哨兵级别的事件，再看哨兵计数是否
> 自增——自增即说明回调确实还活着。它**不**依赖全局的
> `temporary_handler_count`（那个信号做不到：只要总线上还有别的插件的
> 临时订阅，我们的订阅死了它也非零，会导致计数静默冻结）。
> 两条路径都只用 `event_api` 的公开能力，故无需额外登记。

前三条收敛在 [`compat.py`](compat.py)，第 6 条收敛在 [`registry.py`](registry.py)，
第 4、5 条收敛在 [`router.py`](router.py)，第 7 条收敛在 [`plugin.py`](plugin.py)，
第 8 条收敛在 [`log_counter.py`](log_counter.py)。
第 9 条收敛在 `delta_collector.py`，实际导入 `src.kernel.llm` 并使用私有数据库读取出口。
**未登记模块不得裸 import 框架内部模块。**

`test_docs_consistency.py::test_all_framework_internal_imports_are_registered`
用 AST 扫描全部 `*.py`，任何未登记的 `src.*` 裸 import 都会让测试失败。

### 附带说明：在途采集的 Future

**在途采集**（[`hub.py`](hub.py)）用 `asyncio.ensure_future()` 创建 single-flight 任务。

- 这与 task_manager 用法**本质不同**：`task_manager.create_task()` 只接受协程，
  无法接管已创建的 Future；而 single-flight 需要一个能被多个调用方
  `await` 共享的 Future 对象（协程无法被多方 await）。
- 因此这里使用了裸 `ensure_future`，属不合规引用。
- 已通过 `Hub._inflight_tasks` 登记在途任务，确保 `stop()` 时可取消，
  避免插件卸载后仍有采集在跑；但它未纳入框架 task_manager，
  框架关停时不会等待它。

该点说明常量为 `registry.NON_INFLIGHT_COMPLIANCE_NOTE`，通过
`GET <prefix>/compliance` 与 `/telemetry compliance` 输出。

第 6 条的调度说明见 `registry.NON_SCHEDULING_COMPLIANCE_NOTE`。

### HTTP 外发

`exporter.py` 使用 `httpx` 直接创建 HTTP 客户端向自建端点 POST。
框架当前亦无受治理的插件 HTTP 上报 API，故此路径同样无 API 支撑。

安全上的取舍已内建于实现：

- `exporter.enabled` 与 `endpoint` **默认关闭**，未配置时绝不会发出任何网络请求。
- 鉴权信息只从配置读取，**不硬编码任何密钥**。

## 降级保证

每一处不合规引用都必须独立降级：取不到时该段输出
`{"available": false, "reason": "..."}`，**绝不允许**因单点失败导致整次采集抛错。
`compat.py` 的三个 getter 各自 `try/except` 并返回 `None`，
由 `collect_runtime()` 统一转成不可用标记；`get_runtime_stats()` 提供单项复用出口。
`log_counter.py` 的订阅失败会退化为「未订阅」状态，
`collect_logs()` 据此输出不可用标记——**不会**把「订阅失败」伪装成
「错误数为 0」（那会让运维误以为系统健康）。

`reason` **只保留异常类型名**：异常原文可能内嵌本机绝对路径与用户名，
而该字段会随快照 POST 给外部接收方。原文仅写入本地日志。

## 补齐后的迁移动作

框架补齐 `telemetry_api` 后：

1. 删除 `compat.py` 中对应 getter 的函数体，改为调用 `telemetry_api`。
2. 从 `compliance.NON_COMPLIANT_REFERENCES` 中移除对应条目。
3. 在 `manifest.json` 的 `api_version` 中加入 `telemetry_api`。
4. `registry.py` 的定时调度改为受治理的调度出口，删除 `NON_SCHEDULING_COMPLIANCE_NOTE`。
5. `hub.py` 的 single-flight 改为受治理的一次性任务出口，删除 `NON_INFLIGHT_COMPLIANCE_NOTE`。
6. 重跑 `verify_plugin.py` 与全部测试；`GET <prefix>/compliance` 应返回 `count: 0`。
