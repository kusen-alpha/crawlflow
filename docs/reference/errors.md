# 错误处理

## 异常层次

```text
CrawlflowError
├── FlowConfigError          # Flow/Stage/Job 定义不合法（含执行后端、环境嵌套/进程可导入性校验）
├── RunExistsError           # run_id 已存在
├── RunNotFoundError         # run_id 不存在
├── RunLockedError           # 另一个驱动者持有该 Run 的租约
├── RunInterrupted           # 暂停/取消在 checkpoint 被观察到（或 process 取消宽限强杀）
├── SnapshotConflictError    # CAS 版本冲突
├── StateSerializationError  # state/signal payload 无法被存储 codec 编码
├── SignalConflictError      # 信号幂等键被用于不同的运行/名称/负载
├── CommandError             # 指令不存在、已不是 claimed 或不属于该 worker
├── StageTimeoutError        # Job 单次尝试超时，或 process 任务硬超时（历史名称）
├── ProcessExecutionError    # process 子进程崩溃、IPC 断开或返回内部错误
├── WaitTimeoutError         # ctx.wait 超时且无待消费信号
├── ResourceError            # 资源作用域/句柄/resolver 注册校验失败、作用域不可用或资源释放失败
│   ├── ResourceStaleError   # ctx.resolve 的身份校验（verify）拒绝或抛错
│   └── ResourceLeaseError   # 持久化资源租约已被其他 owner 持有
├── RunSuspended             # 内部：ctx.wait 挂起控制流（不顶层导出、不对外抛出）
└── ControlError             # 控制面请求错误（status_code=400）
    ├── NotFoundError        # status_code=404
    └── ConflictError        # status_code=409
```

所有公开异常定义在 `crawlflow.errors`，并从 `crawlflow` 顶层导出；`ControlError` 及其子类定义在
`crawlflow.control.core`，顶层同样可用。`crawlflow.hooks`、`crawlflow.registry`、`crawlflow.worker`、
`crawlflow.process_backend` 是子模块，不承载额外公开异常类型。`RunSuspended` 是 wait 挂起的内部异常
（定义在 `crawlflow.errors`，仅 Engine 内部使用，不在顶层 `__all__` 中，也不对外抛出）。0.7 已移除
`ContractError`（环回/契约检查）与 `SubRunError`（子 Run）。

## 触发条件

| 异常 | 触发场景 | 建议处理 |
| --- | --- | --- |
| `FlowConfigError` | Flow 名称为空或非字符串、`entry_executor` 取值非法、`entry` 或 `next_stages` 目标不是 `Stage` 实例/子类（含普通函数、可调用对象、`Job`）、Stage 名称为空、重复或成环、`next_stages` 写成方法、`as_stage` 无法规范化、`parallel()` 混合 Job 与 Stage 或无可并行条目、`parallel(...)` 的 `max_workers` 非 `None`/正整数（或为 `bool`/`0`）、`parallel(...)` 的 `executor` 取值非法、`policies` 含非 `Policy` 元素（Stage 的 `policies` 还必须是元组）、`hooks` 非 `Hooks` 实例、`jobs` 为空或含非 `Job`/`JobGroup` 条目、`JobGroup` 含非 `Job`、`Group` 为空或 `max_workers` 非法、Job 名称为空或同 Stage 内重复、Job `timeout<=0`、`retry` 非 `RetryPolicy`、`on_error` 非法或不是 `OnError` 枚举、process 环境（入口 process 或外层 process 组）内再声明 process Job 组或 process Stage 组（嵌套 process）、Job 可调用对象无法接受 1 个参数、`classmethod` Job、钩子签名无法接受入参、同一钩子位重复登记同一监听器、非可调用监听器、未知钩子 `kind`、process 入口 Stage 或其 Job/钩子、process Job 组内 Job/钩子不可按模块路径 pickle 还原、Flow 构建后修改已冻结的 Stage 属性、Flow 未注册、`flow.stage("未知")` 或 `flow.index_of("未知")`、`App.start` 使用未注册 Flow | 修正流程定义，属于编程错误，不应在运行时捕获重试 |
| `RunExistsError` | `engine.run` / `engine.create` / `App.start` 使用已存在的 `run_id` | 换新 `run_id`，或对已有 Run 改用 `resume`/控制面指令 |
| `RunNotFoundError` | 查询/续跑/写入事件或指令时 `run_id` 不存在；`engine.checkpoint` 或 `App.resume` 传入未知 ID；signal 目标 Run 不存在 | 检查 ID 来源；控制面场景一般已转成 404 |
| `RunLockedError` | `engine.run`/`engine.resume` 的租约认领失败，另一个进程或驱动者正在执行该 Run | 等待其停止（租约到期或主动释放）后再续跑；控制面会先转成 409 |
| `RunInterrupted` | `ctx.checkpoint()` 发现运行被暂停或取消；process `cancel` 超过 `cancel_grace` 被强杀 | 正常流程，不要捕获；引擎把 Stage 放回 `pending`（保留 Job 摘要与 `partial_state`），不消耗 Job 重试 |
| `SnapshotConflictError` | `save_snapshot` 时版本号已被其他写入者推进 | 重新读取快照后重试；约定单 Run 单写入者 |
| `StateSerializationError` | `initial_state`、`inject`、运行时写入的 `state`、`ctx.emit` 负载或 signal payload 无法被 codec（默认 JSON）编码 | 只放 JSON 可序列化值；连接/浏览器等放 `runtime` |
| `SignalConflictError` | `StateStore.add_signal` 收到已存在的 `signal_id`，但目标运行、名称或负载与已存记录不同 | 复用同一幂等键时保持请求一致，或改用新的 `signal_id` |
| `CommandError` | `complete_command` 的指令不存在、已不是 `claimed`，或不属于传入的 `worker_id` | 检查 worker 是否重复完成或租约已丢失 |
| `StageTimeoutError` | Job 超过 `job.timeout`（阻塞线程或异步 Job 超时，错误消息形如 `stage '<label>' timed out after <timeout>s`），或 process Job 组的父进程硬超时（`process task timed out after <timeout>s`），或 process 子进程内 Job 超时 | 视为 Job 失败参与该 Job 的 `RetryPolicy` 重试与 `on_error` 策略；注意异常名为历史名称，Stage 自身已没有 timeout 配置 |
| `ProcessExecutionError` | process 子进程崩溃/`os._exit`、IPC 断开、executor 构造/派发失败、进程池已关闭或子进程返回内部错误 | 按普通 Job/Stage 失败与重试处理；检查子进程函数是否调用 os._exit 或不可导入依赖 |
| `WaitTimeoutError` | `ctx.wait(name, timeout=...)` 的等待记录过期且无同 `name` 待消费信号 | 按普通 Job 失败/重试处理；需要时增大 timeout 或重新投递信号 |
| `ResourceError` | `ResourceRef` 校验失败（kind/id 非空、meta 非 dict 或不可 JSON 序列化、`from_dict` 含未知键）；`register_resolver` 参数非法或同 kind 重复注册、`unregister_resolver` 未注册 kind；作用域已关闭时 `acquire`/`resolve`；非 Job 上下文请求 `scope="task"` 或无 App 作用域时请求 `scope="app"`；process 子进程请求持久租约；resolver `release` 或租约释放失败聚合；`resolve_resource`/`release_resource` 遇到未注册 kind | 修正资源定义或作用域用法；Job 内按失败/重试策略处理 |
| `ResourceStaleError` | `ctx.resolve` 经 resolver 解析后 `verify` 返回假值或抛错（会先释放该对象） | 视为资源身份失效：重新定位资源或用新 `ResourceRef` 重试；业务上可按普通 Job 失败/重试处理 |
| `ResourceLeaseError` | `ctx.resolve(..., lease=...)` 申请持久化资源租约时，目标资源被其他 owner 以未过期租约持有 | 稍后重试或使用其他资源；确认旧持有者释放/租约过期后再解析 |
| `ControlError` | 控制面参数非法（未知状态、`limit` 越界、空的注入对象、注入 `state` 不可序列化、`labels` 类型非法、signal 名称为空/负载不可序列化、`retry` 的 `mode` 非法、游标/排序非法）；实例带机器可读 `code` | 修正请求参数（HTTP 400） |
| `NotFoundError` | 运行不存在；Stage 不存在；`signal` 的目标运行/邮箱存储错误 | 检查 `run_id` 与 `stage` 名称（HTTP 404） |
| `ConflictError` | 状态不允许（暂停非 `running`、重试非 `failed`、注入已 `succeeded`、恢复已 `succeeded`、对终态 Run signal）；`expected_version` 不符；并发修改；恢复/重试时该 Run 仍被其他驱动者持有；非终态或仍有未完成命令时删除；信号幂等键冲突 | 先查询最新状态与租约归属再决定是否重试（HTTP 409） |

## 与重试的关系

Job 内抛出的**任何异常**（包括 `StageTimeoutError`、`ProcessExecutionError`、`WaitTimeoutError`）先进入
该 Job 自己的 `RetryPolicy` 重试。重试耗尽后：

- `on_error="abort"`（默认）：`JobSnapshot` 置 `failed`；当前并行组内已启动的 Job 跑完、未启动的不再启动，后续 Job 组
  不再启动，Stage 置 `failed`，Run 以 `failed` 终止；
- `on_error="skip"`：`JobSnapshot` 置 `failed` 并记录错误，后续 Job 与 Stage 继续执行，Stage 最终仍可
  `succeeded`。

0.7 的 Stage 不再有独立的重试循环、超时或 `on_error` 配置，Job 也不再有 `required`；也没有环回与子 Run
失败传递：Job 是唯一的失败与重试边界。`Resource*` 异常在作用域获取、`ctx.resolve` 或清理阶段抛出，在 Job 内
同样按该 Job 的 `RetryPolicy` 与 `on_error` 处理；清理释放阶段的失败只记日志与 `cleanup_failed` 事件，
不覆盖原始错误。持久化租约的申请失败（`ResourceLeaseError`）发生在资源解析完成之后，已解析对象会被尽力释放。

`RunInterrupted` 例外：它表示协作式中断，Stage 被重置为 `pending`，不计入 Job 失败或重试；Job 与 Stage
的生命周期 `on_error` 钩子会在最终中断时各触发一次（写入随中断快照提交）。

控制面自身抛出的 `ControlError` 不会被当作 Stage 失败，它们只影响单次 HTTP 请求。客户端可按状态码分支处理：

```python
from crawlflow import ConflictError, ControlError, ControlPlane

control = ControlPlane(store=store)
try:
    control.retry(run_id="r1", stage="collect")
except ConflictError as error:
    log.info("retry rejected (HTTP 409): %s", error)
except ControlError as error:
    log.warning("control error %s: %s", error.status_code, error)
```

worker 回调的异常不会中断轮询：`claim_and_run` 捕获后写入 `command_done`，`result` 形如
`"failed: RuntimeError: worker boom"`。若完成时租约已被其他 worker 接管，`complete_command` 抛
`CommandError`，`claim_and_run` 记日志后放弃写入结果。

## HTTP 映射

标准 REST 入口（`App.api_router`）在适配器内捕获路由级异常并统一输出
`{"error": {"code", "message", "details"?}}`：请求校验失败 400 `invalid_request`；`ControlError` 使用其
`code` 与状态码（`version_conflict` 映射为 412）；宿主级 404/405/校验/500 可通过
`crawlflow.control.rest.install_error_handlers(app)` 归一。`POST /runs` 对未注册 Flow 返回 404
`flow_not_found`，重复 `run_id` 返回 409 `run_exists`（`details` 含 `run_id` 与 `location`），
不可序列化 400 `state_not_serializable`，App 未打开 503 `app_unavailable`；`DELETE /runs/{id}` 对非终态
运行返回 409 `run_not_terminal`，存在未完成命令返回 409 `run_busy`；信号幂等键冲突返回 409
`signal_conflict`。
