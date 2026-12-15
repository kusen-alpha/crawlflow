# 错误处理

## 异常层次

```text
CrawlflowError
├── FlowConfigError          # Flow/Stage 定义不合法
├── RunExistsError           # run_id 已存在
├── RunNotFoundError         # run_id 不存在
├── RunLockedError           # 另一个驱动者持有该 Run 的租约
├── RunInterrupted           # 暂停/取消在 checkpoint 被观察到
├── SnapshotConflictError    # CAS 版本冲突
├── StateSerializationError  # state 无法被存储 codec 编码
├── ContractError            # Job 返回多个或未知分支目标（编程错误）
├── CommandError             # 指令不存在或不属于该 worker
├── StageTimeoutError        # Job 或 Stage 单次尝试超时
├── SubRunError              # 子 Run 异常消失、join 超时或执行器无空闲 worker
└── ControlError             # 控制面请求错误（status_code=400）
    ├── NotFoundError        # status_code=404
    └── ConflictError        # status_code=409
```

所有异常定义在 `crawlflow.errors`，并从 `crawlflow` 顶层导出；`ControlError` 及其子类定义在
`crawlflow.control.core`，顶层同样可用。`crawlflow.hooks`、`crawlflow.registry`、`crawlflow.worker`
是子模块，不承载异常类型。

## 触发条件

| 异常 | 触发场景 | 建议处理 |
| --- | --- | --- |
| `FlowConfigError` | Flow 名称/Stage 名称为空或重复、`timeout<=0`、`on_error` 非法、`retry` 类型错误、`Policy` 参数非法、`next_stages` 指向未知 Stage/自身/重复、`entry` 为空或含未知/重复/有上游的 Stage、`next_limit` 非法、存在环、无法规范化为 Stage、`hooks` 非法或签名无法接受入参、同一钩子位重复登记同一监听器、非可调用监听器、未知钩子 kind、`classmethod` Job、Flow 构建后修改已冻结的 Stage 属性、Flow 未注册 | 修正流程定义，属于编程错误，不应在运行时捕获重试 |
| `RunExistsError` | `engine.run` / `engine.create` / `App.start` 使用已存在的 `run_id` | 换新 `run_id`，或对已有 Run 改用 `resume`/控制面指令 |
| `RunNotFoundError` | 查询/续跑/写入事件或指令时 `run_id` 不存在；`App.resume` 传入未知 ID | 检查 ID 来源；控制面场景一般已转成 404 |
| `RunLockedError` | `engine.run`/`engine.resume` 的租约认领失败，另一个进程或驱动者正在执行该 Run | 等待其停止（租约到期或主动释放）后再续跑；控制面会先转成 409 |
| `RunInterrupted` | `ctx.checkpoint()` 或等待协调许可/`join` 时发现运行被暂停或取消 | 正常流程，不要捕获；引擎把 Stage 放回 `pending` |
| `SnapshotConflictError` | `save_snapshot` 时版本号已被其他写入者推进 | 重新读取快照后重试；约定单 Run 单写入者 |
| `StateSerializationError` | `initial_state`、`inject` 或运行时写入的 `state` 无法被 codec（默认 JSON）编码 | 只放 JSON 可序列化值；连接/浏览器等放 `runtime` |
| `ContractError` | Job 返回未声明、多个或不可用（unused）的分支目标 | 修正 Stage 实现；引擎不重试、不按 `on_error` 跳过 |
| `CommandError` | `complete_command` 的指令不存在、已不是 `claimed`，或不属于传入的 `worker_id` | 检查 worker 是否重复完成或租约已丢失 |
| `StageTimeoutError` | Job 超过 `job.timeout` 或 Stage 单次尝试预算耗尽 | 视为 Job 失败参与该 Job 重试；预算耗尽后整段进入 Stage 重试/失败策略 |
| `SubRunError` | `join` 后子 Run 快照消失；`ctx.join(timeout=)` 超时；执行器没有空闲 worker 可留给子 Run | 检查子 Flow 是否注册、调大执行器或减少同时 join 的父 Stage |
| `ControlError` | 控制面参数非法（未知状态、`limit` 越界、空的注入对象、注入 `state` 不可序列化） | 修正请求参数 |
| `NotFoundError` | 运行/Stage 不存在，或 Stage 未在 `visible_stages` 内 | 检查 `run_id` 与暴露配置 |
| `ConflictError` | 状态不允许（如暂停非 `running`、重试非 `failed/skipped`、注入已 `succeeded`、恢复已 `succeeded`）；`expected_version` 不符；并发修改；恢复/重试时该 Run 仍被其他驱动者持有 | 先查询最新状态与租约归属再决定是否重试 |

## 与重试的关系

Job 内抛出的**任何异常**（包括 `StageTimeoutError` 与 `SubRunError`——但子 Run 失败本身不经异常传递）
先进入该 Job 的重试；耗尽后必需 Job 使 Stage 失败，`required=False` 只记录。随后 Stage 失败再进入
Stage 级重试与 `on_error` 策略。

`RunInterrupted` 例外：它表示协作式中断，Stage 被重置为 `pending`，不计入 Stage 失败重试；但 Job 与 Stage
的生命周期 `on_error` 钩子会在最终中断时各触发一次（写入随中断快照提交）。

`ContractError` 是编程错误：引擎立即把运行置为 `failed`，**不重试**、**不应用 `on_error="skip"` 跳过**，
并在 `stage_failed` / `job_failed` 事件的 `data` 中写入 `"contract": true`；Stage 生命周期 `on_error` 钩子
仍会作为失败收尾触发一次。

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

子 Run 的失败是**数据**：`ctx.join` 不抛异常，只返回 `RunSummary`；父 Stage 自行读取 `status`/`error`
并决定是否抛错。若父 Stage 因此抛异常，则按本 Stage 的重试/失败策略处理。

worker 回调的异常不会中断轮询：`claim_and_run` 捕获后写入 `command_done`，`result` 形如
`"failed: RuntimeError: worker boom"`。若完成时租约已被其他 worker 接管，`complete_command` 抛
`CommandError`，`claim_and_run` 记日志后放弃写入结果。

## HTTP 映射

FastAPI 适配器把 `ControlError.status_code` 转为响应状态码，`detail` 为异常信息。非 `ControlError`
异常不会在适配器内捕获；`build_app_router` 的 `POST /runs` 额外把 `FlowConfigError` 映射为 404、
`StateSerializationError` 映射为 400、`RunExistsError` 与 `RuntimeError`（App 未开启）映射为 409。
`App.resume` 对已成功的运行抛 `ConflictError`；控制面的 `resume`/`retry` 在该 Run 仍被其他驱动者
持有时也返回 409。
