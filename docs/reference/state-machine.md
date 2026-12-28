# 状态机与事件

## 运行状态

```mermaid
stateDiagram-v2
    [*] --> queued: App.start（配置准入或 delay>0，run_queued）
    [*] --> running: engine.create / App.start（立即执行，run_started）
    queued --> running: 调度线程准入 / 到期（首次准入追加 run_started）
    running --> queued: Job 延迟退避重试（due_at START）/ 等待唤醒但无准入槽位
    running --> waiting: ctx.wait 无信号（run_waiting）
    waiting --> running: signal / 超时唤醒且有准入槽位
    waiting --> queued: signal / 超时唤醒但无准入槽位
    running --> succeeded: 全部 Stage succeeded
    running --> failed: 某 Stage failed / Flow 钩子失败
    running --> paused: 控制面 pause
    paused --> running: 控制面 resume / App.resume（reason=manual）
    running --> cancelled: 控制面 cancel
    queued --> cancelled: 控制面 cancel
    waiting --> cancelled: 控制面 cancel
    paused --> cancelled: 控制面 cancel
    cancelled --> running: 控制面 resume / App.resume（reason=manual）
    failed --> queued: 控制面 retry（注入 admit 时）
    failed --> running: 控制面 retry（无 admit 时）
    succeeded --> [*]
    failed --> [*]
```

| 值 | 含义 |
| --- | --- |
| `queued` | 等待准入或到期（`max_active_runs` / `label_limits`、`delay`、Job 延迟退避重试、等待唤醒无槽位）；不占 worker/准入槽位，不领取指令（`claim_command` 只领取 `running` 运行的指令） |
| `running` | 正在执行；可能刚创建、START 指令尚未被消费 |
| `waiting` | 至少一个 Stage 在 `ctx.wait` 持久化等待；释放 worker 与准入槽位，信号可早到缓存 |
| `paused` | 协作式暂停；Stage 在下一个 `checkpoint`/边界停下；thread 作用域保留 |
| `succeeded` | 全部 Stage 为 `succeeded`（`on_error="skip"` 的 Job 失败记录在 `JobSnapshot` 中，不影响 Stage 成功） |
| `failed` | 某 Stage 失败或 Flow 钩子失败；未启动的 Stage 保持 `pending` |
| `cancelled` | 控制面取消；可经 `resume` 重新启动；终态触发作用域清理 |

- 0.7 没有子 Run：`pause` / `resume` / `cancel` 只作用于目标 Run，没有级联。
- `cancel` 允许 `queued` / `running` / `waiting` / `paused`；`pause` 只允许 `running`；`signal` 接受
  `queued` / `running` / `waiting` / `paused`，终态 409。
- `engine.resume` 对 `succeeded`/`failed`/`cancelled` 直接返回；`ControlPlane.resume` 才把 `cancelled`
  重新拉回 `running`；`paused` 中断的 Stage 在 `resume` 时重置为 `pending`。失败的运行要继续，必须先用
  `ControlPlane.retry` 重置失败 Stage。
- 驱动前引擎必须取得该 Run 的运行租约；另一驱动者持有有效租约时 `engine.resume` 抛 `RunLockedError`，
  控制面的 `resume`/`retry` 返回 409。`App` 只回收租约已过期且无 pending 指令的 `running` 运行。
- `queued` Run 准入由 App 调度线程按 `priority` 降序、`created_at` 升序调用存储 `try_admit_run` 原子完成
  （即使未配置上限，也会把到期的 `queued` 运行迁移为 `running`，用于延迟启动与非阻塞退避）。
- 等待唤醒：`signal` 命中同名等待或等待超时后，`_wake_waiting` 把状态置 `queued`（App 注入 `admit`
  回调时）或直接 `running`（裸 ControlPlane），清/保留等待并追加 `run_resumed`（`reason="signal"` 或
  `"timeout"`）；App 随即尝试准入，有空槽则回到 `running`。
- Job 延迟退避在 App/FlowRegistry 驱动下：`RetryPolicy.backoff > 0` 触发后 Stage 回到 `pending`（保留
  `jobs` 与 `partial_state`），Run 转 `queued`，入队带 `due_at` 的 `START` 指令并追加
  `command_enqueued`；调度线程到期后重新准入，不阻塞 worker。

## Stage 状态

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running: 计划中就绪的 pending Stage（visits+1，stage_started）
    running --> succeeded: Job 计划完成，提交 working state 差异，stage_succeeded
    running --> failed: abort Job 失败 / Stage 或 Job 钩子失败，stage_failed
    running --> pending: 暂停/取消中断、ctx.wait 挂起、Job 延迟退避（保留 jobs 与 partial_state）
    pending --> running: 续跑 / 信号唤醒 / 控制面 retry 后重跑（跳过已成功 Job）
    failed --> pending: 控制面 retry（仅重置该 Stage 自身）
```

| 值 | 含义 |
| --- | --- |
| `pending` | 尚未执行；前驱未完成或失败后不再启动的 Stage 保持此状态 |
| `running` | 执行中（每次进入执行一次 Job 计划，不重试） |
| `succeeded` | 成功，`state` 差异已提交，`partial_state` 清空 |
| `failed` | 失败，`partial_state` 保留供续跑但**不合并**进已提交的 `run.state` |

- 0.7 `StageStatus` **没有 `skipped`**：没有 `on_error="skip"` 的 Stage，也没有不可达的 unused Stage。
- Stage 没有 `timeout`、`retry`、`on_error`、`retry_unfinished` 配置；每次进入（visit）只执行一次
  Job 计划，没有 Stage 重试循环。`visits` 累计进入次数；`ctx.attempt` 即当前 visit 序号。
  `StageSnapshot` 没有 `attempts` / `retry_at` / `retry_attempt`。
- 调度按编译后的 `next_stages` 计划：串行后缀中前驱 `succeeded` 后才启动下一个 Stage；`parallel(...)`
  组按组自身的 `max_workers`（`None` 不限）并发，组内分支全部结束后才进入后续计划。任一 Stage 为 `failed`
  且无在途任务时 Run 收尾为 `failed`，此前不再启动新 Stage；全部 Stage `succeeded` 时收尾为
  `succeeded`。就绪 Stage 存在未满足等待时 Run 转 `waiting`，暂不启动其他就绪 Stage。
- 失败语义由 Job 的 `on_error` 决定：`abort` 时组内已启动的 Job 跑完、未启动的不再启动，后续 Job 组不启动，Stage 置 `failed`，
  Run 置 `failed`；`skip` 时该 Job 在 `JobSnapshot` 中记 `failed`，后续 Job / Stage 继续，Stage 仍可
  `succeeded`。
- `ctx.wait` 挂起时 Stage/Job 回 `pending`，快照写入 `WaitRecord`（`stage`、`job`、`name`、`deadline`、
  `created_at`）并保留 `partial_state` 与已成功 Job；过期 `WaitRecord` 只在调度线程唤醒后保留到重跑时被
  识别并抛 `WaitTimeoutError`。
- 成功提交 working state 相对 Stage 开始状态的差异；失败时不提交 working 差异，只提交 `on_error` 钩子
  写入的错误变更；`partial_state` 留给续跑 / 控制面 retry。
- 控制面 `retry` **只允许 `failed` Stage**，**只重置该 Stage 自身**（没有下游/后代追踪）；未启动的
  Stage 本来就是 `pending`，恢复后按计划继续。默认 `mode="unfinished"` 保留已成功 Job 与
  `partial_state`；`mode="all"` 清空 Job 摘要与 `partial_state` 整段重跑。
- `retry(..., job=<name>)` 严格只重试一个失败 Job：目标 Job 回到 `pending`，其它失败 Job 保持 `failed`，
  `partial_state` 保留；恢复时已成功与仍失败的 Job 都不执行。目标 Job 成功后若仍有 `on_error="abort"` 的
  失败 Job，Stage 判为 `failed`；若剩余失败 Job 都是 `on_error="skip"`，Stage 可成功。

## Job 状态

`StageSnapshot.jobs` 保存每个 Job 的状态（`StageStatus` 同套枚举）：

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running: 轮到该 Job（attempts+1，job_started）
    running --> succeeded: 合并工作副本，job_finished
    running --> running: 失败且还有重试余量（job_retry_scheduled）
    running --> pending: 失败等待重试 / 延迟退避 / ctx.wait 挂起 / 中断
    running --> failed: 重试耗尽（job_failed）
    pending --> running: 下一次尝试 / 续跑重跑（跳过 succeeded Job）
    failed --> pending: Stage 续跑或控制面 retry 重置（mode=all 清空重跑）
```

- Job 失败按 `RetryPolicy` 在 Job 内重试：`JobSnapshot.attempts` 累计实际调用次数，`started_at` /
  `finished_at` / `error` 记录最近状态；`retry_at` / `retry_attempt` 记录非阻塞延迟重试进度（App 驱动下
  `backoff > 0`），重试成功或最终失败后 `retry_attempt` 归零。
- `on_error="abort"`（默认）：当前并行组内已启动的 Job 跑完、未启动的不再启动，后续 Job 组不再启动，Stage 置
  `failed`，Run 置 `failed`。
- `on_error="skip"`：`JobSnapshot` 记 `failed` 与错误，后续 Job / 并行组与 Stage 继续执行，Stage 仍可
  `succeeded`。
- Job 摘要随快照持久化；`StageSnapshot.partial_state` + 跳过 `succeeded` 的 Job 是默认的 Job 级续跑
  语义（恢复、暂停续跑、控制面 retry `unfinished` 共用）。
- `job_started` / `job_finished` 载荷含 `job`、`attempt`、`on_error`；`job_failed` 另含 `error`，中断时
  附 `"interrupted": true`；`job_retry_scheduled` 另含 `error` 与 `backoff`。

## 指令状态

```mermaid
stateDiagram-v2
    [*] --> pending: 入队（默认 kind=start）
    pending --> claimed: worker 认领
    claimed --> pending: 租约过期（下次认领回收）
    claimed --> claimed: renew_command 续约
    claimed --> done: complete_command（校验 worker_id 归属）
    done --> [*]
```

| 种类 | 用途 |
| --- | --- |
| `start` | 默认值；`App.start`、`App.resume`、崩溃回收、等待唤醒，以及控制面 `retry`（`stage` 记录被重试的 Stage） |
| `retry` | 调用方自行区分语义时的标记；worker 回调自行解释，执行路径与 `start` 相同 |

指令带 `due_at`（到期时间，入队默认 now）与 `priority`（继承 `Run.priority`）。`claim_command` 只
领取 `due_at <= now` 且所属 Run 状态为 `running` 的 `pending` 指令，按 `-priority, due_at, created_at, id`
排序。去重维度 `(run_id, stage, kind)` **只针对 pending 指令**：同维度已有 `pending` 时
`enqueue_command` 返回已有指令；已 `claimed` 的指令不阻止延迟退避重试入队下一次执行。
`complete_command` 要求指令仍为 `claimed` 且由同一 `worker_id` 持有，否则抛 `CommandError`。

## 事件目录

`seq` 由存储分配，同一 Run 内单调递增；`events(after_seq=...)` 用于游标消费。0.7 精确事件集合如下
（已删除 `sub_run_started`、`sub_run_finished`、`stage_skipped`、`stage_retry_scheduled`）：

| 事件 | `stage` | `data` |
| --- | --- | --- |
| `run_queued` | `None` | `{}` |
| `run_started` | `None` | `{}` |
| `run_resumed` | `None` | `{"reason": "manual"}` 或 `{"reason": "signal"\|"timeout", "signal": str}` |
| `run_waiting` | `None` | `{}` |
| `signal_received` | `None` | `{"name": str, "signal_id": str}` |
| `wait_timeout` | `None` | `{"name": str}` |
| `cleanup_failed` | `None`（Run/子进程作用域清理）或触发清理的 Stage 名（Job 任务作用域） | `{"key": str \| None, "error": str}`；Job 任务作用域清理另含 `"job": str` |
| `custom` | 当前 Stage | `{"name": str, "payload": dict}`（来自 `ctx.emit`） |
| `run_succeeded` | `None` | `{}` |
| `run_failed` | 失败 Stage 或 `None`（Flow 钩子失败） | `{"error": str}` |
| `run_paused` | `None` | `{}` |
| `run_cancelled` | `None` | `{}` |
| `state_injected` | `None` | `{"keys": [排序后的键]}` |
| `stage_started` | Stage 名 | `{"visit": int}` |
| `stage_succeeded` | Stage 名 | `{"visit": int}` |
| `stage_failed` | Stage 名 | `{"error": str}` |
| `job_started` | Stage 名 | `{"job": str, "attempt": int, "on_error": "abort"\|"skip"}` |
| `job_finished` | Stage 名 | `{"job": str, "attempt": int, "on_error": "abort"\|"skip"}` |
| `job_failed` | Stage 名 | `{"job": str, "attempt": int, "on_error": "abort"\|"skip", "error": str}`；checkpoint 中断附 `"interrupted": true` |
| `job_retry_scheduled` | Stage 名 | `{"job": str, "attempt": int, "on_error": "abort"\|"skip", "error": str, "backoff": float}` |
| `command_enqueued` | 控制面 retry / 延迟退避为 Stage 名；resume / 唤醒为 `None` | `{"command_id": str}`；延迟退避附 `"due_at": float` |
| `command_claimed` | 指令的 `stage`（`start` 多为 `None`） | `{"command_id": str, "worker_id": str}` |
| `command_done` | 指令的 `stage`（`start` 多为 `None`） | `{"command_id": str, "result": str}` |

`command_done.result`：`"ok"` 或 `"failed: <异常类型>: <信息>"`。任何事件 `data` 都不含
`parent_run_id`。自定义事件 `custom` 的 `data` 固定为 `{"name": <事件名>, "payload": <dict>}`；
`EventHooks.subscribe(name, ...)` 按此 `name` 或内置事件类型值匹配。`run_resumed.reason`：`manual`
（控制面/引擎恢复）、`signal`（信号唤醒）、`timeout`（等待超时唤醒）。

## 生命周期钩子时点

完整语义、多监听器与异常传播规则见 [生命周期钩子](../guides/hooks.md)。生命周期钩子**不新增事件**，
状态图与事件目录不变。`on_start` / `on_end` 是执行环节，`on_error` 只在最终失败/中断时触发一次：

| 层 | 钩子 | 相对事件与提交 |
| --- | --- | --- |
| Job | `on_start` | 每次 Job 尝试调用前（含重试）；全部通过后发 `job_started`。失败则本次尝试失败（走 Job 重试/失败路径），不发 `job_started` |
| Job | `on_end` | 业务成功后、合并/落盘与 `job_finished` 前；失败则本次尝试失败（走 Job 重试/失败路径） |
| Job | `on_error` | 最终失败/中断时、失败快照落盘与 `job_failed` 前（重试不触发；`on_error=skip` 也触发） |
| Stage | `on_start` | Job 计划开始前；全部通过后发 `stage_started`。失败则本次 Stage 进入失败（Stage 不重试），不发 `stage_started` |
| Stage | `on_end` | Job 计划成功后、`stage_succeeded` 落盘与事件前；失败则 Stage 失败 |
| Stage | `on_error` | 最终失败/中断时、失败快照落盘与 `stage_failed` 前；中断时在 Stage 重置为 `pending` 前 |
| Flow | `on_start` | 首次运行开始前（`resume` 不重触发）；失败则 Run 不执行任何 Stage，以钩子错误落盘 `failed` |
| Flow | `on_end` | 仅 `succeeded` 提交与 `run_succeeded` 事件前；失败则改为 `failed` 并走 Flow `on_error` |
| Flow | `on_error` | 仅 `failed` 终态提交与 `run_failed` 事件前，错误参数为 `snapshot.error` 字符串 |

- 统一执行链：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件；`on_start` / `on_end` 监听器共享同一活
  `Context`，写入随成功结果提交；任一监听器抛错即停止该槽位并按该层既有失败/重试路径传播（Job 走重试/
  失败路径，Stage 直接失败，Flow 使 Run 失败）。
- `on_error` 的写入随失败快照提交；自身异常只记日志、不覆盖原始错误、不重试。同一槽位部分监听器失败时，
  该槽位写入整体回滚。
- `paused` / `cancelled` 不触发 Flow 任何钩子（取消不触发 `on_end`），`resume` 不重新触发 Flow `on_start`。
- `RunInterrupted` 最终中断会触发 Job 与 Stage 的 `on_error` 各一次。运行期增删监听器只影响之后的触发。
- `async def` 钩子走引擎异步通道，无独立超时；在已运行 asyncio 循环的线程内会抛 `CrawlflowError`。

## 快照字段

`RunSnapshot` 是存储的权威记录：

| 字段 | 说明 |
| --- | --- |
| `run_id` / `flow_name` | 标识 |
| `status` | `RunStatus` |
| `version` | CAS 版本号；创建后为 1，每次 `save_snapshot` +1 |
| `created_at` / `updated_at` | Unix 时间戳（秒） |
| `stages` | `dict[str, StageSnapshot]`，保持 Flow 链顺序 |
| `state` | 持久化状态字典 |
| `error` | 失败信息（`"<异常类型>: <信息>"`），成功时为 `None` |
| `labels` | 创建后不可变的 `dict[str, str]` 标签 |
| `priority` | 整数优先级，默认 0 |
| `waits` | `list[WaitRecord]` 持久化等待记录；`WaitRecord(stage, job, name, deadline, created_at)` |

`StageSnapshot`：

| 字段 | 说明 |
| --- | --- |
| `name` | Stage 名 |
| `status` | `StageStatus`（`pending` / `running` / `succeeded` / `failed`） |
| `visits` | 进入次数；`ctx.attempt` 即当次 visit 序号 |
| `started_at` / `finished_at` | 首次开始与最近完成时间（秒） |
| `error` | 最近一次失败信息 |
| `jobs` | `dict[str, JobSnapshot]`：每个 Job 的状态、尝试次数、错误、重试进度 |
| `partial_state` | 失败/中断/等待/延迟退避时 Stage 的工作副本（可续跑时保留），用于跳过已成功 Job |

`JobSnapshot`：

| 字段 | 说明 |
| --- | --- |
| `name` | Job 名（Stage 内唯一） |
| `status` | `StageStatus` 枚举值 |
| `attempts` | 累计实际调用次数（含重试） |
| `started_at` / `finished_at` | 首次开始与最近完成时间（秒） |
| `error` | 最近一次失败信息 |
| `retry_at` | 非阻塞延迟重试的到期时间（App 驱动下 `backoff > 0`） |
| `retry_attempt` | 已安排的重试次数（下一次尝试续接用） |

`RunSnapshot` / `RunSummary` 没有 `parent_run_id`；`StageSnapshot` 没有 `attempts` / `retry_at` /
`retry_attempt`；Run 之间不存在父子关系，`StateStore` 也没有 `children` 方法。

## 续跑

续跑不依赖游标或图计算，而是依据 Stage 计划状态与 Job 级恢复：

1. `engine.resume` 读取快照；`succeeded`/`failed`/`cancelled` 直接返回；租约被其他驱动者持有时抛
   `RunLockedError`。
2. `paused` 时把仍为 `running` 的 Stage 重置为 `pending`、运行置 `running`，若已有 Stage 进入过则追加
   `run_resumed`（`reason="manual"`）；随后沿计划取下一个就绪 Stage 继续。Stage 以
   `partial_state` 作为工作副本起点，跳过已 `succeeded` 的 Job。
3. `waiting` 由控制面 `signal` 或 App 调度线程 `expire_wait` 唤醒：提交 `run_resumed`（带 `reason`）、
   按准入结果转 `running` 或 `queued` 并入队 `START`；恢复后 Stage 重跑调用 `ctx.wait` 获取信号或抛
   `WaitTimeoutError`。信号可早到缓存，未确认占用至少一次重投。
4. thread 后端 Run 作用域跨 `pause` / `waiting` 保留（不重建、不释放 `ctx.acquire` 资源与清理回调）；
   `cancelled` / `failed` / `succeeded` 与 `engine.close()` 时 LIFO 清理；Job 每次尝试的 `task` 作用域在尝试结束时
   强制清理；`app` 作用域由 `App.close()` 在排空执行器后清理。进程崩溃重组引擎时 thread 资源才按需重新
   `acquire`，process 子进程在新 attempt 重建局部 runtime。详见 [资源与生命周期](../guides/resources.md)。
5. 要让失败的运行继续：`ControlPlane.retry(stage=...)` 只把该失败 Stage 重置为 `pending`、运行置
   `queued`（注入 `admit` 时）或 `running`、入队带 `stage` 的 `start`；worker 消费后 `engine.resume`
   从该 Stage 继续，已成功的前序 Stage 不重跑，未启动的 Stage 仍为 `pending`（恢复后按计划继续）。
   `mode="all"` 同时清空该 Stage 的 Job 摘要与 `partial_state`，整段重跑。
