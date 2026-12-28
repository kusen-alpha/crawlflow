# 整体架构

## 组件与模块

```mermaid
flowchart TB
    subgraph Host[宿主应用]
        A[业务入口 / 调度器]
        H[Web 框架]
    end
    subgraph Facade[App]
        AP["start / resume / api_router"]
        RG[FlowRegistry]
        PL["worker 线程（run_worker）"]
        SCH["调度/回收线程（准入·延迟·超时·回收）"]
        MT["维护任务线程（add_maintenance）"]
        HK[EventHooks 包装]
        CP[ControlPlane]
        EX[Executor 线程池 + 进程池 + Coordinator]
    end
    subgraph Core[Engine]
        AD["Stage 计划调度（_advance）"]
        TK["Stage 任务（_execute_stage）"]
        JP["Job 计划（串行 / parallel 组）"]
        RT["Job 重试·超时·on_error"]
        RU["资源作用域（run/task/app · acquire/resolve/清理）"]
        WT["wait / signal 挂起与邮箱"]
        LC["Hooks：Flow / Stage / Job"]
        EM["ctx.emit 自定义事件 / log_context"]
    end
    subgraph Proc[process_backend]
        PP["spawn ProcessPool + IPC"]
        CH["子进程 Engine + 局部 runtime"]
    end
    Q[["指令队列<br/>start / retry（due_at · priority）"]]
    S[("StateStore<br/>runs · run_stages · events · commands · run_leases · run_signals")]
    A --> AP
    A -->|engine.run / resume| AD
    H --> CP
    H --> AP
    AP --> RG
    AP -->|create + start| Q
    CP -->|查询 / signal| HK
    CP -->|状态转移 / retry 指令| Q
    PL -->|claim + 续约| Q
    PL -->|engine.resume| AD
    SCH -->|try_admit / expire_wait / 回收| S
    SCH --> Q
    AP --> MT
    RG --> EX
    AD -->|submit| EX
    AD --> TK
    TK --> JP
    TK --> RT
    TK --> RU
    TK --> WT
    TK --> EM
    TK -->|快照·事件| HK
    AD -->|Flow 钩子| LC
    TK -->|Stage / Job 钩子| LC
    TK -->|process 入口/组| PP
    PP --> CH
    HK --> S
    Q --> S
```

模块对应：

| 模块 | 职责 |
| --- | --- |
| `crawlflow/app.py` | `App` 装配：注册表、worker、调度/回收、控制面、可选 UI |
| `crawlflow/flow.py` | `Flow` 对外定义：入口、策略、钩子、`entry_executor` 与 `build()`；计划委托 `FlowPlan` |
| `crawlflow/plan.py` | `FlowPlan`：Stage 计划树编译、构造期静态校验、Stage 索引、`describe()`、就绪 Stage 计算与控制面计划载荷 |
| `crawlflow/stage.py` | `Stage` / `Job` / `Group`（`JobGroup` / `StageGroup`）/ `RetryPolicy` / `OnError` / `Backend` / `Hooks` 与装饰器、类内绑定、定义期校验 |
| `crawlflow/engine.py` | 驱动运行、Stage 计划调度、Job 计划、重试/失败、wait/signal、运行租约与作用域 |
| `crawlflow/context.py` | 双区 `Context` 与 `RunServices` 协议（含 `acquire_scoped` / `resolve`） |
| `crawlflow/resources.py` | `ResourceScope`、`ResourceRef`、resolver 注册表（`register_resolver` / `verify` / `release`）与 `LeaseKeeper` |
| `crawlflow/executor.py` | 固定线程池、进程池入口、运行停止通知 |
| `crawlflow/process_backend.py` | spawn 进程池、IPC 协议、子进程侧 Engine 执行（`_ChildFlow` 最小 Flow 视图） |
| `crawlflow/coordinator.py` | 进程内 `Policy` / `Coordinator` 限速、并发与互斥 |
| `crawlflow/state.py` | 状态模型、事件/指令/快照记录、`StateStore` 协议与序列化辅助 |
| `crawlflow/stores/` | `InMemoryStateStore` 与 `SQLiteStateStore`（WAL） |
| `crawlflow/control/core.py` | 框架无关的 `ControlPlane` 与 `ControlError` / `NotFoundError` / `ConflictError` |
| `crawlflow/control/rest.py`、`ui.py` | 标准 REST API、可选 `/ui` 单文件控制台（默认关闭）与宿主错误处理 |
| `crawlflow/hooks.py` | `EventHooks` 事件观察包装器 |
| `crawlflow/registry.py` | 多 Flow 注册与引擎缓存（`defer_retries`） |
| `crawlflow/worker.py` | 指令认领、续约、完成与 `run_worker` 循环 |
| `crawlflow/log_context.py` | `ContextVar` 日志上下文与 `LogContextFilter` |
| `crawlflow/errors.py` | 异常层次（控制面错误定义在 `control/core.py`） |

- **App** 统一装配：一个 `EventHooks` 包装器、一个 `FlowRegistry`、一个 `ControlPlane`、固定大小的
  `Executor`（线程池 + process 池）、一个 App 级 `ResourceScope`、若干 worker 线程、一个调度/回收线程与
  `add_maintenance` 注册的维护任务线程。`start`/`resume`/`retry` 只
  创建记录并写指令，`api_router` 暴露标准 REST 入口与启动入口。调度线程周期性回收无主 `running`（跳过有 pending
  指令者）、按优先级/FIFO 把到期 `queued` 提升为 `running`、过期 `waiting` 等待（无信号时唤醒超时）。
- **Engine** 推进 Run：驱动前先 `claim_run` 取得运行租约并启动心跳续约，停止时释放；`_advance` 按
  编译后的 Stage 计划计算就绪 Stage 并提交执行器（并行组按组自身的 `max_workers` 限额），Stage 任务
  结束时再次调用 `_advance`，形成事件驱动推进；无就绪/在途任务但存在未过期等待时 Run 转 `waiting` 并
  退出驱动。thread 后端 Run 作用域跨 `pause`/`waiting` 保留，终态/取消/`engine.close()` 时 LIFO 清理。
- **Executor** 是固定大小线程池 + 可控 spawn 进程池，同时承载 Stage 任务、Job 计划线程与 process 任务；
  持有进程内 `Coordinator`。0.7 没有 join 线程预留。
- **process_backend**：父 Engine 准备 Stage/Job 与快照，子进程内复用 Engine 执行一次已准备的 Stage
  attempt 或 Job 调用，并持有局部 runtime 与内存 store；通过 IPC 回传事件、Job 摘要、state 差分、
  等待/确认与退出原因；父进程独占所有持久化、CAS、租约与终态事件。子进程超时 hard-kill，取消宽限后
  强杀，崩溃转 `ProcessExecutionError`。子进程使用最小 `_ChildFlow` 视图（仅 `name` / `stages` /
  `policies` / `hooks` / `stage()`）。
- **StateStore** 是唯一事实源：快照（含 `labels`/`priority`/`waits`）、Stage/Job 记录、事件时间线、
  指令队列（`due_at`/`priority`）、运行租约与信号邮箱。
- **ControlPlane** 只读写存储，从不调用 Engine；`signal` 写入邮箱并在命中 `waiting` 时按准入唤醒。
  FastAPI 适配器通过 `App.api_router` 暴露版本化标准 REST API 与默认关闭的单文件控制台 `/ui`（显式
  `ui=True` 开启），页面只调用 `/api/v1` 并在浏览器内用原生 SVG 绘制 Stage/Job 节点图。
- **worker** 认领指令（只领取到期且 Run 为 `running` 的 `pending` 指令）→ `engine.resume` → 续约 →
  写回结果。
- **log_context** 用 `ContextVar` 把 `run_id/stage/job/attempt` 传播到线程池、Job 线程、async 任务与
  process 子进程；`LogContextFilter` 将字段附加到 `LogRecord`。

## 一次运行

```mermaid
sequenceDiagram
    participant App as App
    participant Store as StateStore
    participant W as worker 线程
    participant Eng as Engine
    participant Pool as Executor
    App->>Eng: create(run_id, initial_state)
    Eng->>Store: create_run（status=running/queued，全部 Stage pending）
    Eng->>Store: append_event(run_started / run_queued)
    App->>Store: enqueue_command(kind=start, due_at?, priority)
    W->>Store: claim_command + 启动续约心跳
    W->>Eng: resume(run_id)
    Eng->>Store: claim_run（运行租约）+ 心跳续约
    Eng->>Pool: submit 计划中首个就绪 Stage（并行组按限额）
    loop 推进 Stage 计划
        Eng->>Store: visits+1 + stage_started（初始化 Job 摘要）
        Eng->>Eng: 按序执行 Job 计划（parallel 组受 max_workers 约束）
        Eng->>Store: job_started / job_retry_scheduled / job_finished / job_failed
        alt 成功
            Eng->>Store: 提交 working state 差异 + stage_succeeded
        else Job abort 失败
            Eng->>Store: stage_failed（保留 partial_state，不合并 working state）
        else ctx.wait 无信号
            Eng->>Store: Stage 回 pending + WaitRecord，Run 转 waiting
        end
        Eng->>Eng: 任务结束再次 _advance（计算下一个就绪 Stage / 并行组名额）
    end
    Eng->>Store: 无 pending 且无在途 → _finalize（run_succeeded / run_failed）
    Eng->>Store: release_run（释放租约）
    W->>Store: complete_command + command_done
```

嵌入式用法可直接 `engine.run(...)`（等于 `create` + 驱动）；`App.start` 只创建记录并入队，执行在 worker
线程中异步完成。

## 概念边界：四层模型与执行实例

- 定义层四层：`App`（宿主装配）→ `Flow`（Stage 计划树）→ `Stage`（Job 计划）→ `Job`（真实执行）。
- `Run` 只表示**一条 Flow 的一次执行**（`run_id` / `RunSnapshot`）；Stage 的进入记录在
  `StageSnapshot.visits`，Job 的调用记录在 `JobSnapshot.attempts`，不是公开的第五层。
- Run 之间互相独立：没有父子关系、没有 `parent_run_id`、没有跨 Run 控制级联（0.7 已移除子 Run）。
- Stage 内需要多个任务时用有序 `jobs` 与 `parallel(...)` 表达；需要多条流程协作时由宿主创建多个 Run。
  详见 [关键决策](decisions.md)。

## Stage 计划调度与 Job 计划

- `next_stages` 在 `Flow` 构造期由 `FlowPlan` 编译成计划树并完成校验：元组后继按声明顺序串行，`parallel(...)` 组并发（在组自己的
  线程池或进程池中执行，池类型由组 `executor` 决定（默认 `thread`），池容量由组的 `max_workers` 决定，`None`
  表示同时启动全部成员）；组内分支各自展开自己的后继，整组完成后才进入该组的后续计划。`Flow` 的
  `entry_executor` 只决定入口 Stage 的执行环境，不继承给其后继。process 环境内禁止嵌套 process 组，构建期抛
  `FlowConfigError`。计划树通过 `flow.plan` 暴露只读接口，Engine 就绪判定与控制面计划载荷都走 `FlowPlan`。
- `_advance` 在锁内读取快照：存在 `failed` Stage 且无在途任务时收尾为 `failed`；否则调用 `FlowPlan.ready` 沿计划计算就绪
  Stage——前驱已 `succeeded` 或属于已完成串行前缀、自身为 `pending` 且未在途；并行组按
  组自身的 `max_workers`（`None` 不限）扣除在飞分支后给出名额。若就绪 Stage 有未过期 `WaitRecord`，Run 转
  `waiting`（`run_waiting`）并退出驱动，不占 worker；没有就绪/在途任务时 `_finalize`：有 `failed` 判
  `failed`，否则 `succeeded`。
- 同一串行后缀一次只启动一个 Stage；并行组内可同时运行多个 Stage。某 Stage 失败后不再启动任何新
  Stage（包括其他分支），在飞兄弟跑完后 Run 收尾为 `failed`；未启动的 Stage 保持 `pending`。
- 同一 Stage 用 token 标记在途；任务结束后校验 token 才移除，防止 `resume` 重排后旧任务误删新记录。
- `resume` 与任务共用同一 `_RunState`；若运行作用域被重建，旧任务检测到自身不再注册即放弃调度，避免
  双份提交。
- 每个 Stage 每次进入（visit）只执行一次 Job 计划，无 Stage 级重试循环、无环回、无条件跳转。
- App 驱动的 `RetryPolicy.backoff > 0` 不占住驱动线程：Stage 回 `pending`、Run 转 `queued`，持久化
  `JobSnapshot.retry_at` / `retry_attempt`，入队带 `due_at`/`priority` 的 `START`；调度线程到期后再准入。
  直接 `Engine.run` 保留阻塞 `sleep(backoff)`。

Job 计划：

- Stage 开始时以快照 `state` 叠加 `partial_state`（若存在）为工作副本；同一 `parallel` 组内每个 Job 再从
  工作副本深拷贝出发，成功后按“变化的键”合并，合并与写键归属检查在 Stage 锁内完成。
- 组内并发数 = `min(max_workers, 待运行 Job 数)`（`max_workers=None` 时即待运行 Job 数）；`max_workers=1`
  时串行。`parallel(...)` 组拥有自己的池：thread 组在每次组执行时创建容量为 `max_workers` 的线程池，process
  组创建同容量的 `ProcessPool`，组结束后销毁（process 组不受 `Executor.process_workers` 限制）。只有状态不是
  `succeeded` 的 Job 会被调度（恢复/重试跳过已成功 Job）。
- Job 失败按 `RetryPolicy` 重试：`attempts` 累计调用次数，`JobSnapshot.retry_at`/`retry_attempt` 记录
  非阻塞延迟重试进度；重试耗尽后按 `on_error` 处理：
  - `abort`（默认）：当前并行组内已启动的 Job 跑完、未启动的不再启动，后续 Job 组不再启动，Stage 失败并保留
    `partial_state`；Stage 的 working state 差异不提交到 `run.state`。
  - `skip`：`JobSnapshot` 记录 `failed` 与错误，后续 Job / 组 / Stage 继续，Stage 仍可 `succeeded`。
- 同一并行组两个 Job 写同一键按提交顺序合并（last-writer-wins），不抛错；串行步骤之间允许覆盖与删除键。
- Job 的 `timeout` 是单 Job 单次尝试超时：同步超时在守护线程中计时，异步超时用 `asyncio.wait_for`，
  超时抛 `StageTimeoutError`（历史名称），按 Job 失败进入重试/`on_error` 路径。
- Stage 成功时把 working state 相对原状态的差异提交回快照并清空 `partial_state`；失败/中断/等待/延迟
  退避时保存 `partial_state` 供 Job 级续跑，失败 Stage 的 working 差异不进入已提交 `run.state`（只合并
  `on_error` 钩子写入的错误变更）。

## 失败语义

- Stage 失败（任一 `on_error="abort"` 的 Job 在重试耗尽后失败，或 Stage/Job 钩子在执行链中抛错）：
  Stage 置 `failed`，不再启动任何新 Stage，未启动者保持 `pending`，Event 目录记录 `stage_failed`；
  无在途任务时 Run 收尾为 `failed`（`run_failed` 带错误信息）。
- `on_error="skip"` 的 Job 失败只写 Job 摘要与 `job_failed` 事件，不终止 Stage；多个 Job 中只要没有
  `abort` 失败，Stage 仍为 `succeeded`。
- 控制面 `retry` 只允许 `failed` Stage，只重置该 Stage 自身；更早的 Stage 已成功并保留 visits/state，
  未启动的 Stage 仍是 `pending`，恢复后按计划继续。`mode="unfinished"`（默认）保留已成功
  Job 与 `partial_state`；`mode="all"` 清空 Job 摘要与 `partial_state` 整段重跑。
- Flow 钩子失败：`on_start` 使 Run 不执行任何 Stage 直接 `failed`；`on_end` 失败把 `succeeded` 改为
  `failed` 并走 Flow `on_error`。

## 生命周期钩子

- **三层回调**：Flow / Stage / Job 各有 `on_start` / `on_end` / `on_error`，由 `Hooks` 持有；每个钩子位
  支持多个监听器（注册顺序执行，重复登记同一函数抛错）。`Hooks` 不冻结，运行期可增删监听器；Flow 构建时
  校验签名并只冻结 Stage 属性。
- **统一执行链**：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件。`*_started` 在 `on_start` 全部
  通过后发出；终态事件在 `on_end` 通过并提交后发出。`on_start` / `on_end` 的监听器共享同一活 `Context`，
  写入随结果一起提交；任一监听器抛错即中断该槽位并进入该层失败路径（Job 走重试/失败，Stage 直接失败）。
- **失败收尾**：`on_error` 只在最终失败/中断时触发一次（Job 中间重试不触发），在失败快照提交前执行，
  写入随失败快照提交；自身异常只记日志，不覆盖原始错误，也不再递归触发钩子。
- **Flow 钩子**：`on_start` 仅首次运行触发（`resume` 不重触发），失败则 Run 不执行任何 Stage 并以钩子错误
  落盘 `failed`；`on_end` 仅 `succeeded` 提交前触发，失败则 Run 变为 `failed`；`on_error` 仅 `failed`
  终态前触发，错误参数是 `snapshot.error` 字符串。`paused` / `cancelled` 不触发 Flow 钩子。
- **分发与异步**：Flow 钩子在驱动线程（`run` / `resume` 调用方），Stage / Job 钩子在该 Stage 任务线程；
  `async def` 钩子复用引擎异步通道，无独立超时。
- **类内绑定**：`Stage` 实例化时把类体内第一个参数为 `self` 的 `@job()` 方法与钩子方法绑定到实例，并为
  每个实例复制独立的 `Hooks` 与全部 `Job`；模块级函数与 `staticmethod` 不绑定，`classmethod` 拒绝。

## process 执行后端

- `Flow(entry_executor="process")` 的入口 Stage 与 `parallel(..., executor="process")` 组共用
  `process_backend.py` 的请求/结果协议。父 Engine 在提交 process Stage 前完成 Stage 进入提交（visits、
  status、Job 摘要初始化）与协调许可申请；stage/job 事件由子进程执行后随结果回传并由父进程重放到事件
  时间线。入口 process Stage 以 `run_process(timeout=None)` 运行整个 Stage，Job 的 `timeout` 在子进程内
  生效；process Job 组的 Job 在组进程池执行，父进程以 Job `timeout` 硬超时并丢弃失控 worker。
- 子进程通过 `_execute_request` 用简化 `_ChildFlow`（只提供 `name` / `stages` / `policies` / `hooks` /
  `stage()`）复用同一 Engine 执行一次已准备的 Stage attempt 或一次 Job 调用，返回 `ProcessResult`
  （state、Stage/Job 快照、事件、等待、信号确认、错误类型）。
- 子进程持有本地 `InMemoryStateStore`（`_CancelStore` 在协作取消标志置位时把 `run_status` 报成
  `PAUSED` 以触发 `ctx.checkpoint()`）与局部 runtime；`_coordination_enabled=False`（协调器留在父进程
  许可内），`_defer_enabled=False`（进程 Stage 子进程内的 Job 退避重试为阻塞式；Job 级 process 后端的
  重试与延迟退避由父进程驱动）。
- 父 Engine 重放子进程事件（自定义事件、清理失败事件），确认信号，按 state 差分与子 Stage 快照提交 CAS；
  超时/崩溃/取消宽限强杀分别转 `StageTimeoutError` / `ProcessExecutionError` / `RunInterrupted`，按普通
  Job 失败/重试或暂停语义处理。
- `ProcessPool` 固定 spawn 上下文，每 worker 独立 Pipe + `multiprocessing.Event`，单任务串行；
  `max_tasks_per_child` 达到后丢弃 worker，下次任务补位；`shutdown(wait=True)` 发送停止哨兵并回收进程。
- 构建期 `Flow` 沿计划树按执行环境校验：`entry_executor` 与组 `executor` 取值合法（默认 `thread`）；
  process 环境（入口 process 或外层 process 组）内禁止 process Job 组与 process Stage 组（无嵌套进程）；
  `Stage` / `Job` 自身没有 `executor` 配置。对 process 入口 Stage 及其 Job/钩子、process Job 组内 Job 及
  钩子执行 pickle 校验（lambda、闭包、局部定义在构建期失败）。
- 组池：`parallel(..., executor=..., max_workers=N)` 的组拥有自己的线程池或进程池，池容量由组
  `max_workers` 决定（`None` 时取待运行条目数）。Job 组池在每次 `_run_group` 执行时创建并在组结束/异常/暂停后
  销毁；Stage 后继组池按 Run 缓存在 `_RunState.pools`，随 Run 收尾（`_settle`）或 `Engine.close()` 销毁。
  process 组池复用 `Executor` 的 `max_tasks_per_child` / `cancel_grace` 配置；Stage 后继 process 组由组池
  的等待线程派发 Stage attempt，不再占用执行器全局进程池。

## wait / signal 与运行作用域清理

- 等待邮箱持久化在 `RunSnapshot.waits` 与 `run_signals` 表；`ctx.wait(name, timeout)` 先检查待消费信号
  （attempt 内 `signal_reserved` 跳过已占用），命中则登记确认并返回；否则抛内部 `RunSuspended`，
  Engine 把 Stage 回 `pending`（保留 Job 摘要与 `partial_state`）并写入 `WaitRecord`，无就绪/在途任务时
  提交 `run_waiting` 并退出驱动。
- 占用/确认随 Job 或 Stage 成功提交；失败/中断释放占用，信号留在邮箱可再次交付（至少一次）。
  `ControlPlane.signal_receipt` 落盘信号并追加 `signal_received`，命中 `waiting` 同名等待时调用 `_wake_waiting`：
  CAS 把状态改成 `running`（无 admit）或 `queued`（走 App 准入），清等待、发带 `reason` 的 `run_resumed`、
  入队 `START`。超时由 App 调度线程调用 `expire_wait`（`clear_waits=False` 保留过期记录），Stage 重跑时
  `_wait_for_signal` 见过期记录抛 `WaitTimeoutError`。
- `ResourceScope` 持有 `values` 与 `(key, callback)` 清理列表，按 `run` / `task` / `app` 三级使用：
  Engine 按 `run_id` 维护 Run 作用域（thread 后端跨 `pause`/`waiting` 保留，Run 终态/取消、
  `close_run_scope` 与 `engine.close()` 时 LIFO 关闭）；每次 Job 尝试创建独立 `task` 作用域并在 `finally`
  中关闭（清理失败事件携带 `job`）；App 持有 `app` 作用域并传入 `FlowRegistry` / Engine，`App.close()`
  在排空执行器后关闭。process 子进程在 `_execute_request` 结束（或异常）时先清理其局部作用域再返回。
  清理失败只发 `cleanup_failed` 并记日志。

## 资源作用域与租约设计

- **分层归属**：定义层四层不变，资源生命周期按“Run / Job 尝试 / App”三级绑定，分别由 `ResourceScope`
  管理（实现见 `crawlflow/resources.py`）；作用域关闭后拒绝新获取，LIFO 清理且单次执行，清理失败不影响原始错误。
- **句柄与重建**：`state` 只存 `ResourceRef.to_dict()`（kind / id / meta），`ctx.resolve` 按
  `resource:<kind>:<id>` 在所选作用域缓存，首次解析调用 resolver 的 `resolve` 与可选 `verify`，身份不符
  时释放并抛 `ResourceStaleError`；关闭作用域时调用可选 `release`。
- **持久租约**：`ctx.resolve(..., lease=...)` 在解析后申请独占资源租约，`LeaseKeeper` 后台续租并记录丢失；
  租约表（`resource_leases`）以 `(kind, id)` 为主键、`expires_at` 判定过期，过期可被他主接管；租约只提供
  单机存储内簿记，不做外部资源生命周期管理或跨主机 fencing。详见 [资源与生命周期](../guides/resources.md)。
- **生命周期收口**：`App.close(timeout)` 固定顺序为停止/取消 → 等待线程（超时拒绝释放）→ 排空执行器 →
  关闭注册表（含引擎 Run 作用域与租约线程）→ 关闭 App 作用域；`add_maintenance` 提供单进程周期维护线程，
  异常隔离且随 `App` 启停。

## 可观测性与日志上下文

- `ctx.emit` 经 `_Services.emit` 调 `_emit_custom`，先用 store `check_state` 验证名称/负载可序列化，再追加
  `EventType.CUSTOM`；`EventHooks` 维护 `_named` 订阅表，追加事件时按自定义 `data["name"]` 或事件类型
  值合并匹配监听器，并保持 `strict` 异常语义。
- `log_context` 用 `ContextVar` 保存扁平字典；`Engine._run_task` / `_run_job` / 子进程 `_execute_request`
  在入口设置上下文并在 finally 复位，parallel Job 线程继承父线程上下文副本。`LogContextFilter` 写入
  `crawlflow_*` 字段；`App(log_context=True)` 幂等安装到 root handlers。

## 暂停、取消与注入

```mermaid
sequenceDiagram
    participant Ext as 调用方
    participant CP as ControlPlane
    participant Store as StateStore
    participant Eng as 在途 Stage
    Ext->>CP: pause(run_id)
    CP->>Store: CAS status=paused + run_paused
    Eng->>Store: checkpoint 读快照 → RunInterrupted
    Eng->>Store: Stage 回 pending（保留 partial_state 与已完成 Job）
    Ext->>CP: inject(state, expected_version)
    CP->>Store: 合并 state + state_injected
    Ext->>CP: resume(run_id)
    CP->>Store: status=running + run_resumed + enqueue start
```

- 暂停/取消是协作式：控制面只写状态，Stage 在 `ctx.checkpoint()` 或等待协调许可时响应；没有跨 Run 级联。
- 注入直接改存储快照；在途 Stage 持有开始时的深拷贝，看不到中途注入，需 `pause → inject → resume`
  才能生效。恢复时当前快照（含注入）之上叠加 `partial_state`，二者都保留。
- `cancel` 是终态但可 `resume`；`resume` 会重置仍为 `running` 的 Stage。`failed` 需要先 `retry`。

## 协调

`Policy(key, min_interval, max_concurrency, exclusive)` 在进程内 `Coordinator` 上获取许可：

- 围绕 Stage 自身执行：`Flow.policies + Stage.policies`；同一 key 取更小容量，按 key 全局排序后依次获取
  以避免多策略死锁。

`key` 用 `{run_id}/{stage}/{flow}` 与 `state` 键解析后计数；等待期间轮询 `abort`，暂停/取消时不再死等。
协调器不跨进程。0.7 没有子 Run 级策略。

## 并发与一致性

| 机制 | 作用 |
| --- | --- |
| 运行租约 + 心跳 | 同一 Run 同一时刻只有一个驱动者；无主且无 pending 指令的 `running` 运行由调度线程重新入队 |
| 快照 CAS | 保存校验版本，冲突抛 `SnapshotConflictError` |
| 单 Run 单写入者 | 一次 `run`/`resume` 驱动一个 Run；START 指令对同一运行去重 |
| 准入原子性 | `try_admit_run` 在存储锁/`BEGIN IMMEDIATE` 内统计 `running` 与标签上限并迁移状态 |
| 运行态注册表 | `_states[run_id]` 单例，身份校验防止 resume 后旧任务重复调度 |
| 在途 token | 同一 Stage 不重复提交 |
| Stage 计划调度 | 按 `next_stages` 计划推进：串行后缀一次一个 Stage，`parallel` 组按组自身的 `max_workers` 限额；失败后不再启动新 Stage |
| 指令去重 | 按 `(run_id, stage, kind)` 只留一条 `pending` 指令；`claimed` 不阻止延迟重试入队 |
| 指令租约 + 续约 | 崩溃 worker 到期释放；执行中 worker 心跳保活；完成时校验归属 |
| 信号邮箱 | `run_signals` 持久化 FIFO，ack 仅把 `pending` 置为 `acked`；确认随 Job/Stage 成功提交 |
| 资源租约 + 续租 | `resource_leases` 按 `(kind, id)` 记录 owner 与 `expires_at`；未过期独占、过期可接管；`LeaseKeeper` 心跳续租 |
| 存储内锁 | 内存后端 RLock；SQLite 每操作独立连接 + `BEGIN IMMEDIATE` |
| 事件 seq | 存储分配，单调递增 |

## 物理存储

SQLite 后端七张表（WAL，`busy_timeout` 默认 5s；打开时新建表，**没有旧库迁移路径**）：

| 表 | 内容 | 关键字段 / 索引 |
| --- | --- | --- |
| `runs` | 运行快照（state 为序列化 blob） | 主键 `run_id`，`version`，`state`，`labels`/`priority`/`waits`；索引 `idx_runs_status`（`status, updated_at`） |
| `run_stages` | 各 Stage 状态与 Job 摘要 | 主键 `(run_id, name)`，含 `visits`/`jobs`/`partial_state` |
| `events` | 事件时间线 | 主键 `(run_id, seq)` |
| `commands` | 指令队列 | 主键 `id`，`kind`，`due_at`，`priority`；索引 `idx_commands_status`（`status, created_at, id`） |
| `run_leases` | 运行租约 | 主键 `run_id`，`owner`，`expires_at` |
| `run_signals` | 信号邮箱 | 主键 `id`，`(run_id, name, status, created_at)` 索引 `idx_signals_run`，`payload` 经 codec 序列化 |
| `resource_leases` | 持久化资源租约 | 主键 `(kind, id)`，`owner`，`acquired_at`，`expires_at`；索引 `idx_resource_leases_expires`（`expires_at`） |

`save_snapshot` 增量写：`state` blob 未变则不重写该列，Stage 行只 upsert 有变化者。0.7 表结构没有
`parent_run_id`，也没有 `run_stages.attempts` / `retry_at` / `retry_attempt`。

## 同步/异步执行

- 同步 Job 直接调用；配置 `timeout` 时在守护线程中执行并 `join(timeout)`，超时抛 `StageTimeoutError`。
- 异步 Job（`async def` 或返回 awaitable）与异步钩子在**调用线程**内新建 asyncio 事件循环运行，
  超时用 `asyncio.wait_for`；引擎不持有专用事件循环线程。
- 若调用线程已经处于运行中的 asyncio 事件循环内，引擎拒绝执行异步 Job/钩子并抛 `CrawlflowError`，
  提示改用同步 Stage 或在 worker 线程运行引擎。
- 0.7 删除了 gevent 自动检测与内联事件循环适配：gevent monkey-patch 环境不再被自动识别或适配。
