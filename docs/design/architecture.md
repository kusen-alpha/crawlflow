# 整体架构

## 组件

```mermaid
flowchart TB
    subgraph Host[宿主应用]
        A[业务入口 / 调度器]
        H[Web 框架]
    end
    subgraph Facade[App]
        AP["start / resume / router"]
        RG[FlowRegistry]
        PL["worker 线程（run_worker）"]
        HK[EventHooks 包装]
        CP[ControlPlane]
        EX[Executor 固定线程池 + Coordinator]
    end
    subgraph Core[Engine]
        AD["DAG 调度（_advance）"]
        TK["Stage 任务（_execute_stage）"]
        JP["Job 计划（串行 / parallel 组）"]
        RT["Job·Stage 重试·超时·契约校验"]
        SR["子 Run：spawn / join"]
        RU["runtime 作用域（acquire）"]
        LC["Hooks：Flow / Stage / Job"]
    end
    Q[["指令队列<br/>start / retry"]]
    S[("StateStore<br/>runs · run_stages · events · commands · run_leases")]
    A --> AP
    A -->|engine.run / resume| AD
    H --> CP
    H --> AP
    AP --> RG
    AP -->|create + start| Q
    CP -->|查询| HK
    CP -->|状态转移 / retry 指令| Q
    PL -->|claim + 续约| Q
    PL -->|engine.resume| AD
    RG --> EX
    AD -->|submit| EX
    AD --> TK
    TK --> JP
    JP --> RT
    TK --> SR
    TK --> RU
    TK -->|快照·事件| HK
    AD -->|Flow 钩子| LC
    TK -->|Stage / Job 钩子| LC
    SR -->|create child / execute / wait| EX
    HK --> S
    Q --> S
```

- **App** 统一装配：一个 `EventHooks` 包装器、一个 `FlowRegistry`、一个 `ControlPlane`、固定大小的 `Executor`
  与若干 worker 线程。`start`/`resume` 只创建记录并写指令，`router` 暴露控制面与启动入口。
- **Engine** 推进 Run：驱动前先 `claim_run` 取得运行租约并启动心跳续约，停止时释放；`_advance` 每次扫描
  DAG 中依赖已满足的 `pending` Stage，全部提交到执行器；最后一个完成的任务再次调用 `_advance`，形成
  事件驱动推进。没有常驻调度线程。每次 Job 调用与 Stage 尝试在落盘、事件之后分发生命周期钩子。
- **Executor** 是固定大小线程池，同时承载 Stage 任务与子 Run；持有进程内 `Coordinator`，并以
  `begin_join`/`end_join` 守卫并发 `join` 数量。
- **StateStore** 是唯一事实源：快照、Stage 记录、事件时间线、指令队列。
- **ControlPlane** 只读写存储，从不调用 Engine。
- **worker** 认领指令 → `engine.resume` → 续约 → 写回结果。

## 一次运行

```mermaid
sequenceDiagram
    participant App as App
    participant Store as StateStore
    participant W as worker 线程
    participant Eng as Engine
    participant Pool as Executor
    App->>Eng: create(run_id, initial_state)
    Eng->>Store: create_run（status=running, 全部 Stage pending）
    Eng->>Store: append_event(run_started)
    App->>Store: enqueue_command(kind=start)
    W->>Store: claim_command + 启动续约心跳
    W->>Eng: resume(run_id)
    Eng->>Store: claim_run（运行租约）+ 心跳续约
    Eng->>Pool: submit 就绪 Stage（可多条并行）
    loop 每个 Stage 任务
        Eng->>Store: 置 running + stage_started（初始化 Job 摘要）
        Eng->>Eng: 按序执行 Job 计划（parallel 组受 concurrency 约束）
        Eng->>Store: job_started / job_finished / job_failed（每个 Job）
        alt 成功
            Eng->>Store: 提交 state + stage_succeeded
        else Job 返回 Stage 名
            Eng->>Store: 目标及下游重置 pending
        else 失败
            Eng->>Store: stage_failed / stage_skipped（保留 partial_state）
        end
        Eng->>Eng: 任务结束再次 _advance
    end
    Eng->>Store: 无 pending 且无在途 → _finalize（run_succeeded / run_failed）
    Eng->>Store: release_run（释放租约）
    W->>Store: complete_command + command_done
```

嵌入式用法可直接 `engine.run(...)`（等于 `create` + 驱动）；`App.start` 只创建记录并入队，执行在 worker
线程中异步完成。

## 概念边界：Run 与执行实例

`Run` 只表示**一条 Flow 的一次执行**（`run_id` / `RunSnapshot`）。Flow / Stage / Job 是定义层；
Stage attempt 与 Job invocation 是执行实例，只存在于快照（`StageSnapshot.attempts` /
`JobSnapshot.attempts`），不是公开的第四层。Stage 内的“一个或多个任务”由 `jobs` / `parallel` 表达，
不引入 Stage 级 Run；需要按条目展开完整流程时使用子 Run。详见 [D27](decisions.md#d27-不新增-stage-级-run-层05-边界)。

## DAG 调度

- `_advance` 在锁内读取快照，选出所有 `pending` 且 `dependencies_met`（上游均为 `succeeded`/`skipped`）且
  未在途的 Stage，逐个提交执行器。
- 同一 Stage 用 token 标记在途；任务结束后校验 token 才移除，防止 `resume` 重排后旧任务误删新记录。
- 依赖满足即并行：入口 Stage 与所有上游均已完成（`succeeded`/`skipped`）的 Stage 同时提交；
  前向边 `next_stages` 在构建期反解为 `_successors` 与 `_deps`。
- 全部 Stage 结束且无在途任务时，`_finalize` 决定终态：有 `failed` → `failed`；有非 `failed` 且未完成的
  Stage（依赖不可满足）→ `failed`；否则 `succeeded`。
- `resume` 与并行任务共用同一 `_RunState`；若运行作用域被重建，旧任务检测到自身不再注册即放弃调度，
  避免双份提交。

## 失败与环回

- 失败 Stage 不重排，下游保持 `pending`；同批并行分支继续跑完，最后整轮判 `failed`。
- `on_error="skip"`：只把出错 Stage 置 `skipped`，下游照常推进。
- 任一 Job 返回已声明 Stage 名 = 环回：目标及传递下游重置 `pending`，中间 Stage 也会重跑；一次尝试中
  多个名字或未知名字抛 `ContractError`（不重试、不跳过，直接 `failed`）。

## Job 计划执行

- Stage 开始时以快照 `state` 的深拷贝为工作副本；同一 `parallel` 组内每个 Job 再从工作副本深拷贝出发，
  成功后按“变化的键”合并，合并与写键归属检查在 Stage 锁内完成。
- 组内并发数 = `min(concurrency, 待运行 Job 数)`；`concurrency=1` 时串行，`parallel` 组使用 Stage 私有
  线程，不占执行器 worker。
- 必需 Job 失败：当前组已派发的 Job 跑完，后续组不再启动，Stage 失败；`required=False` 的失败只写
  Job 摘要。
- 同一并行组两个 Job 写同一键 → `ContractError`（不重试）；串行步骤之间允许覆盖。
- Stage 的 `timeout` 是本次尝试的共享截止时间，每个 Job 实际超时 = `min(job.timeout, 剩余)`。
- `partial_state` 在失败/中断时保存工作副本，`retry_unfinished=True` 时重试/恢复跳过已成功 Job。

## 生命周期钩子

- **三层回调**：Flow / Stage / Job 各有 `on_start` / `on_end` / `on_error`，由 `Hooks` 持有；每个钩子位
  支持多个监听器（注册顺序执行，重复登记同一函数抛错）。`Hooks` 不冻结，运行期可增删监听器；Flow 构建时
  校验签名并只冻结 Stage 属性。
- **统一执行链**：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件。`*_started` 在 `on_start` 全部
  通过后发出；终态事件在 `on_end` 通过并提交后发出。`on_start` / `on_end` 的监听器共享同一活 `Context`，
  写入随结果一起提交；任一监听器抛错即中断该槽位并进入该层失败/重试路径。
- **失败收尾**：`on_error` 只在最终失败/中断时触发一次（中间重试不触发），在失败快照提交前执行，写入随
  失败快照提交；自身异常只记日志，不覆盖原始错误，也不再递归触发钩子。
- **Flow 钩子**：`on_start` 仅首次运行触发（`resume` 不重触发），失败则 Run 不执行任何 Stage 并以钩子错误
  落盘 `failed`；`on_end` 仅 `succeeded` 提交前触发，失败则 Run 变为 `failed`；`on_error` 仅 `failed`
  终态前触发，错误参数是 `snapshot.error` 字符串。`paused` / `cancelled` 不触发 Flow 钩子。
- **分发与异步**：Flow 钩子在驱动线程（`run` / `resume` 调用方），Stage / Job 钩子在该 Stage 任务线程；
  `async def` 钩子复用引擎异步通道，无独立超时。
- **类内绑定**：`Stage` 实例化时把类体内第一个参数为 `self` 的 `@job` 方法与钩子方法绑定到实例，并为每个
  实例复制独立的 `Hooks` 与全部 `Job`；模块级函数与 `staticmethod` 不绑定，`classmethod` 拒绝。

## 暂停、取消与注入

```mermaid
sequenceDiagram
    participant Ext as 调用方
    participant CP as ControlPlane
    participant Store as StateStore
    participant Eng as 在途 Stage
    Ext->>CP: pause(run_id)
    CP->>Store: CAS status=paused + run_paused（级联子 Run）
    Eng->>Store: checkpoint 读快照 → RunInterrupted
    Eng->>Store: Stage 回 pending（保留 partial_state 与已完成 Job）
    Ext->>CP: inject(state, expected_version)
    CP->>Store: 合并 state + state_injected
    Ext->>CP: resume(run_id)
    CP->>Store: status=running + run_resumed + enqueue start
```

- 暂停/取消是协作式：控制面只写状态，Stage 在 `ctx.checkpoint()` 或等待协调许可/`join` 时响应。
- 注入直接改存储快照；在途 Stage 持有开始时的深拷贝，看不到中途注入，需 `pause → inject → resume`
  才能生效。恢复时当前快照（含注入）之上叠加 `partial_state`，二者都保留。
- `cancel` 是终态但可 `resume`；`resume` 会重置仍为 `running` 的 Stage。

## 子 Run

```mermaid
sequenceDiagram
    participant Parent as 父 Stage
    participant Eng as Engine
    participant Sub as SubRunner(App)
    participant Pool as Executor
    Parent->>Eng: ctx.spawn(flow=..., state=...)
    Eng->>Sub: create_child(parent_run_id, ...)
    Eng->>Pool: submit _run_child（先取 sub_run_policies）
    Pool->>Sub: execute(child_id)
    Parent->>Eng: ctx.join(ids)
    Eng->>Sub: wait(ids, abort=父 Run 是否中断)
    Eng-->>Parent: list[RunSummary]（失败是数据）
```

- 子 Run 是独立 Run，有独立快照与事件，`parent_run_id` 指向父。
- 父 Stage 阻塞在 `join` 时占用一个执行器线程；执行器最多允许 `max_workers - 1` 个并发 `join`，
  达到上限时 `join` 立即抛 `SubRunError`，为子 Run 保留最后一个线程。
- `join(timeout=...)` 为整体等待上限，超时抛 `SubRunError`；返回前还会等待子 Run 的收尾任务，
  保证父事件流已写入对应的 `sub_run_finished`。
- 父 Run 暂停/取消时，`join` 的 `abort` 为真，子 Run 被级联控制；尚未开始的子 Run 被 `cancelled`。
- `sub_run_policies` 围绕每个子 Run 的启动获取；Flow 级政策也一并叠加。

## 协调

`Policy(key, min_interval, max_concurrency, exclusive)` 在进程内 `Coordinator` 上获取许可：

- Stage 自身：`Flow.policies + Stage.policies`，围绕一次尝试；
- 子 Run 启动：`Flow.policies + Stage.sub_run_policies`，围绕 child `execute`。

`key` 用 `{run_id}/{stage}/{flow}` 与 `state` 键解析后计数；等待期间轮询 `abort`，暂停/取消时不再死等。
协调器不跨进程。

## 并发与一致性

| 机制 | 作用 |
| --- | --- |
| 运行租约 + 心跳 | 同一 Run 同一时刻只有一个驱动者；无主 `running` 运行由回收线程重新入队 |
| 快照 CAS | 保存校验版本，冲突抛 `SnapshotConflictError` |
| 单 Run 单写入者 | 一次 `run`/`resume` 驱动一个 Run；START 指令对同一运行去重 |
| 运行态注册表 | `_states[run_id]` 单例，身份校验防止 resume 后旧任务重复调度 |
| 在途 token | 同一 Stage 不重复提交 |
| 指令去重 | 按 `(run_id, stage, kind)` 只留一条 `pending`/`claimed` |
| 指令租约 + 续约 | 崩溃 worker 到期释放；执行中 worker 心跳保活；完成时校验归属 |
| join 容量守卫 | 最多 `max_workers - 1` 个并发 join，超出立即失败而非死锁 |
| 存储内锁 | 内存后端 RLock；SQLite 每操作独立连接 + `BEGIN IMMEDIATE` |
| 事件 seq | 存储分配，单调递增 |

## 物理存储

SQLite 后端五张表：

| 表 | 内容 | 关键字段 / 索引 |
| --- | --- | --- |
| `runs` | 运行快照（state 为序列化 blob） | 主键 `run_id`，`version`，`parent_run_id`；索引 `idx_runs_status`、`idx_runs_parent` |
| `run_stages` | 各 Stage 状态与 Job 摘要 | 主键 `(run_id, name)`，含 `attempts`/`visits`/`jobs`/`partial_state` |
| `events` | 事件时间线 | 主键 `(run_id, seq)` |
| `commands` | 指令队列 | 主键 `id`，`kind`；索引 `idx_commands_status` |
| `run_leases` | 运行租约 | 主键 `run_id`，`owner`，`expires_at` |

表在打开时创建，无旧库迁移路径。`save_snapshot` 增量写：`state` blob 未变则不重写该列，Stage 行只
upsert 有变化者。

## 双栈执行与 gevent

- 同步 Job/Stage 直接调用；配置 `timeout` 时在守护线程中执行并 `join`。
- 异步 Job/Stage 默认提交到私有 asyncio 循环线程，超时用 `asyncio.wait_for`。
- gevent 已 monkey patch 时，私有循环线程会阻塞 hub：引擎改为在调用线程内新建事件循环，用
  `asyncio.wait_for` 实现超时；由运行时检测，宿主无需配置。
