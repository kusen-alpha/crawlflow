# Changelog

## 0.5.0

0.5 在 `Stage` 子类体内引入 `@job` 方法与 Flow / Stage / Job 三层生命周期钩子，同时**移除 0.3/0.4 的状态契约**（`requires` / `provides` 及围绕它们的构建期与运行期校验全部删除），并把 **DAG 定义改为前向边**（`depends_on` → `next_stages` + 必需 `entry`）。快照与数据库结构不变，0.4 数据库可直接使用；但定义过这两个属性或 `depends_on` 的代码需要修改。

### 移除（破坏性）

- **`requires` / `provides`**：`Stage` 类属性、构造参数、`@stage(...)` 与 `FunctionStage` 参数全部删除。
- **构建期校验**：并行 Stage `provides` 重叠、`requires` 提供者必须是祖先、两属性的键格式校验。
- **运行期校验**：尝试前缺失 `requires` 键、成功后未写入 `provides` 键。
- **并行组写冲突检测**：同一 `parallel` 组内两个 Job 写同一 `state` 键不再抛 `ContractError`。
- **语义变化**：`state` 是共享的普通字典；并行写入按提交顺序合并（last-writer-wins）；缺键表现为普通 `KeyError`，按 Job/Stage 的既有失败语义处理。`ContractError` 现在只表示 Job 返回多个、未知或不可用（unused）的分支目标。

### DAG 定义改为前向边（破坏性）

- **删除 `Stage.depends_on`**：改为 `Stage.next_stages: tuple[str, ...]`（前向边：本 Stage 成功后可以启动哪些
  Stage），`Flow(entry=...)` 声明入口；声明顺序不再携带含义。
- **入口必需**：`entry` 为空、含未知/重复 Stage、或指向有上游的 Stage，均抛 `FlowConfigError`。
- **不可达 Stage**：从入口不可达的 Stage 允许存在但标记 `unused`，创建 Run 时直接落为 `skipped`
  （`error="unused: not reachable from entry"`），不执行也不发事件；控制面 retry 是重新激活它们的逃生口。
- **`Stage.next_limit`**：限制该 Stage 的后续组在单次 Run 内的并发数；框架自动合成
  `Policy(key="{flow}:{stage}:next:{run_id}")`，与 Flow / Stage 既有策略取交集（键相同取更小容量），
  所有许可在尝试开始前按排序后的 key 一次性获取。
- **构建期校验**：`next_stages` 指向未知 Stage、自身或重复，`next_limit` 非法，以及环，均抛
  `FlowConfigError`；分支返回 unused 目标抛 `ContractError`。
- **内部不变**：前向边在构建期反解为 `_successors` / `_deps`，调度、失败、续跑、环回与子 Run 语义不变。

### 新增

- **类内 Job**：`@job` 可写在 `Stage` 子类体内；第一个参数名为 `self` 且属于该类的方法在实例化时绑定到
  Stage 实例。子类继承的 Job 同样绑定；模块级函数与 `staticmethod` 不绑定；`classmethod` 构造期抛
  `FlowConfigError`。
- **Job 计划简写**：`jobs` 可直接接受 `parallel(...)` 作为整段并行计划；多步骤仍用元组，实例化后统一归一化为元组（单个 `Job` 直接传入同样支持）。
- **`Hooks`**：每层一个钩子组，`on_start(payload)` / `on_end(payload)` / `on_error(payload, error)`；
  注册装饰器或构造参数；每个钩子位只允许一个函数，重复登记抛 `FlowConfigError`；`strict=True` 让该层
  钩子异常按正常失败/重试路径传播；`copy()` 供实例绑定，`freeze()` 后不可再登记。
- **三层接入**：`Flow(hooks=)`、`Stage(hooks=)` / 类属性 `hooks`、`Job(hooks=)`，以及
  `@stage(hooks=)` / `@job(hooks=)`。
- **调用语义**：Job 钩子每次调用（含重试）触发，入参 `Context` 带 `job` / `job_attempt`；Stage 钩子每次
  尝试触发，入参 `Context` 的 `job=None`、`job_attempt=0`；Flow 钩子每次 `run` / `resume` 驱动会话触发，
  入参 `RunSnapshot`。
- **顺序与映射**：落盘 → 事件 → 钩子；`on_start` 在对应 `*_started` 事件之后。`RunInterrupted` 与
  `on_error="skip"` 的原始失败走 `on_error`；Flow 取消走 `on_end`；Flow 失败的错误参数为
  `snapshot.error` 字符串；暂停不触发 Flow 终态钩子，恢复时重新 `on_start`。
- **活对象与隔离**：钩子拿到同一个活 `Context`（`state` / `runtime` / `services` 不拷贝），引擎不合并
  钩子的写入；钩子异常默认隔离并记日志，且不会递归触发钩子；同步与 `async def` 钩子均支持。
- **新导出**：`Hooks`。

### 行为注意

- `Flow` 构建后冻结所有 Stage、Job 钩子与 Flow 钩子；之后再改 Stage 属性或登记钩子抛 `FlowConfigError`。
- 0.5 含破坏性 API 变更（移除 `requires` / `provides`）；“构建后修改 Stage”的旧用法也会开始报错。

## 0.4.0

0.4 在 Stage 内部引入 **Job 计划**：Stage 不再是一个 `run` 函数，而是一份有序 Job 序列。
这是破坏性版本：**0.3 数据库不可原地升级**，`Stage.run` 子类写法被删除。

### 新增

- **Job**：`Job(fn, name=, required=, retry=, timeout=)` 是叶子执行单元，同步与 `async def` 均可；
  `@job(...)` 装饰器返回 `Job`。
- **Job 计划**：`Stage.jobs=(...)` 按声明顺序串行；`parallel(*jobs)` 分组并发，组内并发数受
  `Stage.concurrency`（默认 1）约束。`@stage` 等价于单 Job Stage，0.3 写法不变。
- **失败隔离**：`required=False` 的 Job 失败只记录（`job_failed` 带 `required: false`），Stage 继续；
  必需 Job 失败时当前并行组跑完、后续组停止、Stage 失败。
- **Job 级 retry / timeout**：Job 先按自身 `RetryPolicy` 重试；`Stage.timeout` 是整次尝试的共享截止时间，
  实际 Job 超时 = `min(job.timeout, 剩余)`。
- **并行合并**：每个 Job 从 Stage 工作副本深拷贝出发，成功后在 Stage 锁内合并变化的键；同一并行组写同一
  `state` 键抛 `ContractError`，Stage 失败且不重试。
- **Job 级续跑**：`StageSnapshot.jobs` 记录每个 Job 的状态/尝试/错误，`partial_state` 保存失败或中断时的
  工作副本；`retry_unfinished=True`（默认）时 Stage 重试、未完成重试、暂停恢复、崩溃恢复都跳过已成功 Job。
- **控制面重试模式**：`ControlPlane.retry(..., mode=)` 与 `POST /runs/{id}/stages/{stage}/retry?mode=`；
  `unfinished`（默认）跳过已成功 Job，`all` 清空该 Stage 的 Job 摘要整段重跑。
- **Job 事件**：始终发 `job_started` / `job_retry_scheduled` / `job_finished` / `job_failed`，payload 带
  `job`、`attempt`、`required`。
- **控制面载荷**：`StagePayload.jobs`（`JobPayload` 列表），`GET /runs/{id}` 与 `/stages` 直接可见 Job 摘要。
- 新导出：`Job`、`JobSnapshot`、`ParallelGroup`、`job`、`parallel`。

### 变更（不兼容）

- **`Stage.run` 删除**：改为声明类属性 `jobs` 或用 `Stage(jobs=...)` 构造；`FunctionStage` / `@stage`
  仍是单 Job Stage 的适配器。
- **环回语义移到 Job**：任一 Job 返回已声明 Stage 名触发环回；一次尝试内多个名字或未知名字抛
  `ContractError`。0.3 中 Stage `run` 的返回值写法不再有效。
- **重试默认续跑**：Stage 重试默认跳过已成功 Job（0.3 为整段重跑）；需要旧行为用
  `retry_unfinished=False` 或控制面 `mode="all"`。
- **快照结构**：`StageSnapshot` 新增 `jobs` 与 `partial_state`；SQLite `run_stages` 新增 `jobs`、
  `partial_state` 列，旧库需换新文件。
- **事件流**：新增四类 Job 事件，消费方按 `type` 过滤时需注意新类型。

### 文档

- README、索引、上手、Stage 契约、控制面、状态存储、状态机、Python API、架构与迁移页按 0.4 更新。
- 新增 `tests/test_jobs.py` 覆盖 Job 计划、并行、冲突、两层重试、续跑与控制面模式。

## 0.3.0

0.3 把 crawlflow 从“线性 Stage 链”重写为“可并行、可扇出、可干预的事件流引擎”。这是破坏性版本：
**数据库不可原地升级**，若干 0.2 API 被删除或改语义。

### 新增

- **DAG 调度**：`Stage.depends_on`（`None` 线性 / `()` 并行 / 元组显式上游），构建期校验未知依赖、环、
  并行 `provides` 冲突、`requires` 提供者必须是祖先。
- **并行执行**：同一 Run 中依赖就绪的 Stage 并发提交到共享执行器。
- **子 Run**：`ctx.spawn(flow=, state=, run_id=)` / `ctx.join(ids)`；子 Run 独立持久化，失败作为数据返回。
- **协调策略**：`Policy(key, min_interval, max_concurrency, exclusive)`，可挂在 `Flow.policies`、
  `Stage.policies`（围绕 Stage）与 `Stage.sub_run_policies`（围绕每个子 Run）；进程内 `Coordinator`。
- **运行时干预**：控制面 `pause`、`resume`、`cancel`、`retry`、`inject`，端点
  `POST /runs/{id}/{pause,resume,cancel}`、`POST /runs/{id}/stages/{stage}/retry`、`PATCH /runs/{id}/state`。
- **`run_stages` 表**：Stage 状态独立成表，快照写入增量更新。
- **`ctx.acquire`**：惰性、进程内共享、每次运行作用域最多构建一次的资源。
- **App**：统一装配执行器、注册表、worker 池与控制面，`router()` 额外暴露 `GET /flows`、`POST /runs`。
- **`Executor`**：固定大小线程池（默认 8）+ 每 Run 停止通知；`Coordinator` 挂在其上。
- **`Executor.wait_stopped`** 与基于真实状态的停止轮询。
- 新异常：`RunInterrupted`、`SubRunError`；`EventType` 新增 `run_paused`、`state_injected`、
  `stage_skipped`、`sub_run_started`、`sub_run_finished`。
- `RunSnapshot.parent_run_id`，`store.children()` / `GET /runs/{id}/children` 查询子 Run。
- **运行租约**：`run_leases` 表与 `claim_run`/`renew_run`/`release_run`/`run_owner`；引擎驱动前认领并在
  心跳中续约，认领失败抛 `RunLockedError`；`App` 的回收线程持续重新入队租约已过期的 `running` 运行。
  租约秒数由 `run_lease` 配置（默认 30，`None` 关闭）。
- **join 超时与容量守卫**：`ctx.join(ids, timeout=)`；`Executor.begin_join/end_join` 最多允许
  `max_workers - 1` 个并发 join，达到上限立即抛 `SubRunError`，为子 Run 保留最后一个线程。`join`
  返回前等待子 Run 收尾，父事件流中的 `sub_run_finished` 已写入。
- **状态写入前置校验**：`StateSerializationError` 与 `StateStore.check_state`；`create_run`、`inject`
  与控制面在写入前拒绝不可序列化的 `state`（HTTP 400）。
- **读取快速路径**：`run_status`（只读状态）、`snapshot(include_state=False)`、`events(limit=)` 存储层
  截断；每次 Stage 尝试只做一次深拷贝。
- **指令完成归属**：`complete_command(..., worker_id=)` 校验认领者，租约丢失时抛 `CommandError`。
- **监听器隔离**：`EventHooks(strict=False)` 默认只记录监听器异常，`strict=True` 才传播。
- 控制面载荷以 `TypedDict` 描述；`retry`/`resume` 在该 Run 仍被其他驱动者持有时返回 409。
- 工程化：`py.typed`、动态版本、覆盖率门禁（100%，语句与分支）、发布工作流、`benchmarks/bench_run.py`。

### 变更（不兼容）

- **Flow 是 DAG**：0.2 的顺序由列表隐含；0.3 中 `depends_on=None` 仍是“前一 Stage 之后”，但“返回任意
  Stage 名跳转”改为**环回**——目标及其传递下游重置为 `pending` 后重跑。
- **失败下游语义**：失败 Stage 的下游保持 `pending`（0.2 为 `skipped`）；`on_error="skip"` 只把出错
  Stage 标为 `skipped`。
- **`engine.resume`**：对 `succeeded`/`failed`/`cancelled` 直接返回。继续失败的运行须先
  `ControlPlane.retry(stage=...)`；继续取消的运行用 `ControlPlane.resume`。
- **`ControlPlane.retry`**：仅允许 `failed`/`skipped` Stage，重置该 Stage 及传递下游并置运行 `running`。
- **SQLite 表结构**：`runs`（去 `cursor`）、`run_stages`、`events`、`commands`、`run_leases`；不再有
  `stage_items`。打开旧库不会迁移，需换新文件。
- **快照**：移除 `cursor`；新增 `parent_run_id`。续跑依据 Stage 状态而非游标。
- **`StateStore` 协议扩展**：新增 `run_status`、`check_state`、`claim_run`/`renew_run`/`release_run`/
  `run_owner`；`snapshot` 增加 `include_state`，`events` 增加 `limit`，`complete_command` 增加
  `worker_id`。自定义后端需同步实现。
- **`EventHooks`**：默认隔离监听器异常（此前向外传播）；需要传播时传 `strict=True`。
- **`Command.kind`**：默认 `CommandKind.START`；控制面 `retry` 也入队 `start`（`stage` 记录被重试 Stage）。
- **mypy/ruff**：内部结构调整，公开类型更严格。

### 删除

- `FanOutStage`、`StageItem`、`stage_items` 表、`store.items()`、`ControlPlane.items()`、
  `GET /runs/{id}/stages/{stage}/items`、`item_failed` 事件——改用子 Run。
- `runtime_only` Stage 重放与 `from_stage` 续跑入口——改用 `ctx.acquire`；`InvalidResumeError` 彻底移除。
- 0.2 的 `cursor` 字段与旧库 `ALTER TABLE` 补列逻辑。
- 序列化辅助 `snapshot_to_dict/snapshot_from_dict/event_to_dict/command_to_dict/command_from_dict`
  （保留 `stage_to_dict`、`stage_from_dict`、`event_from_dict`）。
- 仓库内 `examples/`（原演示代码与 uvicorn 示例），见 README 的资产说明。

### 文档

- README、索引、上手、指南、参考、设计与贡献页全部按 0.3 重写。
- 新增[迁移备查](docs/guides/migration-notes.md)：0.2→0.3 差异与 server1 能力映射。

### 验收

- 新增 `tests/test_acceptance.py`：一条模拟流程覆盖 DAG 并行、子 Run 并发、限速、暂停→注入→恢复、
  事件游标拉取，作为 0.3 的完成标准。
