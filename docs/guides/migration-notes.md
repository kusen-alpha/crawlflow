# 迁移备查

六段记录：从 0.2 升级到 0.3、0.3 升级到 0.4、0.4 升级到 0.5、0.5 升级到 0.6、0.6 升级到 0.7（精简重构），以及把 `scf-crawl-server1`
的采集流程迁入。当前版本是 0.7：升级请先看「从 0.6 升级到 0.7（精简重构）」；更早段落保留为历史记录，
其中已被 0.7 移除的 API 会明确标注。

## 从 0.6 升级到 0.7（精简重构）

0.7 是**精简重构**：回到 `App` / `Flow` / `Stage` / `Job` 四段模型。Flow 从入口沿 `next_stages` 展开
Stage 计划（元组串行、`parallel(...)` 组并行）；Stage 只负责自己的 Job 调度，Job 拥有
`timeout`/`retry`/`on_error` 等执行配置；执行后端由 `Flow(entry_executor=...)` 与 `parallel(executor=...)` 声明。DAG
（`entry`/`next_stages`/`next_limit`/环回/`ContractError`）、子 Run（`ctx.spawn`/`ctx.join` 等）、
`visible_stages`、gevent 自动探测，以及 Stage 级 `timeout`/`retry`/`on_error`/`retry_unfinished` 均被移除。
**SQLite 表结构有变更且没有迁移路径，0.6 数据库不可原地升级。**

### 0.7 控制台与 REST 增强（增量）

以下增量不改变执行模型与 SQLite schema，但扩展了 REST、控制面与 `StateStore` 协议：

- `ControlPlane.runs_page` / `GET /runs` 新增 `q` 与 `q_field`（`all` / `run_id` / `flow` / `label`）服务端搜索；
  新增 `ControlPlane.runs_stats` 与 `GET /runs/stats`，返回 `{total, by_status, by_flow}`（状态与 Flow 计数均
  补齐全部 7 个 Run 状态）。
- `ControlPlane.retry(..., job=)` 与 `POST /runs/{id}/stages/{stage}/retry?job=` 支持严格单 Job 重试：与 `mode`
  互斥，只重置目标失败 Job，其它失败 Job 保持；引擎恢复时跳过已失败 Job，若仍有 `on_error="abort"` 的失败
  Job 则 Stage 仍失败，剩余仅 `skip` 失败时 Stage 可成功。
- `StateStore.events` 新增关键字参数 `before_seq` 与 `tail`（返回升序列表）；`ControlPlane.events_page` 与
  `GET /runs/{id}/events` 支持 `before_seq` / `tail`，与 `after_seq` 互斥。`GET /events/stream` 新增
  `tail=true`，从当前最后事件位置开始、不回放历史（与 `after` 互斥）。
- `StateStore` 协议新增 `run_counts(query=)` 与 `last_event_position()`；自定义 `StateStore` 实现需补齐这两个
  方法及 `events` 的新关键字参数，`EventHooks` 已透传。
- `/ui` 控制台改用 v1 API 的 SSE（全局流 + 单 Run 流，失败自动重连并降级轮询）、服务端搜索/分页与加载更多、
  聚合统计卡片、Flow 搜索、终态运行单个/批量删除、运行指令历史、事件“加载更早”、快照/事件 JSON 复制、
  严格单 Job 重试与标题栏状态提醒；流程拓扑节点可点击查看右侧详情（Stage/Job 配置与 docstring 说明）。
- `Stage.description` / `Job.description` 只读属性与 Flow 计划载荷字段 `description`、`timeout`、`on_error`、
  `is_async`、`retry` 为增量字段：`Stage` 子类与 Job 函数的 docstring 自动捕获，`JobPlanItem` StageNode 等
  OpenAPI schema 同步扩展；读取旧字段的客户端不受影响。

### 破坏性 / 需要处理

下表左侧为 0.6 中已移除或被替代的 API/行为，右侧为 0.7 的处理方式。

| 0.6（已移除或已变化） | 0.7 | 处理 |
| --- | --- | --- |
| `Flow(entry=..., stages=[...])`、`Stage.next_stages`（字符串名多后继 DAG 边）、`Stage.next_limit`、环回 | `Flow(name=..., entry=...)` + `Stage.next_stages` 值计划：元组后继按声明顺序串行，`parallel(...)` 组并行（上限写在组上：`parallel(a, b, max_workers=2)`，`None` 同时启动全部后继）；不能写成方法、不能成环或重复引用 | 后继串行时写成元组；需要并行时用 `parallel(...)` 组并按需写 `max_workers`（缺省 `None` 即全部同时启动）。前向引用可先定义后被引用，或在构建前给实例赋值；跨流程编排仍用多个 Run（`App.start` / `POST /runs`） |
| Stage 级 `timeout` / `retry` / `on_error` / `retry_unfinished` | 移除；`Stage` 只剩 `name`、`jobs`、`next_stages`、`policies`、`hooks`。执行配置全部在 `Job`：`timeout`、`retry=RetryPolicy(max_attempts, backoff)`、`on_error="abort"` / `"skip"`；执行后端只在 `Flow(entry_executor=...)` 与 `parallel(executor=...)` 声明 | 把超时/重试/错误策略下移到 Job；默认仍是 Job 级续跑（`partial_state` + `JobSnapshot` 跳过已成功 Job）；整段重跑用控制面 `retry(mode="all")` |
| `Stage.concurrency` | 移除；并发上限改为 `parallel(..., max_workers=...)` 的组选项（`None` 同时启动全部条目，正整数封顶，`1` 串行） | 把原来的 Stage 并发设置移到对应的 `parallel(...)` 调用；`Policy.max_concurrency` 不变 |
| `Job(required=False)` / `required=True` | `Job(on_error="skip")` / 默认 `on_error="abort"`；`required` 参数删除 | `required=False` 改为 `on_error="skip"`；`required=True` 直接用默认值或显式 `on_error="abort"` |
| Job 返回 Stage 名触发环回；多个/未知目标抛 `ContractError` | 返回值不再解释为跳转；`ContractError` 删除 | 把循环改写为多个独立 Run 或 Flow 多次调用；单 Run 内用线性 Stage + Job 计划表达固定步骤 |
| `ctx.spawn` / `ctx.join`、子 Run、`SubRunner`、`SubRunError`、join 线程预留 | 全部移除 | 并行改用多个独立 Flow Run（`App.start`/`POST /runs`，共享 `App` worker/执行器）、Stage 内 `parallel(...)` 组与 `Policy` 协调；跨 Run 汇合由外部编排 / 控制面查询或 `ctx.wait` + `control.signal` 完成 |
| `RunSnapshot.parent_run_id`、`RunSummary.parent_run_id`、`StateStore.children`、`ControlPlane.children`、`GET /runs/{id}/children`、`SUB_RUN_STARTED`/`SUB_RUN_FINISHED` 事件、父子 `pause`/`resume`/`cancel` 级联 | 全部移除；Run 之间没有父子关系，控制操作只作用于目标 Run 本身 | 删除字段/路由/方法调用与级联判断；跨 Run 协调改用标签、`state`、信号或外部编排器 |
| `ControlPlane(visible_stages=..., descendants=...)`、`App(visible_stages=...)` | 移除；`ControlPlane(store=, clock=, admit=, on_terminal=)`；所有 Stage 可见 | 去掉参数；如需收窄 HTTP 暴露面，在路由/网关层裁剪或鉴权 |
| `ControlPlane.retry` / HTTP retry 重置失败 Stage 及其传递下游 | 只接受 `failed` Stage，且只重置该 Stage 本身；`mode="unfinished"`（默认）保留已成功 Job 与 `partial_state`，`mode="all"` 清空二者整段重跑；Run 置 `queued`（有 `admit` 回调，例如 `App`）或 `running`（裸 `ControlPlane`），并入队 START | 依赖“自动重置下游”的调用方改为只重试失败 Stage；未启动的 Stage 保持 `pending`，由引擎继续推进 |
| `StageStatus.SKIPPED`；`on_error="skip"` 将出错的 Stage 标记为 skipped | `StageStatus` 只有 `pending`/`running`/`succeeded`/`failed` | Job 级 `on_error="skip"` 失败时 Job 保留 `failed` 在 `JobSnapshot`，后续 Job 继续，Stage 仍可成功；检查所有按 `skipped` 分支的代码 |
| `StageSnapshot.attempts` / `retry_at` / `retry_attempt`，以及 SQLite `run_stages` 对应列 | 移除；Stage 用 `visits` 记录进入次数，Job 级 `attempts`/`retry_at`/`retry_attempt` 保留在 `JobSnapshot` | 读取/断言改为 `visits` 或 `JobSnapshot` 字段 |
| 事件 `STAGE_SKIPPED`、`STAGE_RETRY_SCHEDULED`、`SUB_RUN_STARTED`、`SUB_RUN_FINISHED`；Job 事件 `data` 含 `required`；事件 `data` 含 `parent_run_id` | 上述事件删除；Stage 事件 `data` 用 `{"visit": N}`（`stage_failed` 为 `{"error": ...}`）；Job 事件 `data` 含 `job`/`attempt`/`on_error`（失败另带 `error`，重试调度另带 `backoff`）；事件不再含 `parent_run_id` | 更新事件消费者、日志/指标与测试断言：用 `on_error` 取代 `required`，按 `visit` 读取 Stage 次数 |
| 旧 SQLite 数据库（含 0.6 表结构） | schema 全新创建；无迁移脚本/原地升级路径 | 换新 `runs.db` 文件重新创建运行；不要复用旧库 |
| gevent 自动探测（`_gevent_patched`、async 执行的 gevent 分支、gevent 开发依赖） | 移除；**不承诺 gevent 兼容**。异步 Job 不会被自动适配到 gevent monkey-patching | 在 gevent 环境下要么避免对异步 Job 使用 gevent/monkey-patch，要么把 Flow 放到未受 patch 事件循环影响的独立进程/线程中运行；或改用同步 Job |

### 代码迁移片段

#### 1) Flow / Stage / Job 定义

```python
# 0.6（已移除）
flow = Flow(
    name="tax",
    entry=("collect",),
    stages=[
        Stage(
            name="collect",
            next_stages=("parse", "upload"),
            next_limit=2,
            jobs=(Job(collect, name="collect"),),
        ),
        Stage(name="parse", jobs=(Job(parse, name="parse", required=False),)),
        Stage(
            name="upload",
            timeout=120,
            retry=RetryPolicy(max_attempts=2),
            jobs=(Job(upload, name="upload", timeout=60),),
        ),
    ],
)
```

```python
# 0.7：从入口沿 next_stages 展开后继计划（元组串行、parallel 组并行）；
# timeout/retry/on_error 全部在 Job 上
collect_stage = Stage(name="collect", jobs=(Job(collect, name="collect"),))
parse_stage = Stage(name="parse", jobs=(Job(parse, name="parse", on_error="skip"),))
upload_stage = Stage(
    name="upload",
    jobs=(
        Job(
            upload,
            name="upload",
            timeout=60,
            retry=RetryPolicy(max_attempts=2),
        ),
    ),
)
collect_stage.next_stages = (parse_stage,)
parse_stage.next_stages = (upload_stage,)
flow = Flow(name="tax", entry=collect_stage)
```

原来 `parse` 与 `upload` 若是并行分支，可写成
`collect_stage.next_stages = parallel(parse_stage, upload_stage, max_workers=2)`；不写 `max_workers` 时组内全部
同时启动，写 `1` 则退化为声明顺序。`parse` 的 `skip` Job 失败记录在 `JobSnapshot` 中但 Stage 仍成功，随后
`upload` 执行。

#### 2) 环回 / 返回值

```python
# 0.6（已移除）：Job 返回 Stage 名触发环回，返回多个/未知名抛 ContractError
def step(ctx):
    ...
    return "step"
```

```python
# 0.7：返回值不再触发跳转，ContractError 已删除；重复执行由调用方驱动多个 Run
for round_no in range(3):
    engine.run(run_id=f"tax-{round_no}", initial_state={"round": round_no})
```

#### 3) 子 Run → 独立 Run

```python
# 0.6（已移除）：父 Stage 内扇出并 join 子 Run
child = ctx.spawn("item", run_id=f"{ctx.run_id}-{item}", initial_state={"item": item})
summary = ctx.join(child)
if summary.status is not RunStatus.SUCCEEDED:
    raise RuntimeError(summary.error)
```

```python
# 0.7：扇出为独立 Run，由外部编排/控制面协调；同一 App 内共享 Policy 做进程内限速
for item in items:
    app.start(
        flow="item",
        run_id=f"{run_id}-{item}",
        state={"item": item},
        labels={"batch": run_id},
    )
# 查询进度：app.control.runs_page(labels={"batch": run_id})["items"]
# 需要等待/握手：业务 Job 内 ctx.wait + app.control.signal_receipt，或由外部编排器协调
```

0.7 没有 `ctx.spawn`/`ctx.join`、`SubRunner`、`SubRunError`、父子运行级联与按父子关系查询的接口；固定条目
且适合在单 Run 内执行的场景，可直接写成一个 Stage 的多个 Job / `parallel(...)` 组。

#### 4) 控制面与可见范围

```python
# 0.6（已移除 visible_stages/descendants）
control = ControlPlane(
    store=store,
    visible_stages={"collect", "upload"},
    descendants=my_descendants,
)
app = App(store=store, flows=[flow], visible_stages={"collect"})
```

```python
# 0.7：所有 Stage 可见；retry 只重置失败的 Stage 本身
control = ControlPlane(store=store, clock=time.time, admit=None, on_terminal=None)
app = App(store=store, flows=[flow])
```

`control.children(...)` 与 `GET /runs/{id}/children` 已删除；`pause`/`resume`/`cancel` 只作用于目标 Run，
不再向任何下级运行级联。

#### 5) gevent

0.7 不再自动检测 gevent（`_gevent_patched` 与异步执行的 gevent 分支已移除，gevent 也从开发依赖移除）。
异步 Job 不会被自动适配到 gevent monkey-patching：在 gevent 进程中，要么避免对异步 Job 使用 gevent /
monkey-patch，要么把 Flow 放到未受 patch 的事件循环影响的独立进程/线程中运行。0.7 不承诺 gevent 兼容。

#### 6) SQLite

0.7 的 `SQLiteStateStore` 在打开时按新 schema 创建表，**没有从 0.6 或更早数据库迁移的路径**。0.6 的
`runs.parent_run_id`、`run_stages.attempts/retry_at/retry_attempt` 及父索引已移除；请换用新的 `runs.db`
文件并重新创建运行。

### 新模型要点

- Flow 是从入口沿 `next_stages` 展开的 Stage 计划：元组后继按声明顺序串行，`parallel(...)` 组按组自身的
  `max_workers` 并行（`None` 不限）；任一 Stage 失败后不再启动新 Stage，在飞兄弟跑完后 Run 失败，
  未启动的 Stage 保持 `pending`。
- Stage 负责 Job 调度（`jobs`/`next_stages`/`policies`/`hooks`）；并发上限与池类型属于各
  `parallel(...)` 组。Job 负责执行配置（`timeout`/`retry`/`on_error`/`hooks`）并支持同步/异步函数；入口
  Stage 的执行环境由 `Flow(entry_executor=...)` 声明。
- `on_error="abort"`（默认）失败时组内已启动的 Job 跑完、未启动的不再启动，后续 Job 组停止、Stage 与 Run 失败；
  `on_error="skip"` 记录 Job `failed`，后续 Job 继续，Stage 仍可成功。
- Job 级续跑默认开启；控制面 `retry` 只接受 `failed` Stage，`mode="unfinished"`（默认）保留已成功 Job 与
  `partial_state`，`mode="all"` 清空二者整段重跑该 Stage。
- `RunStatus` 为 `queued`/`running`/`waiting`/`paused`/`succeeded`/`failed`/`cancelled`；
  `StageStatus` 为 `pending`/`running`/`succeeded`/`failed`。

### 0.7 后续兼容新增与行为调整

以下为 0.7 内的新增与行为调整（含少量破坏性 API 收敛），SQLite 库无需改动：旧 0.7 库在打开时会自动
创建 `resource_leases` 表。

- **标准 REST API 为唯一 HTTP 入口**：`App.api_router(prefix="/api/v1", auth=None, ui=None, ui_prefix="/ui")`
  提供版本化 REST API 与可选单文件控制台（`App(..., ui=True)` 或 `api_router(ui=True)` 开启，显式 `False` 或
  `ui_prefix=None` 关闭）；旧的 `/runs` 控制面路由、`App.router()`、`build_router` / `build_app_router` /
  `build_ui_router` 与 legacy 控制台模式已删除。控制台升级为运行 / 流程 / 运行图三页签，只调用 `/api/v1`，
  使用 `GET /api/v1/flows/{flow}` 计划接口、启动表单、state 注入表单、Stage/Job 两级 SVG 节点图与可配轮询
  周期；不新增引擎控制语义。
- **移除 `@stage` 与可调用对象直传 Stage/后继**：Stage 统一用 `Stage` 子类（推荐）或 `Stage(jobs=...)`
  显式构造；`Flow(entry=...)`、`next_stages`、`parallel(...)` 只接受 `Stage` 实例或子类，普通函数、可调用
  对象或 `Job` 直接传入会抛 `FlowConfigError`。`FunctionStage`、`stage` 装饰器与顶层导出已删除；`@job`
  与 `Stage(jobs=...)` 保留用于组合/动态拼装。现有 `@stage` 函数改写为 `Stage(jobs=(job,), name=...)`
  或 `Stage` 子类，删除 `from crawlflow import stage`，`Flow(entry=fn)` 改为传入 Stage 实例/子类。

- **执行后端声明收敛（破坏性）**：移除 `Stage(executor=...)`、`Job(executor=...)` 与 `@job(executor=...)`；
  整段入口 Stage 进程隔离改用 `Flow(name=..., entry=..., entry_executor="process")`（只作用于入口 Stage，
  不继承给后继）；多段或分支进程隔离用 `next_stages = parallel(..., executor="process")`；单 Job 进程
  隔离用 `jobs = (parallel(Job(...), executor="process"),)`。`parallel` 的 `executor` 默认 `thread`；
  process 环境内禁止嵌套 process 组（构建期 `FlowConfigError`）。计划接口顶层新增
  `entry_executor`，Stage 与 Job 步骤不再输出 `executor`，组步骤输出组 `executor`。

- **分层资源作用域**：`run` / `task` / `app` 三级作用域，`ctx.acquire(..., scope=)`、`App.resources`；
  Job 每次尝试的 `task` 作用域在 attempt 结束时强制清理。
- **ResourceRef / Resolver 与租约**：`ResourceRef`、`register_resolver` / `unregister_resolver`、
  `ctx.resolve(ref, scope=, lease=)`、`ResourceError` / `ResourceStaleError` / `ResourceLeaseError`、
  `ResourceLease` 及 `StateStore` 的 5 个资源租约方法。租约簿记在同一 `StateStore` 内提供独占与自动续租，
  跨主机分布式锁与业务资源生命周期仍由宿主承担。
- **App 生命周期与维护任务**：`App.close(timeout=)` 按序取消活跃 Run、等待线程、排空执行器并释放作用域，
  `App.add_maintenance(...)` 注册单进程周期维护任务。详见 [资源与生命周期](resources.md)。

### 验证

```bash
./.venv/Scripts/python.exe -m pytest
./.venv/Scripts/python.exe -m ruff check .
./.venv/Scripts/python.exe -m mypy src
```

## 从 0.5 升级到 0.6

> **历史记录（0.6）**：本节部分能力已在 0.7 中调整或移除——子 Run 相关（`ctx.spawn`/`ctx.join`、
> `SubRunError`、子 Run 准入）、Stage 级重试/超时、gevent 兼容等不再存在；当前行为以「从 0.6 升级到 0.7」为准。

0.6 是**新增能力为主**的版本：thread/process 双执行后端、Run 作用域清理、wait/signal 持久化邮箱、
自定义事件与日志上下文、Run 标签/优先级与准入、延迟指令与非阻塞退避重试。定义层无破坏性 API 变更，
但 **SQLite 表结构与 `StateStore` 协议有变更，0.5 数据库不可原地升级**。

### 破坏性 / 需要处理

| 0.5 | 0.6 | 处理 |
| --- | --- | --- |
| 旧 SQLite 文件 | `runs` 增 `labels`/`priority`/`waits`；`run_stages` 增 `retry_at`/`retry_attempt`；`commands` 增 `due_at`/`priority`；新增 `run_signals` 表 | 换新库文件重跑；无原地迁移脚本 |
| 自定义 `StateStore` | 协议新增 `runs(labels=)`、`enqueue_command(due_at=, priority=)`、`claim_command(now=)`、`next_pending_due`、`has_open_command`、`try_admit_run`、`add_signal`、`pending_signals`、`ack_signals` | 补齐实现；`EventHooks` 已透传。实现者若沿用旧的 `enqueue_command`/`claim_command` 签名，`EventHooks` 对默认参数保留兼容调用 |
| `RunStatus` | 新增 `queued`、`waiting` | 外部按状态分支的代码需覆盖新状态；终态判断仍可用 `succeeded/failed/cancelled` |
| 暂停/恢复后的 runtime | thread 后端 Run 作用域跨 `pause`/`waiting` **保留**，仅终态/取消/`engine.close()` 清理 | 不再依赖恢复时重建资源；需要尽早释放用短作用域或 `try/finally` |
| `ctx.acquire(key, factory)` | 新增可选 `dispose=`；`ctx.on_cleanup(fn)` 新方法 | 向后兼容；process 后端资源在子进程退出前清理 |
| 指令去重 `(run_id, stage, kind)` | 仅对 `pending` 指令去重；`claimed` 不再阻止下一次延迟重试入队 | 依赖旧去重行为的自定义调用方需检查 |
| `App.start` 默认初始状态 | 配置 `max_active_runs`/`label_limits` 或 `delay > 0` 时初始为 `queued`；`run_queued` 在准入时追加，`run_started` 在真正开始执行时追加 | 不要假设 `start` 返回 `running` 或立刻有 `run_started` |
| `claim_command` | 只领取 `due_at <= now` 且所属 Run 为 `running` 的指令 | 自定义 scheduler 需配合准入或检查返回 `None` |
| `run_resumed` 事件 | `data` 可带 `reason`: `manual` / `signal` / `timeout` | 旧逻辑读 `data.get("reason")` 安全 |
| `ProcessExecutionError` / `WaitTimeoutError` | 新公开异常（顶层导出），均继承 `CrawlflowError` | 需要时按普通 Job/Stage 失败处理 |

### 新增能力速查

- **执行后端**：`Flow(entry_executor="process")` 让入口 Stage 整段在 spawn 子进程执行（只作用于入口 Stage），
  `parallel(..., executor="thread"|"process", max_workers=N)` 让组拥有自己的线程池或进程池（容量 `N`，`executor`
  默认 `thread`）；`Stage` / `Job` 自身不再接受 `executor`。`Executor(process_workers=, max_tasks_per_child=,
  cancel_grace=)` 中 `process_workers` 管理入口 process Stage 的全局进程池，组池沿用 `max_tasks_per_child` 与
  `cancel_grace`。process 定义必须可按模块路径导入还原（无 lambda/闭包/局部定义）；process 环境内禁止嵌套
  process 组；`ctx.runtime` 局部。（**0.7 已移除** `ctx.spawn`/`ctx.join` 与 `SubRunError`：不再有子 Run；
  process 内仍只保留局部 runtime 与嵌套 process 限制。）
- **上下文 API**：`ctx.acquire(..., dispose=)`、`ctx.on_cleanup(fn)`、`ctx.wait(name, timeout=)`、
  `ctx.emit(name, data=None)`。
- **控制面**：
  - `ControlPlane.runs_page(labels=...)`；`runs` 摘要增加 `labels`/`priority`，`run` 详情增加 `waits`。
  - `ControlPlane.signal_receipt(run_id=, name=, payload=None)`；REST 入口
    `POST /api/v1/runs/{id}/signals/{name}`。
  - `GET /api/v1/runs?label=key:value`（可重复、全部匹配、非法 400）；`POST /api/v1/runs` 支持
    `labels`/`priority`/`delay`。
  - `cancel` 允许 `queued`/`running`/`waiting`/`paused`；`pause` 仍只允许 `running`；
    `signal` 终态 409、负载不可序列化 400。
- **App**：`max_active_runs`、`label_limits`、`log_context`；`start(..., labels=, priority=, delay=)`；
  调度线程统一处理准入、延迟启动、到期重试、等待超时与租约回收。
- **事件与订阅**：`run_queued`、`run_waiting`、`signal_received`、`wait_timeout`、`cleanup_failed`、
  `custom`；`EventHooks.subscribe(name, listener)` / `unsubscribe` 支持内置与自定义事件名。
- **日志上下文**：`crawlflow.log_context.current_log_context()` / `log_context(...)` / `LogContextFilter` /
  `install_log_context_filter()`；`App(log_context=True)` 自动为 root handlers 安装。
- **新导出**：`ProcessExecutionError`、`WaitTimeoutError`、`WaitRecord`、`SignalRecord`、
  `LogContextFilter`、`current_log_context`、`log_context`、`install_log_context_filter`。

### 语义注意

- **wait 至少一次**：Job 失败/中断时未确认信号占用释放，恢复后可能再次获得同一 payload，业务需幂等；
  信号优先于同刻超时；等待超时按 `WaitTimeoutError` 进入失败/重试路径。
- **清理回调**：LIFO、单次；`cleanup_failed` 不覆盖原始错误也不改终态；process 超时/强杀不保证清理执行；
  thread 作用域暂停/等待期间持续占用资源，需要尽早释放应使用短作用域。
- **非阻塞重试**：`RetryPolicy.backoff > 0` 仅在 App/FlowRegistry 驱动下转为 `queued` + 到期 `START`；
  直接 `Engine.run` 保留阻塞退避以兼容脚本。`StageSnapshot`/`JobSnapshot` 新增 `retry_at`/`retry_attempt`。
  （**0.7 变化**：`StageSnapshot` 已移除这些字段，仅 `JobSnapshot` 保留。）
- **子 Run 准入**：子 Run 绕过 `max_active_runs`/`label_limits`，避免父 Run 占满槽位后 `ctx.join` 死锁。
  （**0.7 已移除**：不再有子 Run，所有 Run 共用同一准入路径。）
- **process 超时/取消**：timeout 强杀抛 `StageTimeoutError`；cancel 超过 `cancel_grace` 强杀抛
  `RunInterrupted`；崩溃转 `ProcessExecutionError`；`pause` 仅协作标志，不设宽限强杀。
  （**0.7 变化**：Stage 级 timeout 已移除，只有 Job 级 `timeout`；行为细节见 0.7 部署文档。）
- **单机边界不变**：准入、延迟指令、进程池与 SQLite 事务仅保证单机多进程；Flow 多版本、outbox、Artifact、
  控制面鉴权与跨主机分布式协调/资源调度仍由宿主/部署层承担。

### 验证

```bash
./.venv/Scripts/python.exe -m pytest
./.venv/Scripts/python.exe -m ruff check .
./.venv/Scripts/python.exe -m mypy src
```

## 从 0.4 升级到 0.5

> **历史记录（0.5）**：本节的 `entry` / `next_stages` / `next_limit` / 环回 / `ContractError` 已在 0.7
> 精简重构中全部移除；当前 Flow 为入口 + `next_stages` 计划，迁移请按「从 0.6 升级到 0.7」处理。

0.5 同时带来两项变化：DAG 定义从“向上游声明依赖”改为“向下游声明边”（**破坏性**），以及 Stage 类内带
`self` 的 Job 和 Flow / Stage / Job 三层生命周期钩子（纯新增）。不新增事件、不改快照结构，**0.4 数据库
可直接使用**。

### 破坏性变更：`depends_on` → `next_stages` + `entry`（0.7 已移除）

| 0.4 | 0.5 | 处理 |
| --- | --- | --- |
| `Stage.depends_on` | `Stage.next_stages` | 反向书写：原来的上游改为“它的 `next_stages` 包含本 Stage” |
| `depends_on=None`（前一个 Stage 之后） | 无隐式顺序 | 显式补边：前一个 Stage 写 `next_stages=("本 Stage",)` |
| `depends_on=()`（无上游，可并行） | 由 `Flow(entry=...)` 表达 | 把这些 Stage 列进入口；入口不得有上游 |
| `Flow(name=..., stages=[...])` | `Flow(name=..., entry=(...), stages=[...])` | `entry` 必填 |
| 无人指向、也无人依赖的 Stage 参与调度 | 从 entry 不可达的 Stage 记为 `unused`，不执行 | 要么接入图，要么删除；控制面 `retry` 仍可激活 |

并发控制相应前移：原先靠“多个 Stage 共享上游 + Stage 自身 `policies`”限流，现在可在上游声明
`next_limit=N`，框架自动生成作用于后续组、按 Run 隔离的协调策略。（**0.7 已移除 `next_limit`**：需要
限速/并发请使用 `Policy`、共享协调（例如按 Run 标签/外部协调器）或调整 Stage 内 `jobs` 结构，也可把工作
拆分为多个独立 Run。）

### 新增能力

| 能力 | 用法 |
| --- | --- |
| 类内 Job | 在 `Stage` 子类体内用 `@job` 定义第一个参数为 `self` 的方法，实例化时绑定 |
| Job 计划简写 | 序列步骤用元组；整段并行组可直接写 `parallel(...)` |
| 生命周期钩子 | `Flow(hooks=)`、`Stage(hooks=)` / 类属性、`Job(hooks=)` / `@job(hooks=)` |
| `Hooks` API | `on_start` / `on_end` / `on_error` 支持多监听器（装饰器叠加或构造传序列）；`remove(kind, fn)` / `clear(kind=None)`；运行期可增删，不冻结 |
| `Context` 字段 | 新增 `ctx.job`（Stage 级钩子为 `None`）与 `ctx.job_attempt`（Stage 级为 `0`） |
| 新导出 | `Hooks` |

### 行为注意

- **构建后冻结范围**：`Flow(...)` 构建时只冻结 Stage 属性；再改 Stage 属性抛 `FlowConfigError`。
  `Hooks` 不冻结，运行期可增删监听器。
- **实例隔离**：每个 Stage 实例获得类体 `Hooks` 与全部 `Job` 的独立副本（含静态/模块级 Job）。
- **统一执行链**：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件；钩子对 `state` 的写入随结果提交；
  钩子失败按该层失败/重试路径处理，不提交成功结果，`on_start` 失败时不发 `*_started`。
- **异常始终严格**：删除 `Hooks(strict=...)`；任一监听器抛错即停止该槽位并传播。`on_error` 自身异常只记
  日志、不覆盖原始错误。
- **`on_error` 终态一次**：只在最终失败/中断时触发，不在中间重试时触发；写入随失败快照提交。
  （**0.7 变化**：Job 的 `on_error` 钩子仍在失败/中断时触发；Job 的 `on_error` 配置值改为
  `"abort"`/`"skip"` 语义，见 0.7 迁移表。）
- **Flow 钩子**：`on_start` 只在首次运行触发（`resume` 不重触发）；`on_end` 仅 `succeeded` 提交前触发；
  `on_error` 仅 `failed` 终态前触发，错误参数是 `snapshot.error` 字符串；`paused` / `cancelled` 不触发
  Flow 任何钩子（取消不触发 `on_end`）。
- **绑定范围**：只绑定类体内第一个参数为 `self` 的方法；模块级函数与 `staticmethod` 不绑定，
  `classmethod` 明确拒绝。

### 验证

```bash
./.venv/Scripts/python.exe -m pytest
./.venv/Scripts/python.exe -m ruff check .
./.venv/Scripts/python.exe -m mypy src
```

## 从 0.3 升级到 0.4

> **历史记录（0.4）**：本节中的 Job 返回值环回、`ContractError`、Stage 级 `retry_unfinished` 与 Stage 级
> timeout/retry/on_error 已在 0.7 移除；当前 Job 配置为 `timeout`/`retry`/`on_error`，见「从 0.6 升级到 0.7」。

0.4 在 Stage 内部引入 **Job 计划**（Stage = 有序 Job 序列，`parallel(...)` 分组并发）。
**0.3 数据库不可原地升级**：`run_stages` 新增 `jobs` 与 `partial_state` 列，换新文件重跑。

### 破坏性变更

| 0.3 | 0.4 | 处理 |
| --- | --- | --- |
| 子类重写 `Stage.run` | 声明类属性 `jobs`（Job 序列） | 把 `run` 的函数体包成 `Job(fn)` 或类内 `@job` 方法放进 `jobs` |
| Stage 直接返回下一个 Stage 名 | **Job** 返回 Stage 名触发环回（**0.7 已移除**环回与 `ContractError`） | 返回值语义移到 Job；一次尝试多个名字或未知名抛 `ContractError` |
| Stage 是唯一执行单元 | `Job` 拥有 `required` / `retry` / `timeout`（**0.7**：`required` 由 `on_error="abort"` / `"skip"` 取代，`retry`/`timeout` 保留） | 需要的失败隔离放到 Job 级 |
| 失败即整段重跑 | 默认 `retry_unfinished=True` 跳过已成功 Job（**0.7 已移除 `retry_unfinished`**；默认 Job 级续跑保留，整段重跑用 `retry(mode="all")`） | 要旧行为设 `retry_unfinished=False` 或 `retry(..., mode="all")` |
| 事件只有 Stage 级 | 新增 `job_started` / `job_retry_scheduled` / `job_finished` / `job_failed`（**0.7** 起 Job 事件 `data` 含 `on_error`，不再含 `required`） | 按 `job` 字段过滤；`data` 含 `required` |
| `StageSnapshot` 无 Job 信息 | 新增 `jobs`、`partial_state` | 控制面详情与 `/stages` 载荷含 `jobs` 列表 |
| 控制面 `retry` 无模式 | `retry?mode=unfinished` / `all` | 默认 `unfinished`；`all` 整段重跑 |

### 语义要点

- 串行步骤按声明顺序执行；`parallel(...)` 组拥有自己的线程池或进程池，池容量为 `max_workers`，组内并发数 =
  `min(max_workers, 待运行 Job 数)`；`max_workers` 默认 `None`（容量等于待运行 Job 数，全部同时启动），
  写 `1` 时组内串行（process 组仍为单进程池）。（**0.7 后续**：executor 声明收敛到 `Flow` / `parallel`，
  不再有 Stage/Job 后端同构要求。）
- 同一并行组两个 Job 写同一 `state` 键 → `ContractError`，Stage 失败且不重试；串行步骤之间允许覆盖。
  （**0.7 已删除 `ContractError`**：并行写同一键按提交顺序合并，last-writer-wins。）
- 必需 Job 失败：当前组跑完、后续组不启动；`required=False` 的失败只记录，Stage 继续。
  （**0.7 对应**：默认 `on_error="abort"` 与 `on_error="skip"`。）
- `Stage.timeout` 是整次尝试的共享截止时间，实际 Job 超时取 `min(job.timeout, 剩余)`。
  （**0.7 已移除 Stage 级 timeout**，只有 Job 级 `timeout`。）
- 暂停/取消中断时 Job 记回 `pending`，已完成 Job 的产物留在 `partial_state`，恢复时跳过它们。
- 契约错误（`ContractError`）始终不重试、不应用 `on_error`。（**0.7 已移除 `ContractError`**。）

### 验证

```bash
./.venv/Scripts/python.exe -m pytest
./.venv/Scripts/python.exe -m ruff check .
./.venv/Scripts/python.exe -m mypy src
```

## 从 0.2 升级到 0.3

> **历史记录（0.3）**：本节描述 DAG / 子 Run 模型；0.7 已回到入口 + `next_stages` 的 Stage 计划并移除子 Run、环回与
> `ContractError`，当前迁移请以「从 0.6 升级到 0.7」为准。

0.3 重写了调度与存储模型，**数据库不可原地升级**。升级步骤：换新 `runs.db`，代码按下列差异调整。

### 破坏性变更

| 0.2 | 0.3 | 处理 |
| --- | --- | --- |
| 线性链 / 隐式顺序 | 显式 DAG（0.5 起为 `next_stages` + `entry`；**0.7 改为入口 + `next_stages` 计划**） | 0.3 时补 `depends_on`；升级到 0.5 时再按上一节改写为前向边；0.7 时用入口 + `next_stages` 值计划（元组串行） |
| `FanOutStage` / `StageItem` / `stage_items` | 子 Run（`ctx.spawn` / `ctx.join`；**0.7 已移除**，改用多个独立 Run 或 Stage 内 Job 计划） | 把条目处理改成子 Flow，父 Stage spawn 后 join |
| `run_flow` 内的静态条目 | 运行期动态条目 | 用子 Run 在运行时按数据扇出 |
| `runtime_only` 重放 | `ctx.acquire` 惰性资源 | 把 session/浏览器构建包进 factory |
| 快照 `cursor` / `from_stage` 续跑 | 按 Stage 状态续跑 | 去掉 `from_stage`，用 `ControlPlane.retry` + `engine.resume` |
| 事件/`stage_items` 表 | 四表 `runs/run_stages/events/commands` | 换库重跑，无需数据迁移脚本 |
| 失败下游标记 skipped | 下游保持 `pending` | 依赖 `skipped` 的下游判断的代码需调整 |
| 返回任意 Stage 名跳过执行 | 返回已声明 Stage 名会**环回**重跑（**0.7 已移除**环回与 `ContractError`） | 梳理返回值意图；未知名抛 `ContractError` |

### 0.3 迭代内的接口变更（加固后）

- `complete_command(command_id=, result=, worker_id=)` 新增 `worker_id`，必须与认领者一致，否则抛
  `CommandError`。
- 自定义 `StateStore` 需实现新增协议方法：`run_status`、`check_state`、`claim_run` / `renew_run` /
  `release_run` / `run_owner`；`snapshot` 增加 `include_state`，`events` 增加 `limit`。
- `Command.kind` 与 `enqueue_command` 默认值为 `CommandKind.START`（控制面 `retry` 也入队 `start`）。
- `EventHooks` 默认隔离监听器异常；需要旧的“异常向外传播”行为请传 `strict=True`。
- 移除 `InvalidResumeError`；运行租约冲突改抛 `RunLockedError`。
- `state` 不可序列化在 `create_run`/`inject`/保存前即抛 `StateSerializationError`。

### 语义要点

- `engine.resume` 对 `succeeded`/`failed`/`cancelled` 直接返回。要让失败的运行继续，必须先用
  `ControlPlane.retry(stage=...)`，它会重置失败 Stage 及其传递下游。（**0.7 变化**：只重置失败的 Stage
  本身，不再追踪下游。）
- 失败的 Stage 不会被自动重排，其下游保持 `pending`，其余并行分支继续跑完，运行最终判 `failed`。
  （**0.7 变化**：Flow 按 `next_stages` 计划执行；失败后不再启动新 Stage，未启动者保持 `pending`，
  在飞并行分支跑完，其他分支不再启动。）
- `on_error="skip"` 只把**出错 Stage**标记为 `skipped`，下游照常推进。
  （**0.7 变化**：已移除 Stage 状态 `SKIPPED`；Job 级 `on_error="skip"` 把 Job 记为 `failed`，Stage 仍可成功。）
- 暂停/取消是协作式的：Stage 在 `ctx.checkpoint()` 或边界响应；半成品 `state` 不提交。
- 每次尝试的 `attempts`、进入次数 `visits` 都累计（跨重试与环回）。
  （**0.7 变化**：Stage 只保留 `visits`；Job 级尝试次数在 `JobSnapshot.attempts`。）

### 验证

```bash
./.venv/Scripts/python.exe -m pytest
./.venv/Scripts/python.exe -m ruff check .
./.venv/Scripts/python.exe -m mypy src
```

## 从 scf-crawl-server1 迁入（备忘）

原 `scf-crawl-server1` 面向税局登录、税务、发票采集，Python 3.8。迁移目标是把这些采集步骤落到 crawlflow 的 Stage / Flow 上。

### 能力映射

| server1 结构 | crawlflow 对应 |
| --- | --- |
| 登录步骤（会话、cookie） | 一个 `login` Stage，`ctx.acquire` 管 session |
| 税务数据抓取 | Stage，读写共享 `state`，用 `entry` + `next_stages` 声明后继计划（元组串行）保证先后 |
| 发票采集（按票据/期间扇出） | 多个独立 Run（`App.start` 按条目扇出，共享 `App` / `Policy` 限速），或 Stage 内 `parallel(...)` 作业组 |
| 外部接口限速 | `Policy(min_interval=..., max_concurrency=...)` |
| 失败重试/断点续跑 | Job 级 `RetryPolicy` + `SQLiteStateStore` 持久化（Job 级续跑默认开启） |
| 人工干预/补数 | 控制面 `inject` / `pause` / `retry` |

### 运行时差异

- **Python 3.8 → 3.10+**：用项目 venv（`.venv/Scripts/python.exe`，3.10.11）；`|` 联合类型、`match`、
  `from __future__ import annotations` 等需按 3.10 语法书写。
- **动态条目用独立 Run 或 Stage 内 Job 计划**：server1 里按列表循环的采集，改为调用方按数据创建多个独立
  Run（`App.start` 或控制面 `POST /api/v1/runs`），或把条目变成 Stage 内的多个 Job / `parallel(...)` 组；0.7 不再有
  子 Run。
- **限速是进程内**：`Coordinator` 只在单个执行器进程内计数。多进程部署时，税局侧的真实全局限速要靠
  网关/上游或单进程集中执行来保证。
- **状态是共享普通字典**：引擎不校验键、不裁决写入；并行写同一键按提交顺序合并（last-writer-wins）。
  缺键表现为普通 `KeyError`，按 Job/Stage 的既有失败语义处理。结构用 `TypedDict` 表达，关键字段在测试中覆盖。
- **登录会话不进 `state`**：session/浏览器是活对象，放 `ctx.acquire`；`state` 只放可序列化的 cookie 等。

### 建议落地顺序

1. 先把一个税种的最小链路（登录 → 抓取 → 落库）做成一个 Flow，用 `InMemoryStateStore` 验证通过。
2. 换成 `SQLiteStateStore`，验证暂停/注入/续跑。
3. 把发票等按条目采集改成多个独立 Run（`App.start` 或 `POST /api/v1/runs`），在同一 App 内配 `Policy` 限速；
   单 Run 内固定条目可用 Stage 的 `parallel(...)` 作业组。
4. 接入 `App` + 控制面，用 `POST /api/v1/runs` 触发、事件游标观测。
