# 部署与安全

## 推荐装配

长驻服务用 `App` 把执行器、注册表、worker 池与控制面装配到一起：

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from crawlflow import App, SQLiteStateStore

flow = ...  # 你的 Flow

service = App(store=SQLiteStateStore(path="runs.db"), flows=[flow], workers=4, ui=True)


@asynccontextmanager
async def lifespan(_: FastAPI):
    service.open()
    try:
        yield
    finally:
        service.close()


api = FastAPI(lifespan=lifespan)
api.include_router(service.api_router(prefix="/api/v1", ui=True))   # 标准 REST API + 控制台 /ui
```

外部业务平台对接使用 `service.api_router(prefix="/api/v1", auth=...)`（响应模型/OpenAPI、统一错误信封、
游标分页、ETag/`If-Match`、幂等信号与 SSE）；`/api/v1/health` 可用于探活。若希望未匹配路由等宿主级错误也使用
统一错误信封，在宿主 `FastAPI` 上调用 `crawlflow.control.rest.install_error_handlers(api)`；CORS 由宿主应用按需配置。

内置控制台默认关闭；需要时用 `App(..., ui=True)` 或 `api_router(..., ui=True)` 显式开启，`ui_prefix=None`
或 `ui=False` 关闭。控制台页面仅调用 `/api/v1`，并复用 `auth` 依赖；未传 `auth` 时与 API 一样需置于网关
鉴权之后。

- `App.open()` 启动 worker 线程、调度/回收线程与已注册的维护任务线程：worker 轮询指令队列；调度线程持续做三件事——把
  **租约已过期**且无待处理指令的 `running` 运行重新入队、按 `priority`/`created_at` 准入到期
  `queued` Run（含 `delay`/延迟重试）、扫描 `waiting` Run 的等待超时；仍被其他进程驱动的运行不会重复入队。
  `open()` 还会先做一次孤儿运行回收；调度循环每隔 `max(poll_interval, 0.5)` 秒执行一轮。
- `App.close(timeout=5.0)` 按固定顺序释放：置停止事件并取消本进程内仍活跃的 Run → 等待后台线程（调度、worker、
  维护任务）退出，超时仍有线程存活则抛 `RuntimeError` 且不释放任何资源，可稍后重试 → 自建执行器时
  `shutdown(wait=True)` 排空在途线程任务并回收进程池子进程 → 关闭注册表（各引擎的 Run 作用域与资源租约续租
  线程）→ 关闭 App 作用域并记录清理失败日志。外部传入的 `Executor` 由宿主负责 shutdown。
- `App.open()` 重复调用抛 `RuntimeError`；关闭后可再次 `open()`，会重建自建的 `Executor` 与 App 作用域并
  重启已注册的维护任务。准入与延迟调度依赖 App 线程；直接 `Engine.run` 不使用 App 调度器，保留阻塞式退避重试
  语义。资源作用域、`ResourceRef` 解析器、租约与 `add_maintenance` 详见 [资源与生命周期](resources.md)。

## 四段模型与执行并发

0.7 的对象模型固定为四段：`App` / `Flow` / `Stage` / `Job`。

- **Flow**：`Flow(name=..., entry=..., policies=(), hooks=None, entry_executor=None)`。从 `entry` 出发，每个 Stage 用 `next_stages`
  声明后继计划：元组按顺序串行，`parallel(...)` 组并发（`parallel(a, b, max_workers=2, executor=...)`，`max_workers` 是该组
  线程池/进程池的容量；`executor` 默认 `thread`，可选 `"thread"` / `"process"`）。`entry_executor` 只控制入口
  Stage 的环境（`"process"` 时入口 Stage 在 spawn 子进程执行），不继承给后继。
  构建期展开整棵计划并校验；没有环回或条件跳转。串行步骤中的 Stage 完成（成功或失败）后才进入下一项；并行组内各分支
  独立推进，全部完成后计划继续。失败会停止启动新 Stage，在飞兄弟跑完后 Run 失败。
- **Stage**：负责自己的 Job 调度与后继声明，字段为 `name`、`jobs`（`Job` / `parallel(...)` 计划）、
  `next_stages`、`policies`、`hooks`。并发上限与池类型属于各 `parallel(...)` 组本身（`max_workers` 默认
  `None`，即池容量等于待运行条目数；`executor` 默认 `thread`），Stage 不再是并发上限或执行后端的载体。
  Stage 不再拥有超时、重试或 `on_error`，状态只有 `pending` / `running` / `succeeded` / `failed`。
- **Job**：拥有执行配置：`name`、`timeout`、`retry=RetryPolicy(max_attempts, backoff)`、
  `on_error="abort" | "skip"`、`hooks`，可写同步或 `async def` 函数。`on_error="abort"`（默认）时组内已启动的
  Job 跑完、未启动的不再启动，后续 Job 组不再启动，Stage 失败，Run 失败；
  `on_error="skip"` 时该 Job 记为 `failed`，后续 Job 继续，Stage 仍可成功。
- **并发来源**：同一 Run 内，串行后继同时只有一个活动 Stage；`next_stages = parallel(...)` 组在组自身的线程池
  或进程池中推进多个 Stage（池容量为组 `max_workers`）。每个 Stage 内的 `parallel(...)` Job 组也使用自己的组池，
  容量同样是组级 `max_workers`。Run 之间通过多个 `App` worker/多个进程并发，共享限速/并发/互斥由 `Policy` 与
  进程内 `Coordinator` 协调。
- **Job 级续跑默认开启**：中断或失败的 Stage 保存 `partial_state` 与 `JobSnapshot`，恢复/重试时跳过已成功 Job；
  控制面 `retry(mode="all")` 会清空二者并整段重跑该 Stage。

## 进程模型

一个 `App` 的并发由以下层次组成：

| 层 | 数量 | 作用 |
| --- | --- | --- |
| worker 线程 | `workers`（默认 4） | 按 `poll_interval`（默认 0.2 秒）轮询指令队列，认领后调 `engine.resume` |
| 调度/回收线程 | `1` | 租约回收、准入与优先级调度、延迟指令到期、等待超时过期 |
| 执行器线程池 | `Executor.max_workers`（默认 8） | 跑 thread Stage 任务；process 入口 Stage 等待子进程期间也占用一个执行器线程 |
| Stage 间并行组池 | 每个 `parallel(...)` 后继组一个 `ThreadPoolExecutor` 或 `ProcessPool`，池容量为组 `max_workers`（`None` 时按组内 Stage 数） | 按组 `executor` 选择线程池或进程池（默认线程池）；Run 结束时销毁 |
| Job 并行组池 | 每次组执行创建一个组池，容量为 `min(组的 max_workers, 待运行 Job 数)`；`max_workers=None` 时等于待运行 Job 数 | thread 组用组内线程池，process 组用组内 `ProcessPool`；组结束销毁，`max_workers=1` 时串行内联（process 组仍为单进程池） |
| 入口进程池 | `Executor.process_workers`（默认 1，懒创建） | 只跑 `Flow(entry_executor="process")` 的入口 Stage；并行 process 组使用组自己的进程池；spawn 上下文 |
| 维护任务线程 | 每个 `App.add_maintenance` 注册项 1 个（`crawlflow-maintenance-<name>`） | 单线程串行执行周期任务 `fn(stop_event)`，异常隔离，`App.close()` 时停止 |
| 资源租约续租线程 | 每个持有持久资源租约的引擎 1 个（`crawlflow-resource-leases`，守护线程，懒启动） | 按约 `ttl / 3` 周期调用 `renew_resource`；`Engine.close()` 时停止 |
| 协调器 | 每执行器一个 | 进程内限速/并发/互斥（`Policy`） |

`POST /api/v1/runs` 只入队指令并返回 202，直到某个 worker 认领才真正执行；当 Run 初始为 `queued`（配置了
`max_active_runs` / `label_limits` 或 `delay > 0`）时，由调度线程准入为 `running` 后才可被 worker 认领。
Flow 的 Stage 按 `next_stages` 计划执行：串行步骤一次一个 Stage；并行后继组可在
组自身 `max_workers` 限额内同时运行多个 Stage。需要更高吞吐时还可以提交多个 Run（由
`workers` 与执行器线程池控制并发）或在 Stage 内声明 `parallel(...)` Job 组。

### 准入、标签与等待

```python
service = App(
    store=SQLiteStateStore("runs.db"),
    flows=[flow],
    workers=4,
    max_active_runs=8,
    label_limits={"tenant:tax": 2},
)
service.start(flow="demo", run_id="t1", labels={"tenant": "tax"}, priority=10, delay=5)
```

- 准入只统计 `running` Run；`queued` 按 `priority` 降序、`created_at` 升序提升。准入状态迁移由存储层原子
  完成（SQLite `BEGIN IMMEDIATE`），多 App 进程共享同库时仍成立。
- `waiting` Run 不占 worker 也不占准入槽位；`signal` 唤醒时若没有空闲槽位则回到 `queued` 等待。
- 所有 Run 共用同一准入路径；需要并行吞吐时启动多个 Run，由 `workers`、执行器线程池、
  各 `parallel(...)` 组的 `max_workers` 与进程池共同决定容量。
- `RetryPolicy.backoff > 0` 的重试在 App 驱动下转成 `queued` + 到期 `START` 指令，不阻塞 worker；
  `backoff == 0` 就地重试。Job 级续跑默认保留已成功 Job 与 `partial_state`。
- 标签为创建后不可修改的扁平 `str -> str`；`ControlPlane.runs_page(labels=...)` 与
  `GET /api/v1/runs?label=key:value` 按全部标签精确匹配。

### 进程执行后端契约

```python
executor = Executor(
    max_workers=8,
    process_workers=2,          # 入口进程池上限（Flow(entry_executor="process")），懒创建
    max_tasks_per_child=50,     # 每个子进程最多执行 N 个任务后回收
    cancel_grace=5.0,           # 取消协作宽限（秒），超时 terminate/kill
)
service = App(store=store, flows=[flow], executor=executor)
```

- process 定义（process 入口 Stage 的函数/Job/钩子与 process Job 组内的 Job 及其钩子）必须是**可按模块路径导入
  还原的顶层定义**；lambda、闭包、局部定义在 `Flow` 构建期抛 `FlowConfigError`。Windows 使用 spawn，子进程会重新导入模块。
- `Flow(entry_executor="process")` 把入口 Stage 整段在其 spawn 子进程中执行，父进程只通过 IPC 等待（父侧不设
  Stage 级超时）。Job 的 `timeout` 在子进程内由子引擎执行，到期抛 `StageTimeoutError` 并使 Stage 失败后
  回传；子进程内 `ctx.runtime` 局部：初始为空，`ctx.acquire` 在子进程内惰性创建，不读取/回写父 runtime；
  `entry_executor` 只作用于入口 Stage，不继承给后继。process 环境内禁止再声明 process 组（嵌套 process，
  构建期 `FlowConfigError`），其中的 thread/默认并行组在子进程内使用线程。
- `parallel(..., executor="process", max_workers=N)` 的 Job 组把组内 Job 尝试放进组自己的进程池：按
  `Job.timeout` 做硬截止（到期 `terminate → kill` 并抛 `StageTimeoutError`），Job 级 `retry` 可在父进程重试；
  子进程崩溃/非正常退出转 `ProcessExecutionError`，按普通 Job 失败与重试处理，进程池随后补位。该组不再受
  `Executor.process_workers` 约束。`parallel(..., executor="process")` 的 Stage 组同样由组进程池执行各后继
  Stage；`Stage` 与 `Job` 自身没有 `executor` 配置。
- thread Job 的 `timeout` 用辅助线程计时并抛 `StageTimeoutError`，但不会强杀已运行的 Python 线程；对可能
  阻塞或泄漏的采集库建议使用 process 入口 Stage 或 process 组。
- `cancel` 先给 `cancel_grace` 让子进程在 `ctx.checkpoint()`/边界响应，超时强杀并抛 `RunInterrupted`；
  `pause` 只发协作标志，不设宽限强杀；子进程正常收到协作标志后 Stage 回到 `pending` 并保留 `partial_state`。
- 子进程事件、Job 摘要、state 差分、等待记录与清理结果经 IPC 回传，父进程独占存储写入、事件与 CAS；
  未确认的信号留在邮箱，可在后续执行中再次交付。
- `Executor.shutdown(wait=True)` 先等待在途线程任务，再发送停止指令并回收全部子进程（`App.close` 在
  自建执行器时自动调用；外部传入的 `Executor` 由宿主负责 shutdown）。
- 需要强隔离或仍可能阻塞/泄漏的采集库建议放 process 入口 Stage 或 process 组；如果希望长流程不共享浏览器/代理会话，也应
  在子进程内创建并配合 `dispose` 清理。

### 执行器容量与 Stage 内并行

执行器是**固定大小**的 `ThreadPoolExecutor`，不会自动扩容。0.7 没有父子运行等待，因此不存在为等待方预留
线程的容量守卫；容量规则更直接：

- 每个活动 Stage 占用一个执行器线程；thread Stage 的并行后继组使用组自己的线程池（容量为组
  `max_workers`），不再从执行器线程池取分支线程；`Executor.max_workers` 决定同时执行的 Stage 任务上限。
- Stage 内的 Job `parallel(...)` 组拥有自己的池：thread 组使用组内线程池，process 组使用组内进程池，
  容量都是组的 `max_workers`（`None` 时等于该组待运行 Job 数，`max_workers=1` 时在 Stage 线程内串行；
  process 组 `max_workers=1` 仍为单进程池）。组结束后池销毁。
- `entry_executor="process"` 的入口 Stage 等待子进程时仍占用对应的执行器线程，其子进程数由
  `Executor.process_workers` 限制；并行 process 组不受 `Executor.process_workers` 限制。
- worker 线程数与执行器线程数相互独立：worker 只负责认领并触发一次 `resume`，真正的并行度由执行器、
  各 `parallel(...)` 组的 `max_workers`（各自建池）与入口进程池决定。

按并发需求显式配置执行器与 worker：

```python
from crawlflow import App, Executor

executor = Executor(max_workers=12)        # 真正跑 Stage 任务的线程池
service = App(
    store=store,
    flows=[flow],
    workers=4,                             # 指令轮询线程；可小于执行器线程数
    executor=executor,
)
```

## 资源清理与生命周期

- 三级作用域：`run`（Run 级）跨 `pause` / `waiting` **保留**（不释放、不重建），在 `succeeded` /
  `failed` / `cancelled` 或 `engine.close()` 时按 LIFO 执行 `dispose` / `on_cleanup`；`task`（Job 每次尝试）在
  尝试结束时强制清理；`app`（`App.resources`）跨 Run 共享，在 `App.close()` 排空执行器后清理。需要尽早释放的
  资源可作为 `task` 作用域资源获取（`ctx.acquire(..., scope="task")`）或使用业务 `try/finally`。
- process 后端：作用域属于子进程，正常结束、异常、暂停/等待挂起退出前执行清理；超时/强杀由操作系统回收进程，
  不保证清理回调执行。
- 清理失败继续执行其余清理项，只追加 `cleanup_failed` 事件（Run 作用域 `data={"key", "error"}`；Job 任务作用域
  另带 `"job"` 且 `stage` 为当前 Stage 名）并记日志，不覆盖原始错误、不改变 Run 终态；单次作用域只清理一次。
- 崩溃恢复后引擎重建，thread 资源会重新 `acquire`；内存中的 runtime 不持久化。`ResourceRef`/resolver 与持久化
  资源租约（同一存储内跨运行/进程独占）见 [资源与生命周期](resources.md)。
- 生命周期钩子同步执行（返回 awaitable 的钩子按异步 Job 的同一套规则运行）：Flow 钩子占用驱动线程，
  Stage / Job 钩子占用该 Stage 的任务线程；钩子内避免长时间阻塞。钩子异常始终严格：任一监听器抛错即停止
  该槽位并按该层失败/重试路径传播（`on_error` 自身异常除外，只记日志不覆盖原错误）。
- 事件订阅（`EventHooks.subscribe` / `App(on_event=...)`）默认隔离监听器异常：观察者失败只记日志，不改变
  引擎语义；`App(strict_events=True)` 才会抛出首个监听器错误（生产环境慎用）。

### 维护任务

长驻服务中的轻量周期维护（清理过期租约、刷新缓存、巡检指标）可通过 `App.add_maintenance` 交给 `App` 管理：

```python
app.add_maintenance(
    "sweep-leases",
    sweep_stale_leases,
    interval=30.0,
    run_immediately=True,
)
```

- 只能在 `App` 未打开时注册；`close()` 后再次 `open()` 会自动重启已注册任务。
- 每个任务独占一个守护线程，串行执行、不会重叠；回调接收 App 停止事件 `stop_event`，每次执行结束后等待
  `interval` 秒再执行下一次（`run_immediately=True` 先执行一次）。
- 任务异常只记录日志、不中断循环；但任务卡住会阻塞 `App.close()` 的等待并在超过 `timeout` 时使关闭失败，
  因此任务内应检查 `stop_event` 并避免长时间阻塞。需要多副本互斥或独立进程隔离的任务由部署层承担。

## 单机 vs 多进程

- `SQLiteStateStore` 支持**同一主机**多进程：WAL + `BEGIN IMMEDIATE` 事务，指令用 `claim_command`
  原子认领。配合 `command_lease` 可回收崩溃 worker 的指令。
- 运行租约（`run_leases` 表）保证同一 Run 同一时刻只有一个驱动者；冲突的控制面 `resume`/`retry`
  返回 409，直到对方停止或租约到期；引擎侧竞争同一 Run 时抛 `RunLockedError`。
- 跨主机需要自备共享存储实现 `StateStore` 接口；当前不提供。
- 协调器（`Coordinator`）是**进程内**的：限速/并发/互斥只在该进程的执行器内生效。多进程部署时，
  各进程各自计数，不保证全局限速。

同机多进程 worker 的最小装配（每个进程使用唯一 `worker_id`）：

```python
import threading

from crawlflow import SQLiteStateStore
from crawlflow.worker import run_worker

store = SQLiteStateStore(path="runs.db", command_lease=60.0)
engine = flow.build(store=store, run_lease=30.0)
stop = threading.Event()
thread = threading.Thread(
    target=run_worker,
    kwargs={
        "store": store,
        "worker_id": "worker-1",
        "runner": lambda command: engine.resume(run_id=command.run_id),
        "interval": 1.0,
        "stop": stop,
    },
    name="worker-1",
    daemon=True,
)
thread.start()
# 退出前：stop.set(); thread.join()
```

## 崩溃恢复

- 运行中进程崩溃后，`runs` 里的 `running` 记录仍然存在，但其运行租约不再续约。`App` 的调度/回收线程
  在租约过期后把这些运行重新入队；仍被存活进程驱动的运行不会被重复入队；带有 `pending` 指令（例如尚未到期的
  延迟重试）的运行不会被提前重新入队，而是等待对应指令到期/被 worker 认领。
- `run_lease=None` 关闭租约，此时回收依赖进程内状态，**仅限单进程**部署。
- 已认领但未完成的指令在 `command_lease` 到期后被重新认领；未设租约时需人工重置。
- Stage 中途崩溃不会提交其未完成的 `state`：已成功 Job 的摘要与 `partial_state` 随过程持久化，恢复时按
  Job 级续跑跳过已成功 Job；thread 后端随进程消失的内存 runtime 在恢复时按需重建。process 后端：process Job 组
  内的 Job 崩溃转成 `ProcessExecutionError` 并按普通 Job 失败/重试处理；process 入口 Stage 崩溃转成
  `ProcessExecutionError` 使 Stage 失败，由控制面 `retry` 重新运行；未确认的信号留在邮箱中可再次交付。
- 0.7 的 SQLite 表结构按新模型创建，**没有从旧版本数据库迁移的路径**：旧版表结构中的父子运行列与
  Stage 级尝试/重试列已移除，升级需换新库文件并重跑；`resource_leases` 表在打开旧 0.7 库时自动创建。

崩溃恢复依赖两个租约参数，长任务按实际耗时留足余量：

```python
service = App(
    store=SQLiteStateStore(
        path="runs.db",
        command_lease=60.0,     # 已认领指令的租约；崩溃后到期可被其他 worker 接管
    ),
    flows=[flow],
    workers=4,
    run_lease=30.0,             # 运行租约；到期后回收线程把 running 运行重新入队
)
```

## 异步 Job 与 gevent

同步与异步函数可以在同一个 Flow 中混用；引擎本身不依赖宿主 asyncio 事件循环。要点：

- 异步 Job（以及返回 awaitable 的钩子）在**调用线程**里用 `asyncio.new_event_loop()` 新建事件循环执行，
  结束后关闭；不会调度到宿主正在运行的事件循环上。Job 的 `timeout` 通过 `asyncio.wait_for` 生效，超时抛
  `StageTimeoutError`。
- 如果调用发生在已经运行中的 asyncio 事件循环里（例如直接在 `async def` 请求处理函数或 `asyncio.run`
  内驱动 `engine.run`/`engine.resume`），异步执行会被拒绝，该 Job 以 `CrawlflowError` 失败（错误信息提示
  `cannot execute async ... from inside a running asyncio loop`）。此时请改用同步 Job，或把引擎/`App` 放到
  不运行事件循环的 worker 线程/独立进程中执行（`App` 的 worker 是线程，不跑 asyncio 循环）。
- 同步 Job 的超时由辅助线程计时，超时抛 `StageTimeoutError` 但不会强杀线程；需要硬隔离/强杀时使用 process
  后端（见上文“进程执行后端契约”）。
- **gevent 说明**：0.7 移除了 gevent 自动检测，也不再为异步执行提供 gevent 分支（gevent 已从开发依赖移除）。
  异步 Job **不会**被自动适配到 gevent monkey-patching；在 gevent 进程中使用时，要么避免对异步 Job 使用
  gevent/monkey-patch，要么把 Flow 放到未受 patch 事件循环影响的独立进程/线程中运行。0.7 不承诺 gevent 兼容。

## 安全

HTTP 控制面默认不带鉴权，且可以改写运行状态；所有 Stage 与 `state` 都对控制面可见（可用
`App.api_router(auth=...)` 注入鉴权依赖）。部署时：

- 只绑定回环地址，或置于反向代理/网关之后做认证与授权。
- `PATCH /api/v1/runs/{id}/state` 允许写入任意 `state`，等同数据注入权限——按需暴露、审计事件。
- 用网关鉴权或 `api_router(auth=...)`、裁减挂载的路由，或保持控制台默认关闭 / 用 `ui_prefix=None` 关闭内置控制台；控制面没有按 Stage 收窄暴露范围的参数。
- `run_id` 由调用方提供时，应在上层做命名空间隔离，避免跨租户枚举。
- 不要依赖控制面做多租户隔离；在网关层完成租户与路由。

最小回环部署示例：

```python
import uvicorn

# api 来自上文「推荐装配」；仅监听回环，由同机反向代理负责 TLS 与认证
uvicorn.run(api, host="127.0.0.1", port=8000)
```

## 资源与运维

- 事件增长无上限，除非设置 `SQLiteStateStore(max_events_per_run=N)`；长期运行建议设置。
- SQLite 文件随事件与快照增长，配合 WAL 需监控 `-wal`/`-shm` 文件大小。
- `store.runs(limit=...)` 与控制面 `limit` 上限为 1000，避免一次拉取过多。
- 日志走 `logging`，命名空间 `crawlflow.*`（如 `crawlflow.app`、`crawlflow.engine`）；`App(log_context=True)`
  可为 root handlers 安装日志上下文过滤器。

长期运行时建议限制事件保留量并放宽 SQLite 等待：

```python
from crawlflow import SQLiteStateStore

store = SQLiteStateStore(
    path="runs.db",
    max_events_per_run=100_000,   # 仅保留每个 Run 最近 N 条事件
    busy_timeout=10.0,            # 高频写入时等待锁的超时（秒）
)
```
