# crawlflow

可嵌入的**事件流编排基座**：一条 Flow 从入口 Stage 出发，按各 Stage 的 `next_stages` 计划展开后继（元组串行、`parallel(...)` 并行），所有 Stage 共享一个双区 `Context`（可持久化的 `state` 与不可序列化的 `runtime`）。每个 Stage 是一份有序的 **Job 计划**：串行 Job 顺序执行，`parallel(...)` 分组并发（受 `max_workers` 上限约束）。运行状态写入可插拔的 `StateStore`，因此一次运行可以被**暂停、注入状态、恢复**，被**限速/限并发**，也可以持久化挂起等待外部信号。

四层职责边界清晰：`App` 管理所有 Flow、worker、控制面与内置 UI；`Flow` 管理 Stage 计划树；`Stage` 管理多个 Job 的调度；`Job` 承载真实执行逻辑。采集/抓取是它的第一个目标场景（迁移 `scf-crawl-server1` 的税局流程），但内核本身与业务无关：任何“有次序、可并发、能被 API 控制、可续跑”的执行流都适用。

0.7 起保留 thread/process 双执行后端（Stage / Job 两级）、Run 级资源清理、持久化 wait/signal 邮箱、自定义事件与日志上下文、标签/优先级与准入控制、延迟指令与非阻塞退避重试；同时移除 DAG/环回、子 Run、`visible_stages` 与 gevent 自动适配，让模型收敛为“元组串行 + `parallel(...)` 并行”的 Stage 计划。

## 特性

- **Stage 计划树**：`Flow(name=..., entry=...)` 从入口 Stage 出发；`next_stages` 写成值计划，元组按声明顺序串行、`parallel(...)` 组并行，并发上限写在组自身（`parallel(a, b, max_workers=2)`；`None` 表示同时启动组内全部后继，`1` 退化为声明顺序），每个 Stage 的后续计划继续展开。同一 Flow 内 Stage 唯一、不能成环或重复；任一 Stage 失败后不再启动新 Stage，在飞兄弟跑完后 Run 判 `failed`。构建期静态校验重复 Stage 名、环、空并行组、非法配置、Job 计划与钩子签名。
- **Stage = Job 计划**：`jobs=(job_a, job_b)` 顺序执行；`parallel(job_a, job_b, max_workers=...)` 分组并发，同一 `max_workers` 语义（默认 `None` 同时启动全部 Job）。`@stage` 等价于单 Job 的 Stage。
- **Job 执行与失败语义**：`Job` / `@job` 独立设置 `timeout`、`retry=RetryPolicy(max_attempts, backoff)`、`hooks`、`executor` 与 `on_error="abort" | "skip"`。`abort`（默认）表示当前并行组跑完后不再启动后续组、Stage 失败、Run 失败；`skip` 表示仅记录该 Job 失败，后续 Job 与 Stage 继续执行。Job 可自由混排普通函数与 `async def`。
- **Job 级续跑**：Stage 工作副本与每个 Job 的摘要随快照落盘。恢复或重试失败 Stage 时跳过已成功 Job 并从 `partial_state` 继续；控制面 `retry?mode=all` 强制清空工作副本、整段重跑。
- **类内 Job 与生命周期钩子**：`@job` 可直接写在 `Stage` 子类体内，第一个参数为 `self` 的方法在实例化时绑定到实例，每个 Stage 实例持有独立副本。Flow / Stage / Job 各有 `Hooks`（`on_start` / `on_end` / `on_error`），每槽支持多监听器与运行期增删；`on_start` / `on_end` 属于执行链，钩子写入随结果提交，异常严格按该层失败/重试传播，`on_error` 仅在最终失败/中断时触发一次。`Flow` 构建后仅冻结 Stage 属性。
- **协调（限速/限并发/互斥）**：`Policy(min_interval, max_concurrency, exclusive)` 挂在 Flow 或 Stage 上，`key` 为模板（可用 `{run_id}` / `{stage}` / `{flow}` 与 state 键）。协调器在**进程内**生效，多进程部署仍需宿主侧分布式锁。
- **thread / process 双执行后端**：`Stage(executor="process")` 让整次 Stage 在 spawn 子进程执行，thread Stage 内可对单个 `Job(executor="process")` 做进程隔离；`Executor(process_workers=..., max_tasks_per_child=..., cancel_grace=...)` 管理可回收进程池。超时强杀转 `StageTimeoutError`，取消宽限后强杀转 `RunInterrupted`，崩溃转 `ProcessExecutionError`；process 内 runtime 局部，`ctx.runtime`、钩子与业务函数须为可导入顶层定义（构建期校验），不支持嵌套进程。
- **wait / signal**：`ctx.wait(name, timeout=...)` 挂起 Run 进入 `waiting` 并释放 worker/准入槽位；`control.signal(run_id, name, payload)` 写入持久化邮箱（支持早到缓存、同名 FIFO、超时 `WaitTimeoutError`、至少一次交付）。Job、Stage 钩子以及 thread/process 后端均可使用。
- **资源清理**：`ctx.acquire(key, factory, dispose=...)` 与 `ctx.on_cleanup(fn)` 登记到当前执行作用域，LIFO 执行；thread 作用域跨 `paused`/`waiting` 保留、在 `succeeded`/`failed`/`cancelled` 或 `engine.close()` 时清理，process 作用域在子进程结束/挂起退出前清理；清理失败只记 `cleanup_failed`，不覆盖原始错误。
- **调度与准入**：`App(..., max_active_runs=, label_limits=)` 通过 `queued` 状态按优先级降序、创建时间升序准入；`App.start(..., labels=, priority=, delay=)` 支持标签、优先级与延迟启动；`RetryPolicy.backoff > 0` 在 App 驱动下非阻塞排队重试（Run 转 `queued`，不占 worker）。
- **可观测性**：`ctx.emit(name, data)` 追加 `custom` 事件；`EventHooks.subscribe(name, listener)` 按内置或自定义事件名订阅；`crawlflow.log_context` 将 `run_id/stage/job/attempt` 传播到线程、Job、async 与 process 子进程，`App(log_context=True)` 可为 root handlers 安装 `LogContextFilter`。
- **干预级控制**：`ControlPlane` 提供 `pause` / `resume` / `cancel` / `retry` / `inject` / `signal` / `runs(labels=...)` / `events` 等操作；FastAPI 适配器把它们映射为 HTTP 端点，`App.router()` 额外提供 `GET /flows`、`POST /runs` 与内置控制台。暂停/取消是协作式的：Stage 在 `ctx.checkpoint()` 处或 Job/Stage 边界响应；所有 Stage 对控制面可见。
- **状态注入**：`inject` 可改任意 `state` 键，支持 `expected_version` 版本守卫（冲突 409），每次注入追加 `state_injected` 事件。
- **事件流**：每个运行一条单调递增 `seq` 的时间线，用游标拉取（`events(after_seq=, limit=)` / `GET /runs/{id}/events`）；Job 的开始/重试/完成/失败都有事件。`EventHooks` 在进程内同步订阅，既可按事件名（内置名或 `ctx.emit` 自定义名）也可监听全部事件；监听器异常默认隔离（`strict=True` 才传播）。**不内置 SSE/WebSocket**。
- **内置最小控制台**：`App.router()` 自动在 `GET /ui` 挂载单文件控制台（无构建工具与外部资源）：运行列表与状态过滤、Stage/Job 进度与异常、state 与事件时间线，以及重试（可选 `unfinished`/`all`）、暂停/恢复/取消、发送 signal；与控制面同样无鉴权。
- **持久化与续跑**：`InMemoryStateStore` 与 `SQLiteStateStore`（WAL，可跨进程）；快照 + 全量事件时间线 + CAS 版本号 + 指令队列 + 持久化信号邮箱；Run 带 `labels`/`priority`/`waits`。运行租约保证同一 Run 只有一个驱动者，`App` 的调度/回收线程持续回收租约已过期的无主运行、推进准入与等待超时。
- **双栈执行**：普通函数与 `async def` 可混排（Stage 与 Job 均可），引擎自动识别；async 在调用线程内以 asyncio 事件循环执行，不支持在已运行事件循环内重入，也不再自动适配 gevent monkey-patch 环境。
- **零核心依赖**：内核仅用标准库；FastAPI 为可选 extra。

## 安装

```bash
pip install -e ".[fastapi]"   # HTTP 控制面；开发用 [dev]
```

## 快速开始

### 单次脚本：`Flow` + `Engine`

```python
from crawlflow import Flow, Hooks, RetryPolicy, SQLiteStateStore, Stage, job, parallel


class Collect(Stage[dict]):
    name = "collect"

    @job(name="session", timeout=600, retry=RetryPolicy(max_attempts=2, backoff=3.0))
    def session(self, ctx) -> None:
        session = ctx.acquire("session", open_session)
        ctx.state["cookies"] = fetch_cookies(session)

    jobs = (session,)


class Parse(Stage[dict]):
    name = "parse"

    @job(name="rows")
    def rows(self, ctx) -> None:
        ctx.state["rows"] = parse(ctx.state["cookies"])

    jobs = (rows,)


class Upload(Stage[dict]):
    name = "upload"
    hooks = Hooks()

    @hooks.on_error
    def report(self, ctx, error: BaseException) -> None:
        print(f"{self.name}/{ctx.job} failed: {error}")

    @job(name="upload_a", timeout=60)
    def upload_a(self, ctx) -> None:
        upload(ctx.state["cookies"], bucket="a")

    @job(name="upload_b", timeout=60, on_error="skip")   # 失败只记录
    def upload_b(self, ctx) -> None:
        upload(ctx.state["cookies"], bucket="b")

    jobs = parallel(upload_a, upload_b, max_workers=2)


collect, parse, upload = Collect(), Parse(), Upload()
collect.next_stages = (parse,)      # 值计划：元组按顺序串行
parse.next_stages = (upload,)
flow = Flow(name="demo", entry=collect)
store = SQLiteStateStore(path="runs.db")
engine = flow.build(store=store)
try:
    snapshot = engine.run(run_id="task-1", initial_state={"task_id": "task-1"})
finally:
    engine.close()
assert snapshot.status.value == "succeeded"
```

`Collect -> Parse -> Upload` 沿 `next_stages` 计划执行；`Upload` 内的 `parallel(..., max_workers=2)` 让两个 Job 并行，`upload_b` 失败会被记录在 Job 摘要中而不拖垮 Stage。`Upload` 的 `hooks` 演示了类内钩子：`report` 的 `self` 在实例化时绑定。后继 Stage 若在类体内直接引用，需先定义，或用 `parallel(...)` 组/实例属性在构建后赋值。

### 常驻服务：`App`

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from crawlflow import App, SQLiteStateStore

store = SQLiteStateStore(path="runs.db", command_lease=60.0)
service = App(store=store, flows=[flow], workers=4, poll_interval=0.2)


@asynccontextmanager
async def lifespan(_: FastAPI):
    service.open()     # 启动 worker 与回收线程，持续回收无主 running 运行
    try:
        yield
    finally:
        service.close()


app = FastAPI(lifespan=lifespan)
app.include_router(service.router(prefix="/runs"))

# 之后：
#   GET  /ui              内置最小控制台（观察进度/异常，重试/暂停/恢复/取消/信号）
#   POST /runs            {"flow": "demo", "run_id": "t2", "labels": {"tenant": "a"}, "priority": 5}  -> 202
#   POST /runs/t2/pause   -> 202
#   PATCH /runs/t2/state  {"state": {"cookies": {...}}, "expected_version": 3}
#   POST /runs/t2/signals/approve  {"payload": {"ok": true}}  -> 202
#   GET  /runs?label=tenant:a
```

### 0.7 能力速览：process、wait/signal、清理

```python
import os

from crawlflow import App, Flow, Job, SQLiteStateStore, Stage


def wait_approval(ctx):
    ctx.state["approval"] = ctx.wait("approve", timeout=600)


def isolated_collect(ctx):
    ctx.emit("collect.done", {"pid": os.getpid()})
    ctx.acquire(
        "handle",
        lambda: open(os.devnull, "w"),
        dispose=lambda handle: handle.close(),
    )
    ctx.state["worker_pid"] = os.getpid()


# process Stage/Job 与钩子必须可按模块路径导入还原的顶层定义。
wait_stage = Stage(
    name="wait",
    jobs=(Job(wait_approval, name="approve"),),
)
collect_stage = Stage(
    name="collect",
    jobs=(Job(isolated_collect, name="collect"),),
    executor="process",
)
wait_stage.next_stages = (collect_stage,)
flow = Flow(name="approval_demo", entry=wait_stage)

service = App(
    store=SQLiteStateStore("runs.db"),
    flows=[flow],
    workers=4,
    max_active_runs=8,
    label_limits={"tenant:tax": 2},
    log_context=True,
)
service.open()
try:
    service.start(
        flow="approval_demo",
        run_id="t1",
        labels={"tenant": "tax", "kind": "invoice"},
        priority=5,
        delay=0.0,
    )
    # 运行进入 waiting 后由外部接口或脚本确认：
    service.control.signal(run_id="t1", name="approve", payload={"by": "ops"})
finally:
    service.close()
```

`isolated_collect` 在子进程执行（`worker_pid != os.getpid()`），其 runtime 清理在子进程结束前执行；`wait_approval` 挂起期间不占 worker/准入槽位。控制面通过 `GET /runs?label=tenant:tax` 查询租户任务，通过 `POST /runs/t1/signals/approve` 投递信号。

## 控制面

`App.router()` 在控制面之上额外挂 `GET /flows`、`POST /runs` 与内置控制台 `GET /ui`（`ui_prefix=None` 可关闭）：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/flows` | 已注册 Flow 列表 |
| GET | `/runs?status=&label=key:value&limit=` | 运行摘要列表；`label` 可重复，全部精确匹配 |
| GET | `/runs/{id}` | 摘要 + `state` + 节点快照（含 Job 摘要）+ `version` + `labels` + `priority` + `waits` |
| GET | `/runs/{id}/stages` | 节点快照（含 Job 摘要） |
| GET | `/runs/{id}/events?after_seq=&limit=` | 事件游标拉取 |
| POST | `/runs` | 启动（`{flow, run_id?, state?, labels?, priority?, delay?}`，202） |
| POST | `/runs/{id}/signals/{name}` | 投递信号（body `{"payload": ...}`，202；终态 409，不可序列化 400） |
| POST | `/runs/{id}/pause` | 暂停（202） |
| POST | `/runs/{id}/resume` | 恢复暂停/取消的运行（202） |
| POST | `/runs/{id}/cancel` | 取消（202） |
| POST | `/runs/{id}/stages/{stage}/retry?mode=` | 仅重置失败 Stage 自身（不追踪下游）并重新入队（202）；`mode=unfinished`（默认）跳过已成功 Job，`mode=all` 整段重跑 |
| PATCH | `/runs/{id}/state` | 注入 `state`，带 `expected_version` 时冲突返回 409 |

错误映射：参数非法、非法 `label` 格式或注入/signal 负载不可序列化 400，运行/Stage 不存在 404，状态不允许该操作（含对终态 Run signal）、版本不符、`run_id` 重复，或该 Run 仍被其他驱动者持有 409。

不引入 `App` 时可自行组装（控制台可单独挂载）：

```python
from crawlflow import ControlPlane
from crawlflow.control.fastapi import build_router, build_ui_router

app.include_router(build_router(control=ControlPlane(store=store), prefix="/runs"))
app.include_router(build_ui_router(prefix="/ui", api_prefix="/runs"))
```

## 目录与职责

| 模块 | 职责 |
| --- | --- |
| `Flow` / `Stage` / `Job` / `Context` | 定义与执行契约 |
| `Hooks` | Flow / Stage / Job 生命周期回调 |
| `Engine` | 调度单个 Flow 的运行：Stage 计划推进、Job 计划、Job 重试、暂停/取消、wait/signal、续跑 |
| `Executor` | 共享固定线程池、可控 spawn 进程池 + 进程内 `Coordinator` |
| `App` | 装配存储、注册表、执行器、worker 与调度线程（准入/延迟/等待超时/回收） |
| `ControlPlane` | 查询与干预（暂停/恢复/取消/重试/注入/信号/标签查询） |
| `StateStore` | 快照 + 事件 + 指令队列 + 运行租约 + 信号邮箱 |
| `EventHooks` | 存储包装器，进程内事件订阅（总量或按事件名） |
| `process_backend` | spawn 进程池、子进程执行与 IPC 协议 |
| `log_context` | `run_id/stage/job/attempt` 日志上下文与 `LogContextFilter` |
| `control/ui.html` | 内置最小控制台单页（FastAPI 适配器在 `/ui` 提供） |

## 示例

`tests/test_acceptance.py` 是一条端到端仿真：Stage 计划 + Stage 内并行 Job 组 + 跨 Stage 限速 + 暂停→注入→恢复 + 事件游标拉取；另一条验收场景覆盖 process Stage、wait/signal、资源清理、标签/优先级与延迟启动，可直接作为用法参考。

```bash
./.venv/Scripts/python.exe -m pytest tests/test_acceptance.py -q
```

## 非目标

调度中心、完整前端工程、鉴权、分布式执行、Redis 后端、跨进程协调。内置持久化只有内存与 SQLite（单机多进程）。协调器只在单进程内有效；控制面与内置控制台均无鉴权，须置于网关之后。Flow 版本化/热部署多版本共存、通知 outbox/Webhook、Artifact 存储、跨 Run 资源租约仍由宿主/部署层承担；process 后端要求定义可导入、runtime 局部且不支持嵌套进程；async Job 不做 gevent monkey-patch 自动适配。

## 文档

文档站使用 MkDocs Material（`mkdocs serve` / `mkdocs build --strict`）：

- [文档首页](docs/index.md)
- [安装](docs/getting-started/install.md) → [第一个流程](docs/getting-started/quickstart.md)
- [Stage 契约](docs/guides/stages.md)
- [状态存储](docs/guides/state-stores.md)
- [控制面与重试](docs/guides/control-plane.md)
- [部署与安全](docs/guides/deployment.md)
- [迁移备查](docs/guides/migration-notes.md)
- [设计与内部](docs/design/index.md)

## 环境要求

Python >= 3.10。
