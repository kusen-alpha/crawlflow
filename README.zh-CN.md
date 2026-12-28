[English](README.md) | 简体中文

# crawlflow

可嵌入的**事件流编排基座**：一条 Flow 从入口 Stage 出发，按各 Stage 的 `next_stages` 计划展开后继（元组串行、`parallel(...)` 并行），所有 Stage 共享一个双区 `Context`（可持久化的 `state` 与不可序列化的 `runtime`）。每个 Stage 是一份有序的 **Job 计划**：串行 Job 顺序执行，`parallel(...)` 分组并发（受 `max_workers` 上限约束）。运行状态写入可插拔的 `StateStore`，因此一次运行可以被**暂停、注入状态、恢复**，被**限速/限并发**，也可以持久化挂起等待外部信号。

四层职责边界清晰：`App` 管理所有 Flow、worker、控制面与内置 UI；`Flow` 管理 Stage 计划树；`Stage` 管理多个 Job 的调度；`Job` 承载真实执行逻辑。采集/抓取是它的第一个目标场景（迁移 `scf-crawl-server1` 的税局流程），但内核本身与业务无关：任何“有次序、可并发、能被 API 控制、可续跑”的执行流都适用。

0.7 起保留 thread/process 双执行后端（Flow 入口 Stage 与 `parallel` 组两级），三级资源作用域与资源清理、可序列化 `ResourceRef` + resolver 与持久化资源租约、生命周期钩子、持久化 wait/signal 邮箱、自定义事件与日志上下文、标签/优先级与准入控制、延迟指令与非阻塞退避重试，以及 `App` 关闭收口与单进程维护任务运行器；同时移除 DAG/环回、子 Run、`visible_stages` 与 gevent 自动适配，让模型收敛为“元组串行 + `parallel(...)` 并行”的 Stage 计划。

## 特性

- **Stage 计划树**：`Flow(name=..., entry=...)` 从入口 Stage 出发；`next_stages` 写成值计划，元组按声明顺序串行、`parallel(...)` 组在组自己的线程池或进程池中并行（`parallel(a, b, max_workers=2, executor=...)`；`max_workers` 是组池容量，`None` 时等于待运行条目数，`1` 退化为声明顺序；`executor` 省略时默认 `thread`），每个 Stage 的后续计划继续展开。`Flow(entry_executor="process")` 可把入口 Stage 整次执行放入 spawn 子进程（只作用于入口 Stage，不继承给后继）。同一 Flow 内 Stage 唯一、不能成环或重复；任一 Stage 失败后不再启动新 Stage，在飞兄弟跑完后 Run 判 `failed`。构建期静态校验重复 Stage 名、环、空并行组、非法配置、嵌套 process、process 定义可还原性、Job 计划与钩子签名。
- **Stage = Job 计划**：推荐继承 `Stage` 并用类属性 `name` / `jobs` / `next_stages` 与 `@job` 方法声明；`jobs=(job_a, job_b)` 顺序执行，`parallel(job_a, job_b, max_workers=..., executor=...)` 分组并发（组拥有自己的线程池或进程池，`max_workers` 即池容量，`None` 时等于待运行 Job 数，`executor` 默认 `thread`）。Stage 入口与后继只接受 `Stage` 实例或子类，普通函数/可调用对象不再隐式转换为 Stage；`Stage(jobs=...)` 与 `@job` 保留用于组合与动态拼装。
- **Job 执行与失败语义**：`Job` / `@job` 独立设置 `timeout`、`retry=RetryPolicy(max_attempts, backoff)`、`hooks` 与 `on_error="abort" | "skip"`。`abort`（默认）表示当前并行组跑完后不再启动后续组、Stage 失败、Run 失败；`skip` 表示仅记录该 Job 失败，后续 Job 与 Stage 继续执行。Job 可自由混排普通函数与 `async def`。
- **Job 级续跑**：Stage 工作副本与每个 Job 的摘要随快照落盘。恢复或重试失败 Stage 时跳过已成功 Job 并从 `partial_state` 继续；控制面 `retry?mode=all` 强制清空工作副本、整段重跑。
- **类内 Job 与生命周期钩子**：`@job` 可直接写在 `Stage` 子类体内，第一个参数为 `self` 的方法在实例化时绑定到实例，每个 Stage 实例持有独立副本。Flow / Stage / Job 各有 `Hooks`（`on_start` / `on_end` / `on_error`），每槽支持多监听器与运行期增删；`on_start` / `on_end` 属于执行链，钩子写入随结果提交，异常严格按该层失败/重试传播，`on_error` 仅在最终失败/中断时触发一次。`Flow` 构建后仅冻结 Stage 属性。
- **协调（限速/限并发/互斥）**：`Policy(min_interval, max_concurrency, exclusive)` 挂在 Flow 或 Stage 上，`key` 为模板（可用 `{run_id}` / `{stage}` / `{flow}` 与 state 键）。协调器在**进程内**生效，多进程部署仍需宿主侧分布式锁。
- **thread / process 双执行后端**：执行方式只在两处声明——`Flow(entry_executor="process")` 让入口 Stage 的整次尝试在 spawn 子进程执行（只作用于入口 Stage，不自动继承到后续 Stage，使用 `Executor(process_workers=...)` 全局进程池），以及 `parallel(..., executor="process"|"thread", max_workers=N)` 让组拥有自己的线程池或进程池（容量 `N`，`executor` 默认 `thread`；Job 组在子进程跑 Job，Stage 组在组进程池跑后续 Stage）；未分组步骤在默认线程执行。`Stage` / `Job` 自身不再接受 `executor` 配置。超时强杀转 `StageTimeoutError`，取消宽限后强杀转 `RunInterrupted`，崩溃转 `ProcessExecutionError`；process 内 runtime 局部，process 入口 Stage 与 process Job 组的函数/钩子须为可导入顶层定义（构建期校验），process 环境内禁止再嵌套 process 组（构建期 `FlowConfigError`）；`Executor(max_tasks_per_child=..., cancel_grace=...)` 同样作用于组进程池。
- **wait / signal**：`ctx.wait(name, timeout=...)` 挂起 Run 进入 `waiting` 并释放 worker/准入槽位；`control.signal_receipt(run_id, name, payload)` 写入持久化邮箱（支持早到缓存、同名 FIFO、超时 `WaitTimeoutError`、至少一次交付）。Job、Stage 钩子以及 thread/process 后端均可使用。
- **资源清理与作用域**：`ctx.acquire(key, factory, dispose=..., scope=...)` 支持 `run` / `task` / `app` 三级作用域，`ctx.on_cleanup(fn)` 登记清理；`task` 作用域在 Job 每次尝试结束时强制清理，`app` 作用域（`App.resources`）跨 Run 共享并在 `App.close()` 排空执行器后释放。LIFO 执行，清理失败只记 `cleanup_failed`，不覆盖原始错误。
- **ResourceRef 与持久租约**：`ResourceRef` 可序列化落盘，`register_resolver` 注册重建/身份校验/释放回调，`ctx.resolve(ref, scope=, lease=)` 在作用域内解析并可选申请同存储持久租约（`LeaseKeeper` 后台续租，冲突抛 `ResourceLeaseError`，校验失败抛 `ResourceStaleError`）。
- **App 生命周期与维护任务**：`App.close(timeout=)` 按序取消活跃 Run → 等待线程（超时拒绝释放并可重试）→ 排空执行器 → 关闭注册表与 App 作用域；`App.add_maintenance(name, fn, *, interval, run_immediately=False)` 提供异常隔离的单进程周期任务运行器。
- **调度与准入**：`App(..., max_active_runs=, label_limits=)` 通过 `queued` 状态按优先级降序、创建时间升序准入；`App.start(..., labels=, priority=, delay=)` 支持标签、优先级与延迟启动；`RetryPolicy.backoff > 0` 在 App 驱动下非阻塞排队重试（Run 转 `queued`，不占 worker）。
- **可观测性**：`ctx.emit(name, data)` 追加 `custom` 事件；`EventHooks.subscribe(name, listener)` 按内置或自定义事件名订阅；`crawlflow.log_context` 将 `run_id/stage/job/attempt` 传播到线程、Job、async 与 process 子进程，`App(log_context=True)` 可为 root handlers 安装 `LogContextFilter`。
- **干预级控制**：`ControlPlane` 提供 `pause` / `resume` / `cancel` / `retry` / `inject` / `signal_receipt` / `runs_page` / `events_page` 等操作；`App.api_router()` 把它们映射为标准 REST `/api/v1` 端点与可选内置控制台。暂停/取消是协作式的：Stage 在 `ctx.checkpoint()` 处或 Job/Stage 边界响应；所有 Stage 对控制面可见。
- **面向外部平台的标准 REST API**：`App.api_router(prefix="/api/v1", auth=..., ui=...)` 提供版本化资源接口（`/health`、`/flows`、`/runs`、`/runs/{id}/stages|events|commands|signals`、`/events`），带 Pydantic 响应模型与 OpenAPI 契约、统一错误信封（`{"error": {"code", "message", "details"}}`）、服务端筛选与键集游标分页、ETag/`If-Match` 并发控制、`Idempotency-Key`/`signal_id` 信号幂等、终态运行清理、可选鉴权依赖、单运行/全局 SSE 事件流，以及可选的 v1 控制台挂载（`ui=True`）。
- **状态注入**：`inject` 可改任意 `state` 键，支持 `expected_version` 版本守卫（冲突 409），每次注入追加 `state_injected` 事件。
- **事件流**：每个运行一条单调递增 `seq` 的时间线，用游标拉取（`events_page(after_seq=, limit=)` / `GET /api/v1/runs/{id}/events`）；Job 的开始/重试/完成/失败都有事件。标准 REST 入口额外提供跨运行事件列表与单运行/全局 SSE 流；`EventHooks` 在进程内同步订阅，既可按事件名（内置名或 `ctx.emit` 自定义名）也可监听全部事件；监听器异常默认隔离（`strict=True` 才传播）。
- **内置单文件控制台**：`App(ui=True)` 或 `App.api_router(ui=True)` 显式开启后在 `GET /ui` 挂载（默认关闭；无构建工具与外部资源），页面只调用 `/api/v1` 并复用 `auth` 依赖：左侧导航（一级菜单：Flow 管理、运行记录）与 hash 路由深链；运行记录支持 KPI 概览、搜索类型/状态/Flow 筛选与排序；Flow 管理页展示 Stage/Job 两级流程拓扑（串行顺序、并行组与 thread/process 执行后端）与最近运行概况，并支持发起运行；运行详情页依次展示元信息、运行控制、等待信号、单张 Stage/Job 嵌套 SVG 运行图（实时状态、串行/并行组与执行后端，点击节点查看侧栏详情与控制）、Stage/Job 时间线、state 高亮查看与注入以及事件时间线；暂停/恢复/取消（二次确认）与失败 Stage 重试均可用；自动刷新周期可选 1s/2s/5s/暂停；支持明暗主题切换、键盘可达（弹窗焦点陷阱、图节点键盘选择）与移动端卡片式列表。未配置 `auth` 时需由宿主保护。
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

`Collect -> Parse -> Upload` 沿 `next_stages` 计划执行；`Upload` 内的 `parallel(..., max_workers=2)` 让两个 Job 并行，`upload_b` 失败会被记录在 Job 摘要中而不影响 Stage 成功。`Upload` 的 `hooks` 演示了类内钩子：`report` 的 `self` 在实例化时绑定。后继 Stage 若在类体内直接引用，需先定义，或用 `parallel(...)` 组/实例属性在构建后赋值；示例中的 `open_session`、`fetch_cookies`、`parse`、`upload` 为业务占位函数。

### 常驻服务：`App`

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from crawlflow import App, SQLiteStateStore

store = SQLiteStateStore(path="runs.db", command_lease=60.0)
service = App(store=store, flows=[flow], workers=4, poll_interval=0.2, ui=True)


@asynccontextmanager
async def lifespan(_: FastAPI):
    service.open()     # 启动 worker 与回收线程，持续回收无主 running 运行
    try:
        yield
    finally:
        service.close()


app = FastAPI(lifespan=lifespan)
app.include_router(service.api_router(prefix="/api/v1", ui=True))

# 之后：
#   GET  /ui                 内置控制台（调用 /api/v1；运行/流程/运行图）
#   GET  /api/v1/flows       Flow 列表；GET /api/v1/flows/{flow} 返回计划
#   POST /api/v1/runs        {"flow": "demo", "run_id": "t2", "labels": {"tenant": "a"}, "priority": 5}  -> 202
#   POST /api/v1/runs/t2/pause   -> 202
#   PATCH /api/v1/runs/t2/state  {"state": {"cookies": {...}}, "expected_version": 3}
#   POST /api/v1/runs/t2/signals/approve  {"payload": {"ok": true}}  -> 202
#   GET  /api/v1/runs?label=tenant:a
```

### 0.7 能力速览：process、wait/signal、清理

```python
import os

from crawlflow import App, Flow, Job, SQLiteStateStore, Stage, parallel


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


# process 组内的 Job 与钩子必须可按模块路径导入还原的顶层定义。
wait_stage = Stage(
    name="wait",
    jobs=(Job(wait_approval, name="approve"),),
)
collect_stage = Stage(
    name="collect",
    jobs=(Job(isolated_collect, name="collect"),),
)
wait_stage.next_stages = parallel(collect_stage, executor="process", max_workers=1)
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
    service.control.signal_receipt(run_id="t1", name="approve", payload={"by": "ops"})
finally:
    service.close()
```

`isolated_collect` 在子进程执行（`worker_pid != os.getpid()`），其 runtime 清理在子进程结束前执行；`wait_approval` 挂起期间不占 worker/准入槽位。控制面通过 `GET /api/v1/runs?label=tenant:tax` 查询租户任务，通过 `POST /api/v1/runs/t1/signals/approve` 投递信号。

## 控制面

HTTP 控制面统一由 `App.api_router(prefix="/api/v1", auth=None, ui=None, ui_prefix="/ui")` 提供标准版本化 REST API
与可选单文件控制台（`ui=True` 或 `App(ui=True)` 继承开启；`ui_prefix=None` / `ui=False` 关闭，控制台页面只调用
`/api/v1`）：

- `auth` 为可选 FastAPI 依赖，应用于除 `GET /health` 外的路由（启用 `ui` 时 `/ui` 同受保护）。
- 主要端点：`GET /api/v1/health`；`GET /api/v1/flows`、`GET /api/v1/flows/{flow}`；
  `POST/GET /api/v1/runs`、`GET/DELETE /api/v1/runs/{id}`；
  `POST /api/v1/runs/{id}/pause|resume|cancel`、`POST /api/v1/runs/{id}/stages/{stage}/retry`、
  `PATCH /api/v1/runs/{id}/state`；`GET /api/v1/runs/{id}/stages|events|commands`、
  `GET /api/v1/runs/{id}/events/stream`、`POST /api/v1/runs/{id}/signals/{name}`；
  `GET /api/v1/events` 与 `GET /api/v1/events/stream`。
- 响应带 Pydantic 模型与 OpenAPI schema、统一错误信封、服务端筛选与键集游标分页、ETag/`If-Match` 并发控制、
  `Idempotency-Key`/`signal_id` 信号幂等、终态运行清理与单运行/全局 SSE 事件流。
- OpenAPI 由宿主 FastAPI 生成（`/openapi.json`、`/docs`）；`install_error_handlers(api)` 可把宿主级
  404/405/校验/500 归一为同一错误信封。

```python
api.include_router(service.api_router(prefix="/api/v1", auth=require_token, ui=True))
```

完整端点、错误契约与 curl 示例见 `docs/guides/control-plane.md` 的“标准 REST API”一节。

## 目录与职责

| 模块 | 职责 |
| --- | --- |
| `Flow` / `Stage` / `Job` / `Context` | 定义与执行契约 |
| `Hooks` | Flow / Stage / Job 生命周期回调 |
| `ResourceScope` / `ResourceRef` / resolver | 三级资源作用域、可序列化句柄与重建/校验/释放协议 |
| `Engine` | 调度单个 Flow 的运行：Stage 计划推进、Job 计划、Job 重试、暂停/取消、wait/signal、续跑、资源作用域 |
| `Executor` | 共享固定线程池、可控 spawn 进程池 + 进程内 `Coordinator` |
| `App` | 装配存储、注册表、执行器、worker、调度与维护任务线程（准入/延迟/等待超时/回收/关闭收口） |
| `ControlPlane` | 查询与干预（暂停/恢复/取消/重试/注入/信号/标签查询） |
| `StateStore` | 快照 + 事件 + 指令队列 + 运行租约 + 信号邮箱 + 资源租约 |
| `EventHooks` | 存储包装器，进程内事件订阅（总量或按事件名） |
| `process_backend` | spawn 进程池、子进程执行与 IPC 协议 |
| `log_context` | `run_id/stage/job/attempt` 日志上下文与 `LogContextFilter` |
| `control/ui.html` | 内置控制台单页（默认关闭；`App.api_router(ui=True)` 在 `/ui` 提供，调用 `/api/v1`，运行/流程/运行图与 SVG 节点图） |

## 示例

### 网页控制台示例

[`examples/console_demo.py`](examples/console_demo.py) 启动一个带内置控制台的本地服务：

```bash
pip install -e ".[fastapi]" uvicorn
python examples/console_demo.py
# 浏览器打开 http://127.0.0.1:8000/ui（端口被占用可加 --port 8010）
```

示例内置三个 Flow，可直接在页面上操作：

- `demo`：演示 Stage/Job 计划、并行分组与运行图（初始 state 可传 `{"delay": 3}` 放慢执行以便观察暂停/取消）；
- `approval`：在 `ctx.wait("approve")` 挂起，通过运行详情发送信号 `approve` 继续；
- `flaky`：`verify` 缺少 `fix` 标记时失败，注入 `{"fix": true}` 后在失败 Stage 点击重试成功。

### 端到端仿真

`tests/test_acceptance.py` 是一条端到端仿真：Stage 计划 + Stage 内并行 Job 组 + 跨 Stage 限速 + 暂停→注入→恢复 + 事件游标拉取；另一条验收场景覆盖 process Stage 组、wait/signal、资源清理、标签/优先级与延迟启动，可直接作为用法参考。

```bash
./.venv/Scripts/python.exe -m pytest tests/test_acceptance.py -q
```

## 非目标

调度中心、完整前端工程、鉴权、分布式执行、Redis 后端、跨主机分布式锁。内置持久化只有内存与 SQLite（单机多进程）。协调器只在单进程内有效；HTTP 控制面与其内置控制台默认无鉴权（可通过 `App.api_router(auth=...)` 注入鉴权依赖），须置于网关之后。Flow 版本化/热部署多版本共存、通知 outbox/Webhook、Artifact 存储、业务资源池与跨主机分布式锁仍由宿主/部署层承担（同存储内的资源租约簿记由框架提供）；process 后端要求定义可导入、runtime 局部且不支持嵌套进程；async Job 不做 gevent monkey-patch 自动适配。

## 文档

文档站使用 MkDocs Material（`mkdocs serve` / `mkdocs build --strict`）：

- [文档首页](docs/index.md)
- [安装](docs/getting-started/install.md) → [第一个流程](docs/getting-started/quickstart.md)
- [Stage 契约](docs/guides/stages.md)
- [生命周期钩子](docs/guides/hooks.md)
- [资源与生命周期](docs/guides/resources.md)
- [并发与等待](docs/guides/concurrency.md)
- [可观测性](docs/guides/observability.md)
- [状态存储](docs/guides/state-stores.md)
- [控制面与重试](docs/guides/control-plane.md)
- [部署与安全](docs/guides/deployment.md)
- [迁移备查](docs/guides/migration-notes.md)
- [设计与内部](docs/design/index.md)

## 环境要求

Python >= 3.10。
