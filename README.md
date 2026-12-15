# crawlflow

可嵌入的**事件流引擎**：一条 Flow 是经静态校验的 **DAG**，由若干粗粒度 Stage 组成，共享一个双区 `Context`（可持久化的 `state` 与不可序列化的 `runtime`）。每个 Stage 是一份有序的 **Job 计划**：串行 Job 顺序执行，`parallel(...)` 分组并发（受 `concurrency` 上限约束）。执行次序来自 `next_stages`（前向边：每个 Stage 声明成功后可以启动哪些 Stage）；`state` 是共享的普通字典，并行写入按提交顺序合并（last-writer-wins）。运行状态写入可插拔的 `StateStore`，因此一次运行可以被**暂停、注入状态、恢复**，被**限速/限并发**，或被**扇出成一棵子 Run 树**。`App` 把存储、Flow 注册表、执行器、worker 与控制面组装成一个对象，常驻服务直接托管其生命周期。

采集/抓取是它的第一个目标场景（迁移 `scf-crawl-server1` 的税局流程），但内核本身与业务无关：任何“有次序、可并发、能被 API 控制、可续跑”的事件流都适用。

## 特性

- **DAG 调度**：`Stage.next_stages` 声明前向边。声明顺序不携带任何含义，次序只来自边。`Flow(entry=...)` 指定入口 Stage（入口不得有上游）；从入口不可达的 Stage 被标记为 `unused`，不执行。`next_limit` 约束该 Stage 的后续组在单次 Run 内的并发数，框架自动生成对应的协调策略。构建 `Flow` 时做静态校验：未知目标、自指、环、非法入口，均抛 `FlowConfigError`。
- **Stage = Job 计划**：序列步骤用元组 `jobs=(...)`；整段只有一个并行组时直接 `jobs=parallel(...)`。按声明顺序串行，`parallel(job_a, job_b)` 分组并发，组内线程数受 `Stage.concurrency` 约束（默认 1，即默认串行）。`@stage` 等价于单 Job 的 Stage，0.3 的简单写法不变。
- **Job 级失败语义**：`required=False` 的 Job 失败只记录、Stage 继续；必需 Job 失败时**当前组跑完**、后续组不再启动、Stage 记为失败。Job 可各自设置 `retry` 与 `timeout`，Stage 另有整体重试与共享截止时间。
- **Job 级续跑**：Stage 的工作副本与每个 Job 的摘要随快照落盘。重试/恢复时跳过已成功 Job（`retry_unfinished=True`，默认）；`retry_unfinished=False` 或控制面 `retry?mode=all` 强制整段重跑。
- **类内 Job 与生命周期钩子**：`@job` 可直接写在 `Stage` 子类体内，第一个参数为 `self` 的方法在实例化时绑定到实例，每个 Stage 实例持有独立副本。Flow / Stage / Job 各有 `Hooks`（`on_start` / `on_end` / `on_error`），每槽支持多监听器与运行期增删；`on_start` / `on_end` 属于执行链，钩子写入随结果提交，异常严格按该层失败/重试传播，`on_error` 仅在最终失败/中断时触发一次。`Flow` 构建后仅冻结 Stage 属性。
- **并行与协作**：无依赖的 Stage 并发执行；一个线程池承载所有 Stage 与子 Run；`parallel` 组使用 Stage 私有线程。
- **环回（分支）**：一个 Job 返回已声明的 Stage 名即“回到该 Stage”：把目标及其传递下游重置为 `pending` 后重跑；一次尝试内返回多个名字或未知名字抛 `ContractError`。这是显式环回，不做“跳过后中间节点”。
- **失败语义**：失败 Stage 不再重排，其下游保持 `pending`，其余并行分支照常跑完；运行最终判 `failed`，已完成分支的 `state` 保留。`on_error="skip"` 让失败 Stage 记为 `skipped` 且下游继续。
- **子 Run**：`ctx.spawn(flow=..., state=...)` 启动一次独立运行（独立快照/事件/续跑），`ctx.join(ids, timeout=...)` 阻塞等待并返回每条的 `RunSummary`。**子 Run 的失败是数据不是异常**，由父 Stage 自行决定是否抛错。执行器为子 Run 保留最后一个线程，并发 `join` 达到上限或等待超时时抛 `SubRunError`。
- **协调（限速/限并发/互斥）**：`Policy(min_interval, max_concurrency, exclusive)` 挂在 Flow 或 Stage 上，`key` 为模板（可用 `{run_id}` / `{stage}` / `{flow}` 与 state 键）。协调器**进程内**生效，多进程部署仍需宿主侧分布式锁。
- **干预级控制**：`ControlPlane` 提供 `pause` / `resume` / `cancel` / `retry` / `inject` / `children`；FastAPI 适配器把它们映射为 HTTP 端点。暂停/取消是协作式的：Stage 在 `ctx.checkpoint()` 处或 Job/Stage 边界响应。
- **状态注入**：`inject` 可改任意 `state` 键，支持 `expected_version` 版本守卫（冲突 409），每次注入追加 `state_injected` 事件。
- **事件流**：每个运行一条单调递增 `seq` 的时间线，用游标拉取（`events(after_seq=, limit=)` / `GET /runs/{id}/events`）；Job 的开始/重试/完成/失败都有事件。`EventHooks` 在进程内同步订阅，监听器异常默认隔离（`strict=True` 才传播）。**不内置 SSE/WebSocket**。
- **持久化与续跑**：`InMemoryStateStore` 与 `SQLiteStateStore`（WAL，可跨进程）；快照 + 全量事件时间线 + CAS 版本号。运行租约保证同一 Run 只有一个驱动者，`App` 持续回收租约已过期的无主运行。
- **双栈执行**：普通函数与 `async def` 可混排（Stage 与 Job 均可），引擎自动识别；gevent 环境下退化为调用线程内联的 asyncio。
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
    timeout = 600
    retry = RetryPolicy(max_attempts=2, backoff=3.0)
    next_stages = ("parse", "upload")

    @job(name="session")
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
    concurrency = 2
    hooks = Hooks()

    @hooks.on_error
    def report(self, ctx, error: BaseException) -> None:
        print(f"{self.name}/{ctx.job} failed: {error}")

    @job(name="upload_a", timeout=60)
    def upload_a(self, ctx) -> None:
        upload(ctx.state["cookies"], bucket="a")

    @job(name="upload_b", timeout=60, required=False)   # 失败只记录
    def upload_b(self, ctx) -> None:
        upload(ctx.state["cookies"], bucket="b")

    jobs = parallel(upload_a, upload_b)


flow = Flow(name="demo", entry=("collect",), stages=[Collect(), Parse(), Upload()])
store = SQLiteStateStore(path="runs.db")
engine = flow.build(store=store)
try:
    snapshot = engine.run(run_id="task-1", initial_state={"task_id": "task-1"})
finally:
    engine.close()
assert snapshot.status.value == "succeeded"
```

`Collect` 通过 `next_stages` 指向 `parse` 与 `upload`，因此两者并行执行；`upload` 内两个 Job 也并行，`upload_b` 失败会被记录在 Job 摘要中而不拖垮 Stage。`Upload` 的 `hooks` 演示了类内钩子：`report` 的 `self` 在实例化时绑定。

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
#   POST /runs            {"flow": "demo", "run_id": "t2"}  -> 202，仅入队
#   POST /runs/t2/pause   -> 202
#   PATCH /runs/t2/state  {"state": {"cookies": {...}}, "expected_version": 3}
#   POST /runs/t2/resume  -> 202
```

## 控制面

`App.router()` 在控制面之上额外挂 `GET /flows` 与 `POST /runs`：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/runs?status=&limit=` | 运行摘要列表 |
| GET | `/runs/{id}` | 摘要 + `state` + 节点快照（含 Job 摘要）+ `version` |
| GET | `/runs/{id}/stages` | 节点快照（含 Job 摘要） |
| GET | `/runs/{id}/children` | 直接子 Run 摘要 |
| GET | `/runs/{id}/events?after_seq=&limit=` | 事件游标拉取 |
| POST | `/runs/{id}/pause` | 暂停（202） |
| POST | `/runs/{id}/resume` | 恢复暂停/取消的运行（202） |
| POST | `/runs/{id}/cancel` | 取消（202） |
| POST | `/runs/{id}/stages/{stage}/retry?mode=` | 重置失败/跳过 Stage 及其下游并重新入队（202）；`mode=unfinished`（默认）跳过已成功 Job，`mode=all` 整段重跑 |
| PATCH | `/runs/{id}/state` | 注入 `state`，带 `expected_version` 时冲突返回 409 |

错误映射：参数非法或注入状态不可序列化 400，运行/Stage 不存在或未暴露 404，状态不允许该操作、版本不符、`run_id` 重复，或该 Run 仍被其他驱动者持有 409。

不引入 `App` 时可自行组装：

```python
from crawlflow import ControlPlane
from crawlflow.control.fastapi import build_router

app.include_router(build_router(control=ControlPlane(store=store), prefix="/runs"))
```

## 目录与职责

| 模块 | 职责 |
| --- | --- |
| `Flow` / `Stage` / `Job` / `Context` | 定义与执行契约 |
| `Hooks` | Flow / Stage / Job 生命周期回调 |
| `Engine` | 调度单个 Flow 的运行：DAG 推进、Job 计划、环回、重试、暂停/取消、子 Run |
| `Executor` | 共享固定线程池 + 进程内 `Coordinator` |
| `App` | 装配存储、注册表、执行器、worker 与控制面 |
| `ControlPlane` | 查询与干预（暂停/恢复/取消/重试/注入） |
| `StateStore` | 快照 + 事件 + 指令队列 |
| `EventHooks` | 存储包装器，进程内事件订阅 |

## 示例

`tests/test_acceptance.py` 是一条端到端仿真：DAG 并行分支 + 子 Run 并发 + 限速 + 暂停→注入→恢复 + 事件游标拉取，可直接作为用法参考。

```bash
./.venv/Scripts/python.exe -m pytest tests/test_acceptance.py -q
```

## 非目标

调度中心、框架内置 Web UI、鉴权、分布式执行、Redis 后端、跨进程协调。内置持久化只有内存与 SQLite（单机多进程）。协调器只在单进程内有效；控制面无鉴权，须置于网关之后。子 Run 与并行都由单进程引擎执行，不做跨机任务分发。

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
