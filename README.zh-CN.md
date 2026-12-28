[English](README.md) | 简体中文

# crawlflow

**面向 Python 的持久化、可嵌入工作流编排。**

crawlflow 将业务流程建模为显式的 `Flow` -> `Stage` -> `Job` 计划，提供持久化状态、可续跑运行、作用域资源以及可选的版本化 REST 控制面。内核只使用 Python 标准库；FastAPI 作为可选依赖提供 HTTP 服务与内置控制台。

[![CI](https://github.com/kusen-alpha/crawlflow/actions/workflows/ci.yml/badge.svg)](https://github.com/kusen-alpha/crawlflow/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.10%2B-3776AB)](https://www.python.org/)
[![License: Proprietary](https://img.shields.io/badge/license-Proprietary-lightgrey)](#许可证)

## 为什么选择 crawlflow

- **声明式执行计划。** `Flow` 从入口 `Stage` 出发；元组形式的 `next_stages` 按声明顺序执行，`parallel(...)` 组在各自的线程池或进程池中并发执行。
- **状态可持久化。** 快照、事件、指令、信号与资源租约统一通过可插拔的 `StateStore` 存储；脚本可用内存状态，长驻运行可用 SQLite 实现持久化与续跑。
- **可运维。** 通过类型化 Python 控制面、版本化 REST API 或内置单文件控制台，完成暂停、恢复、取消、失败 Stage 重试、状态注入、外部审批等待与事件流。
- **按需隔离。** 入口 Stage 或任意并行组可运行在进程池中，具备严格的超时、取消与崩溃语义；同步函数与 `async def` Job 可自由混排。
- **显式资源生命周期。** `run`、`task`、`app` 三级作用域按 LIFO 清理活对象；可序列化的 `ResourceRef` 支持续跑或跨进程重建资源。
- **零核心依赖。** 运行时只需要标准库。

## 快速开始

要求 Python 3.10+。

```bash
git clone https://github.com/kusen-alpha/crawlflow.git
cd crawlflow
pip install -e ".[fastapi]"   # 可选：FastAPI 提供 REST API 与控制台
```

```python
from crawlflow import Flow, InMemoryStateStore, Stage, job


class Collect(Stage[dict]):
    name = "collect"

    @job(name="fetch")
    def fetch(self, ctx):
        ctx.state["rows"] = [{"id": 1}, {"id": 2}]

    jobs = (fetch,)


class Publish(Stage[dict]):
    name = "publish"

    @job(name="write")
    def write(self, ctx):
        ctx.state["published"] = len(ctx.state["rows"])

    jobs = (write,)


collect, publish = Collect(), Publish()
collect.next_stages = (publish,)

flow = Flow(name="demo", entry=collect)
engine = flow.build(store=InMemoryStateStore())
try:
    snapshot = engine.run(run_id="demo-1")
finally:
    engine.close()

assert snapshot.status.value == "succeeded"
print(snapshot.state["published"])  # 2
```

`state` 只能存放可序列化值。客户端、会话等活对象应放入 `ctx.runtime`，或通过 `ctx.acquire(...)` 与 `ctx.resolve(...)` 纳入资源作用域。

## 核心模型

```text
Flow(name="etl", entry=Extract)
  Extract ──> parallel(TransformA, TransformB) ──> Load
```

| 构建块 | 职责 |
| --- | --- |
| `Flow` | 入口 Stage 与 `next_stages` 计划树；构建期校验名称、环、池配置、钩子与进程定义。 |
| `Stage` | 有序 Job 计划；元组按顺序执行，`parallel(...)` 组在独立池中并发执行。 |
| `Job` | 实际工作单元，支持 `timeout`、`retry`、`on_error` 与生命周期钩子；可为同步函数或 `async def`。 |
| `Context` | 共享的可序列化 `state`、运行时 `runtime`、资源作用域、检查点、信号与自定义事件。 |
| `StateStore` | 通过 `InMemoryStateStore` 或 `SQLiteStateStore` 保存快照、事件、指令、信号与租约。 |
| `App` | 长驻服务层：调度、准入、worker 池、注册表、维护任务、REST 路由与可选 `/ui`。 |

## Stage 与 Job 计划

Job 可以是普通函数或 `async def` 方法，并支持逐 Job 的超时、重试、生命周期钩子与失败策略：

```python
from crawlflow import RetryPolicy, Stage, job, parallel


class Upload(Stage[dict]):
    name = "upload"

    @job(name="primary", timeout=60, retry=RetryPolicy(max_attempts=3, backoff=2.0))
    def primary(self, ctx):
        # 上传到主目标
        ...

    @job(name="backup", timeout=60, on_error="skip")
    def backup(self, ctx):
        # 此处失败只记录，不使 Stage 失败
        ...

    jobs = parallel(primary, backup, max_workers=2)
```

计划语义要点：

- `next_stages` 接受元组（串行）或 `parallel(stage_a, stage_b, max_workers=..., executor="thread" | "process")`。
- Job 的 `on_error="abort"`（默认）会在在途工作收敛后终止运行；`on_error="skip"` 记录失败并继续执行。
- `Flow(entry_executor="process")` 在 spawn 子进程中运行入口 Stage；进程定义必须是可导入的顶层函数或钩子。
- 失败 Stage 会在 `partial_state` 中保留逐 Job 进度；重试或续跑默认跳过已成功 Job，传入 `mode="all"` 可强制重跑。

## 持久化服务与 REST 控制面

对于长驻服务，`App` 负责组装存储、worker 池、注册表、执行器、调度器与维护线程：

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from crawlflow import App, SQLiteStateStore

store = SQLiteStateStore(path="runs.db", command_lease=60.0)
service = App(store=store, flows=[flow], workers=4, poll_interval=0.2, ui=True)


@asynccontextmanager
async def lifespan(_: FastAPI):
    service.open()
    try:
        yield
    finally:
        service.close()


app = FastAPI(lifespan=lifespan)
app.include_router(service.api_router(prefix="/api/v1", ui=True))
```

路由提供以下能力：

- `GET /api/v1/health`、`/flows`、`/runs`、`/events`
- `POST /api/v1/runs`：以标签、优先级与延迟启动运行
- `POST /api/v1/runs/{id}/pause|resume|cancel` 与 Stage 重试
- `PATCH /api/v1/runs/{id}/state`，支持 `expected_version` 冲突检查
- `POST /api/v1/runs/{id}/signals/{name}`：投递持久化外部信号
- 单运行与全局 SSE 事件流
- ETag / `If-Match` 并发控制与 `Idempotency-Key` 支持
- 可选认证依赖，以及 `ui=True` 时挂载在 `/ui` 的单文件控制台

未安装 FastAPI 时，核心引擎仍可完整使用。完整可运行的控制台示例（含审批与重试流程）见 [examples/console_demo.py](examples/console_demo.py)。

## 资源与生命周期

- **作用域：** `ctx.acquire(...)` 与 `ctx.on_cleanup(...)` 在 `run`、`task`、`app` 作用域中管理资源并按 LIFO 清理。`task` 作用域在每次 Job 尝试结束后释放；`app` 作用域在 `App.close()` 排空执行器时释放。
- **可序列化引用：** `ResourceRef` 可持久化，并通过已注册 resolver 以 `ctx.resolve(ref, scope=..., lease=...)` 解析。
- **持久租约：** 同一存储中的可选租约提供跨运行所有权与后台续租。
- **钩子：** `Flow`、`Stage`、`Job` 均提供 `on_start`、`on_end`、`on_error` 钩子，支持多个监听器与运行期增删。
- **信号与等待：** `ctx.wait(name, timeout=...)` 将运行置为 `waiting` 并释放 worker 与准入槽位，等待信号到达。
- **可观测性：** `ctx.emit(...)` 追加自定义事件；`EventHooks` 提供进程内订阅；`log_context` 将 `run_id/stage/job/attempt` 传播到线程、异步 Job 与子进程。

## 文档导航

| 目标 | 入口 |
| --- | --- |
| 首次运行 | [安装](docs/getting-started/install.md) -> [第一个流程](docs/getting-started/quickstart.md) |
| 建模工作流 | [Stage 与 Job](docs/guides/stages.md)、[生命周期钩子](docs/guides/hooks.md) |
| 持久化与续跑 | [状态存储](docs/guides/state-stores.md)、[状态机](docs/reference/state-machine.md) |
| 控制与部署 | [控制面](docs/guides/control-plane.md)、[部署](docs/guides/deployment.md)、[可观测性](docs/guides/observability.md) |
| 并发协调 | [并发与等待](docs/guides/concurrency.md) |
| 管理活对象 | [资源与生命周期](docs/guides/resources.md) |
| 查阅契约 | [Python API](docs/reference/python-api.md)、[错误](docs/reference/errors.md) |
| 理解内部设计 | [架构](docs/design/architecture.md)、[设计决策](docs/design/decisions.md) |

## 范围与边界

crawlflow 面向单机编排，强调显式、可检查的状态。分布式调度、跨主机锁、Redis 存储后端、多版本 Flow 热部署以及 webhook / outbox 投递由宿主或部署层负责。进程内 `Policy` 协调只在单进程内生效；跨进程扩展时需使用外部锁。HTTP 控制面默认不鉴权，除非宿主提供 `auth` 依赖。

## 开发与贡献

```bash
pip install -e ".[dev,docs]"

ruff check .
mypy src
pytest -q --cov=crawlflow --cov-report=term --cov-fail-under=100
mkdocs build --strict
```

代码约定、改动影响范围与提交前检查清单见[贡献指南](docs/contributing/index.md)。

## 生态

- [purser](https://github.com/kusen-alpha/purser) — 通用资源调度与租约管理
- [pcrawl](https://github.com/kusen-alpha/pcrawl) — 原生支持资源租约的 Scrapy 风格采集运行时

## 许可证

专有许可（Proprietary）。包元数据见 [pyproject.toml](pyproject.toml)。
