# crawlflow

<style>
.md-content .md-typeset h1 { display: none; }
</style>

<div class="crawlflow-hero">
  <img class="crawlflow-hero__logo" src="assets/logo.svg" alt="">
  <p class="crawlflow-hero__title">crawlflow</p>
  <p class="crawlflow-hero__tagline">可嵌入的事件流引擎。<br>Flow 沿 next_stages 展开 Stage 计划，Stage 内是串行与并行 Job；支持 thread/process 双后端、Policy 协调、持久化 wait/signal 与事件流；<br>三级资源作用域、ResourceRef 与租约、App 生命周期与维护任务，让长驻服务可控、可续跑。</p>
  <p class="crawlflow-hero__actions">
    <a class="md-button md-button--primary" href="getting-started/install/">开始使用</a>
    <a class="md-button" href="getting-started/quickstart/">第一个流程</a>
    <a class="md-button" href="guides/stages/">Stage 契约</a>
    <a class="md-button" href="reference/">API 参考</a>
  </p>
  <p class="crawlflow-hero__badges">
    <img src="https://img.shields.io/badge/version-0.7.0-009688" alt="版本 0.7.0">
    <img src="https://img.shields.io/badge/python-3.10%2B-009688" alt="Python 3.10+">
    <img src="https://img.shields.io/badge/license-Proprietary-009688" alt="Proprietary">
  </p>
</div>

## 为什么用 crawlflow

<div class="grid cards" markdown>

-   :material-format-list-numbered:{ .lg .middle } __显式后继计划__

    ---

    `Flow(name=..., entry=...)` 从入口沿各 Stage 的 `next_stages` 执行后继计划：元组按声明顺序串行，
    `parallel(...)` 组在组自己的线程池或进程池中并发（`parallel(a, b, max_workers=2, executor=...)`，`max_workers` 为组池容量，`None` 时等于待运行条目数，`executor` 默认 `thread`）；`Flow(entry_executor="process")` 可把入口 Stage 放入子进程执行；每个成功后继再展开自己的计划。
    构建期校验 Stage 名称非空且唯一、环/重复、Stage / Job 配置、并发上限、嵌套 process、钩子签名与 process 定义可还原性；
    `Flow.describe()` 按计划顺序列出 Stage、Job 与后继。

    [:octicons-arrow-right-24: Stage 契约](guides/stages.md)

-   :material-view-list-outline:{ .lg .middle } __Stage 内的 Job 计划__

    ---

    一个 Stage 是一份有序 Job 计划：串行 Job 逐步执行，`parallel(...)` 分组并发（组拥有自己的线程池或进程池，容量为 `max_workers`；`None` 时等于待运行 Job 数，
    `max_workers=1` 退化为声明顺序）。
    Job 是真实执行逻辑，各自设置 `retry` / `timeout` / `on_error`（`abort` 或 `skip`）；
    失败续跑默认跳过已成功 Job。

    [:octicons-arrow-right-24: Stage 契约](guides/stages.md)

-   :material-bell-ring-outline:{ .lg .middle } __生命周期钩子__

    ---

    Flow / Stage / Job 各有 `on_start` / `on_end` / `on_error`（支持多监听器与运行期增删）；Stage 类体内
    可直接写带 `self` 的 `@job` 方法与钩子。钩子属于执行链，写入随结果提交，异常严格按该层失败/重试传播。

    [:octicons-arrow-right-24: 生命周期钩子](guides/hooks.md)

-   :material-pause-circle-outline:{ .lg .middle } __暂停、注入与恢复__

    ---

    控制面可暂停运行、注入任意 `state`、再恢复；Stage 在 `ctx.checkpoint()` 或边界响应。
    失败 Stage 可由控制面 `retry` 重置并续跑，已成功 Job 默认跳过；每次干预都落事件，便于审计。

    [:octicons-arrow-right-24: 控制面与重试](guides/control-plane.md)

-   :material-layers-triple-outline:{ .lg .middle } __可续跑与事件流__

    ---

    快照 + 全量事件时间线持久化，运行可在另一进程续跑；事件用游标拉取，
    不引入 SSE/WebSocket。`ctx.acquire` 惰性重建 session/浏览器等活对象。

    [:octicons-arrow-right-24: 状态存储](guides/state-stores.md)

-   :material-package-variant-closed:{ .lg .middle } __资源作用域与句柄__

    ---

    `run` / `task` / `app` 三级资源作用域：Job 尝试结束强制清理，App 作用域跨 Run 共享并在关闭时释放。
    可序列化的 `ResourceRef` 配合 resolver 身份校验，在续跑或另一进程重建活对象；可选同存储持久租约。

    [:octicons-arrow-right-24: 资源与生命周期](guides/resources.md)

-   :material-lifebuoy:{ .lg .middle } __App 生命周期与维护任务__

    ---

    `App.close(timeout=)` 按序取消活跃 Run、等待线程、排空执行器并释放运行与 App 资源；超时拒绝释放可重试。
    `App.add_maintenance` 提供异常隔离的单进程周期任务运行器（清理、巡检、缓存刷新）。

    [:octicons-arrow-right-24: 资源与生命周期](guides/resources.md#app-生命周期与资源释放)

-   :material-chip:{ .lg .middle } __thread / process 双执行后端__

    ---

    `Stage` / `Job` 可选 `thread` 或 `process`，内置可回收 spawn 进程池。超时强杀、取消宽限、
    崩溃分类与 IPC 回传事件/状态差分；runtime 作用域局部且有 `dispose` / `on_cleanup` 清理。

    [:octicons-arrow-right-24: Stage 契约](guides/stages.md)

-   :material-timer-sand:{ .lg .middle } __wait / signal 与调度准入__

    ---

    `ctx.wait` 持久化挂起、`control.signal` 投递信号（早到缓存/FIFO/超时/至少一次）；Run 带
    `labels` / `priority`，支持 `delay`、`max_active_runs`、标签限流与非阻塞退避重试。

    [:octicons-arrow-right-24: 并发与等待](guides/concurrency.md)

-   :material-scale-balance:{ .lg .middle } __协调与可观测性__

    ---

    `Policy` 提供最小间隔、并发上限与互斥（key 模板按需展开，进程内对所有 Stage 生效）；
    `ctx.emit` 自定义事件、`EventHooks.subscribe` 订阅、日志上下文把 `run_id` / `stage` / `job` / `attempt`
    传播到线程、async 与子进程。

    [:octicons-arrow-right-24: 并发与等待](guides/concurrency.md) · [:octicons-arrow-right-24: 可观测性](guides/observability.md)

</div>

## 最小示例

```python title="demo_flow.py"
from typing import TypedDict

from crawlflow import (
    Context,
    Flow,
    Hooks,
    RunSnapshot,
    SQLiteStateStore,
    Stage,
    job,
    parallel,
)


class TaskState(TypedDict):
    task_id: str
    cookies: dict[str, str]
    rows: list[dict]
    uploaded: bool


class Upload(Stage[TaskState]):
    name = "upload"

    @job(name="primary", timeout=60)
    def primary(self, ctx: Context[TaskState]) -> None:
        upload(ctx.state["cookies"], bucket="primary")
        ctx.state["uploaded"] = True

    @job(name="backup", timeout=60, on_error="skip")   # 失败只记录，不影响 Stage 成功
    def backup(self, ctx: Context[TaskState]) -> None:
        upload(ctx.state["cookies"], bucket="backup")

    jobs = parallel(primary, backup, max_workers=2)


class Parse(Stage[TaskState]):
    name = "parse"
    next_stages = (Upload,)

    @job(name="rows")
    def rows(self, ctx: Context[TaskState]) -> None:
        ctx.state["rows"] = parse(ctx.state["cookies"])

    jobs = (rows,)


class Collect(Stage[TaskState]):
    name = "collect"
    next_stages = (Parse,)

    @job(name="login")
    def login(self, ctx: Context[TaskState]) -> None:
        session = ctx.acquire("session", open_session)
        ctx.state["cookies"] = fetch_cookies(session)

    jobs = (login,)


hooks = Hooks()


@hooks.on_end
def finished(snapshot: RunSnapshot) -> None:
    print(snapshot.status.value)


# 计划顺序：collect → parse → upload
flow = Flow(name="demo", entry=Collect(), hooks=hooks)
engine = flow.build(store=SQLiteStateStore(path="runs.db"))
snapshot = engine.run(run_id="task-1", initial_state={"task_id": "task-1"})
```

> 示例中的 `open_session`、`fetch_cookies`、`parse`、`upload` 为业务占位函数；可直接运行的最小示例见 [安装](getting-started/install.md)。

后台执行与干预：用 `App` 装配 worker 与控制面，`POST /api/v1/runs` 只入队并返回 202，
`POST /api/v1/runs/{id}/pause`、`PATCH /api/v1/runs/{id}/state`、`POST /api/v1/runs/{id}/resume` 完成“暂停→注入→恢复”，
`POST /api/v1/runs/{id}/stages/{stage}/retry?mode=` 重试失败 Stage。

```python
from fastapi import FastAPI

from crawlflow import App, SQLiteStateStore

service = App(store=SQLiteStateStore(path="runs.db"), flows=[flow], workers=4, ui=True)
app = FastAPI()
app.include_router(service.api_router(prefix="/api/v1", ui=True))   # 标准 REST API + 控制台 /ui
# 生产环境把 service.open() / service.close() 放进 lifespan。
```

## 文档地图

### 我是接入方

| 目标 | 入口 |
| --- | --- |
| 第一次完成运行 | [安装](getting-started/install.md) → [第一个流程](getting-started/quickstart.md) |
| 理解 Stage 计划与 Job 执行语义 | [Stage 契约](guides/stages.md) |
| 管理活对象、跨进程句柄、租约与 App 生命周期 | [资源与生命周期](guides/resources.md) |
| 定义生命周期钩子 | [生命周期钩子](guides/hooks.md) |
| 调度准入、暂停、等待信号与 Policy 协调 | [并发与等待](guides/concurrency.md) |
| 订阅事件、日志上下文与控制台观测 | [可观测性](guides/observability.md) |
| 选择持久化后端 | [状态存储](guides/state-stores.md) |
| 查看状态、暂停/注入/重试/信号 | [控制面与重试](guides/control-plane.md) |

### 我是运维/平台方

| 目标 | 入口 |
| --- | --- |
| 进程模型、process 后端与安全边界 | [部署与安全](guides/deployment.md) |
| 资源释放顺序与维护任务运行 | [资源与生命周期](guides/resources.md) |
| SQLite、事件增长与并发约束 | [状态存储](guides/state-stores.md) |
| 从旧版本迁移 | [迁移备查](guides/migration-notes.md) |

### 我是贡献者

| 目标 | 入口 |
| --- | --- |
| 查看签名、字段与错误类型 | [参考](reference/index.md) |
| 理解调度模型 | [设计与内部](design/index.md) |
| 运行测试与文档构建 | [测试与工程规范](contributing/testing.md) |

## 权威层级

源码与测试是最终权威；[参考](reference/index.md)描述公开契约；指南与设计页解释语义，可能滞后于实现。行为冲突时按此顺序采信。

当前版本 `0.7.0`。
