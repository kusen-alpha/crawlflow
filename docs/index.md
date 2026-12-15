# crawlflow

<style>
.md-content .md-typeset h1 { display: none; }
</style>

<div class="crawlflow-hero">
  <img class="crawlflow-hero__logo" src="assets/logo.svg" alt="">
  <p class="crawlflow-hero__title">crawlflow</p>
  <p class="crawlflow-hero__tagline">可嵌入的事件流引擎。<br>一条 Flow 是经校验的 DAG，按依赖并发推进；<br>运行可暂停、注入状态、恢复，可限速限并发，可扇出成子 Run；<br>状态持久化、事件按游标拉取、经 HTTP 查看与干预。</p>
  <p class="crawlflow-hero__actions">
    <a class="md-button md-button--primary" href="getting-started/install/">开始使用</a>
    <a class="md-button" href="getting-started/quickstart/">第一个流程</a>
    <a class="md-button" href="guides/stages/">Stage 契约</a>
    <a class="md-button" href="reference/">API 参考</a>
  </p>
  <p class="crawlflow-hero__badges">
    <img src="https://img.shields.io/badge/version-0.5.0-009688" alt="版本 0.5.0">
    <img src="https://img.shields.io/badge/python-3.10%2B-009688" alt="Python 3.10+">
    <img src="https://img.shields.io/badge/license-Proprietary-009688" alt="Proprietary">
  </p>
</div>

## 为什么用 crawlflow

<div class="grid cards" markdown>

-   :material-source-branch:{ .lg .middle } __DAG 调度与并行__

    ---

    `next_stages` 声明前向边，`Flow(entry=...)` 指定入口；声明顺序不携带含义。
    构建期静态校验未知目标、自指、环与非法入口。Stage 内 Job 返回 Stage 名即环回重跑。

    [:octicons-arrow-right-24: Stage 契约](guides/stages.md)

-   :material-format-list-numbered:{ .lg .middle } __Stage 内的 Job 计划__

    ---

    一个 Stage 是一份有序 Job 计划：串行执行，`parallel(...)` 分组并发（`concurrency` 上限）。
    Job 可各自设置 `retry` / `timeout` / `required`；失败续跑跳过已成功 Job。

    [:octicons-arrow-right-24: Stage 契约](guides/stages.md)

-   :material-bell-ring-outline:{ .lg .middle } __生命周期钩子__

    ---

    Flow / Stage / Job 各有 `on_start` / `on_end` / `on_error`（支持多监听器与运行期增删）；Stage 类体内
    可直接写带 `self` 的 `@job` 方法与钩子。钩子属于执行链，写入随结果提交，异常严格按该层失败/重试传播。

    [:octicons-arrow-right-24: Stage 契约](guides/stages.md)

-   :material-call-split:{ .lg .middle } __子 Run 与限速__

    ---

    `ctx.spawn` 扇出独立子运行、`ctx.join` 汇合；子 Run 失败是数据，由父 Stage 判断。
    `Policy` 提供最小间隔、并发上限与互斥，进程内对所有 Stage 与子 Run 生效。

    [:octicons-arrow-right-24: Stage 契约](guides/stages.md)

-   :material-pause-circle-outline:{ .lg .middle } __暂停、注入与恢复__

    ---

    控制面可暂停运行、注入任意 `state`、再恢复；Stage 在 `ctx.checkpoint()` 或边界响应。
    每次干预都落事件，便于审计。

    [:octicons-arrow-right-24: 控制面与重试](guides/control-plane.md)

-   :material-layers-triple-outline:{ .lg .middle } __可续跑与事件流__

    ---

    快照 + 全量事件时间线持久化，运行可在另一进程续跑；事件用游标拉取，
    不引入 SSE/WebSocket。`ctx.acquire` 惰性重建 session/浏览器等活对象。

    [:octicons-arrow-right-24: 状态存储](guides/state-stores.md)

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


class TaskState(TypedDict, total=False):
    task_id: str
    cookies: dict[str, str]
    rows: list[dict]
    uploaded: bool


class Collect(Stage[TaskState]):
    name = "collect"
    next_stages = ("parse", "upload")

    @job(name="login")
    def login(self, ctx: Context[TaskState]) -> None:
        session = ctx.acquire("session", open_session)
        ctx.state["cookies"] = fetch_cookies(session)

    jobs = (login,)


class Parse(Stage[TaskState]):
    name = "parse"

    @job(name="rows")
    def rows(self, ctx: Context[TaskState]) -> None:
        ctx.state["rows"] = parse(ctx.state["cookies"])

    jobs = (rows,)


class Upload(Stage[TaskState]):
    name = "upload"
    concurrency = 2

    @job(name="primary", timeout=60)
    def primary(self, ctx: Context[TaskState]) -> None:
        upload(ctx.state["cookies"], bucket="primary")
        ctx.state["uploaded"] = True

    @job(name="backup", timeout=60, required=False)   # 失败只记录
    def backup(self, ctx: Context[TaskState]) -> None:
        upload(ctx.state["cookies"], bucket="backup")

    jobs = parallel(primary, backup)


hooks = Hooks()


@hooks.on_end
def finished(snapshot: RunSnapshot) -> None:
    print(snapshot.status.value)


flow = Flow(name="demo", entry=("collect",), stages=[Collect(), Parse(), Upload()], hooks=hooks)
engine = flow.build(store=SQLiteStateStore(path="runs.db"))
snapshot = engine.run(run_id="task-1", initial_state={"task_id": "task-1"})
```

后台执行与干预：用 `App` 装配 worker 与控制面，`POST /runs` 只入队并返回 202，
`POST /runs/{id}/pause`、`PATCH /runs/{id}/state`、`POST /runs/{id}/resume` 完成“暂停→注入→恢复”。

```python
from fastapi import FastAPI

from crawlflow import App, SQLiteStateStore

service = App(store=SQLiteStateStore(path="runs.db"), flows=[flow], workers=4)
app = FastAPI()
app.include_router(service.router(prefix="/runs"))
# 生产环境把 service.open() / service.close() 放进 lifespan。
```

## 文档地图

### 我是接入方

| 目标 | 入口 |
| --- | --- |
| 第一次跑通 | [安装](getting-started/install.md) → [第一个流程](getting-started/quickstart.md) |
| 理解 Stage 执行语义 | [Stage 契约](guides/stages.md) |
| 选择持久化后端 | [状态存储](guides/state-stores.md) |
| 查看状态、暂停/注入/重试 | [控制面与重试](guides/control-plane.md) |

### 我是运维/平台方

| 目标 | 入口 |
| --- | --- |
| 进程模型与 gevent 兼容 | [部署与安全](guides/deployment.md) |
| SQLite、事件增长与并发约束 | [状态存储](guides/state-stores.md) |
| 从 0.2 或 server1 迁移 | [迁移备查](guides/migration-notes.md) |

### 我是贡献者

| 目标 | 入口 |
| --- | --- |
| 查看签名、字段与错误类型 | [参考](reference/index.md) |
| 理解调度模型 | [设计与内部](design/index.md) |
| 运行测试与文档构建 | [测试与工程规范](contributing/testing.md) |

## 权威层级

源码与测试是最终权威；[参考](reference/index.md)描述公开契约；指南与设计页解释语义，可能滞后于实现。行为冲突时按此顺序采信。

当前版本 `0.5.0`。
