# 第一个流程

用三段通过 `next_stages` 组成 Stage 计划的流程跑通一次运行，再演示 Stage 内 Job 计划、失败续跑、暂停/注入/恢复与控制面重试。

## 1. 定义状态

`state` 只放可序列化的值；session、浏览器等活对象放进 `runtime`（用 `ctx.acquire` 惰性获取）。

```python title="demo_flow.py"
from typing import TypedDict


class TaskState(TypedDict):
    task_id: str
    cookies: dict[str, str]
    rows: list[dict]
    uploaded: bool
```

## 2. 定义 Stage 与 Job

```python
from crawlflow import Context, RetryPolicy, Stage, job, parallel


class Upload(Stage[TaskState]):
    name = "upload"

    @job(name="upload_main", timeout=60)
    def upload_main(self, ctx: Context[TaskState]) -> None:
        upload(ctx.state["cookies"], bucket="main")
        ctx.state["uploaded"] = True

    @job(name="upload_backup", timeout=60, on_error="skip")
    def upload_backup(self, ctx: Context[TaskState]) -> None:
        upload(ctx.state["cookies"], bucket="backup")

    jobs = parallel(upload_main, upload_backup, max_workers=2)


class Parse(Stage[TaskState]):
    name = "parse"
    next_stages = (Upload,)

    @job(name="rows", timeout=300, retry=RetryPolicy(max_attempts=2, backoff=1.0))
    def rows(self, ctx: Context[TaskState]) -> None:
        ctx.state["rows"] = parse(ctx.state["cookies"])

    jobs = (rows,)


class Collect(Stage[TaskState]):
    name = "collect"
    next_stages = (Parse,)

    @job(name="session")
    def session(self, ctx: Context[TaskState]) -> None:
        session = ctx.acquire("session", open_session)   # 每次运行最多构建一次
        ctx.state["cookies"] = fetch_cookies(session)

    jobs = (session,)
```

`Flow` 从入口 `Collect` 出发执行后继计划 `collect → parse → upload`，前一个 Stage 成功提交 `state` 后才进入下一个。
`next_stages` 是类属性而不是方法，因此被引用的 Stage 要先定义；也可以在构造后给实例赋值。
`upload` 里的两个 Job 由 `parallel(upload_main, upload_backup, max_workers=2)` 成组，`max_workers=2` 允许它们
并发执行（不写 `max_workers` 时组内全部同时启动，写 `1` 则退化为声明顺序）；
`upload_backup` 的 `on_error="skip"` 表示它失败只把该 Job 记为 `failed`，不拖垮 Stage，后续 Job（若有）继续执行；
默认 `on_error="abort"` 的 Job 失败时组内已启动的 Job 跑完、未启动的不再启动，后续 Job 组不再启动，Stage 失败、运行判 `failed`，未启动的 Stage
保持 `pending`。`state` 是共享的普通字典：引擎不校验键是否存在，并行写同一键按提交顺序合并（last-writer-wins），
形状由 `TaskState` 表达。Stage 只通过 `next_stages` 声明后继计划：元组按声明顺序串行，`parallel(...)` 并行
（并发上限同样写在组上，`None` 表示同时启动组内全部后继）；不配置超时、重试或失败策略——`retry` / `timeout` /
`on_error` 都在 Job 上。

## 3. 构建并运行

```python
from crawlflow import Flow, SQLiteStateStore

flow = Flow(name="demo", entry=Collect())
store = SQLiteStateStore(path="runs.db")
engine = flow.build(store=store)

snapshot = engine.run(run_id="task-1", initial_state={"task_id": "task-1"})
print(snapshot.status.value)   # succeeded
print(dict(snapshot.state))    # {'task_id': ..., 'cookies': {...}, 'rows': [...], 'uploaded': True}
print(snapshot.stages["upload"].jobs["upload_backup"].status)   # failed（on_error="skip" 不拖垮 Stage）
```

一次运行沿后继计划推进：

```mermaid
flowchart LR
    A[run_started] --> B[collect] --> C[parse] --> D[upload] --> E[run_succeeded]
    B -->|abort 失败| F[run_failed]
    C -->|abort 失败| F
    D -->|abort 失败| F
```

## 4. 失败与续跑

任一 Stage 失败后，尚未启动的 Stage 保持 `pending` 不会被调度（并行组中已在运行的兄弟 Stage 会先跑完），
运行判 `failed`；已成功 Stage 提交的 `state` 保留，失败 Stage 的工作副本不并入已提交 `state`（但保存在
`partial_state` 中供续跑）。重新执行失败 Stage 的路径：

```python
# 假设 task-2 的 parse 已经失败
from crawlflow import ControlPlane

control = ControlPlane(store=store)
control.retry(run_id="task-2", stage="parse")      # 仅接受 FAILED Stage，只重置该 Stage 自身
snapshot = engine.resume(run_id="task-2")
```

> `engine.resume` 对 `succeeded` / `failed` / `cancelled` 直接返回不执行；要让失败的运行继续，必须先用
> `ControlPlane.retry` 重置失败 Stage（会把运行置回 `running` 并入队一条指令）。

Job 级续跑是默认行为：Stage 的工作副本保存为 `partial_state`，各 Job 状态保存在 `jobs` 快照；恢复或重试时跳过
已 `SUCCEEDED` 的 Job，从落盘的 Stage 工作副本继续。`ControlPlane.retry(..., mode=None | "unfinished")`（默认）
保留已成功 Job 与 `partial_state`；`mode="all"` 清空二者并整段重跑。`retry` 只重置该失败 Stage 本身；它成功后，
后继计划里仍为 `pending` 的 Stage 会继续执行。

## 5. 暂停 → 注入 → 恢复

长循环里调用 `ctx.checkpoint()`，暂停/取消即在该点生效（中断的 Job 记回 `pending`，Stage 回到 `pending`，
已完成 Job 的产物保留在 `partial_state` 与 `jobs` 快照中，恢复时跳过已完成 Job）：

```python
@job(name="loop")
def loop(ctx):
    while True:
        ctx.checkpoint()            # 暂停或取消时抛 RunInterrupted
        if done(ctx):
            break
```

```python
control = ControlPlane(store=store)
control.pause(run_id="task-3")                       # running -> paused
control.inject(run_id="task-3", state={"hint": 1}, expected_version=5)   # 版本不符 409
control.resume(run_id="task-3")                      # -> running，入队 START
```

## 6. 控制面与后台执行

```python
from fastapi import FastAPI

from crawlflow import App

service = App(store=store, flows=[flow], workers=4)
app = FastAPI()
app.include_router(service.router(prefix="/runs"))   # 控制面 /runs + 内置控制台 /ui
```

常驻服务更推荐 `App`，它把 worker 池、注册表与执行器都装配好，`router(prefix="/runs", ui_prefix="/ui")` 额外暴露
`GET /flows`、`POST /runs`（入队并返回 202）、信号、暂停/恢复/取消、失败 Stage 重试、状态注入与内置最小控制台
`GET /ui`（观察运行/Stage/Job 状态与错误，执行重试、暂停/恢复/取消与发送 signal；`ui_prefix=None` 可关闭）。
只想要控制路由时也可以直接用
`crawlflow.control.fastapi.build_router(control=ControlPlane(store=store))`；未安装 FastAPI 时核心执行不受影响。
详见[控制面与重试](../guides/control-plane.md)。

## 7. 生命周期钩子

Flow / Stage / Job 都可以挂 `on_start` / `on_end` / `on_error`。Flow 钩子接收 `RunSnapshot`：

```python
from crawlflow import Flow, Hooks, RunSnapshot

hooks = Hooks()

@hooks.on_start
def flow_started(snapshot: RunSnapshot) -> None:
    print("start", snapshot.run_id)

@hooks.on_end
def flow_ended(snapshot: RunSnapshot) -> None:
    print("end", snapshot.status.value)

flow = Flow(name="demo", entry=Collect(), hooks=hooks)
```

Stage / Job 钩子用同一套 API，`Stage(hooks=...)` 或类体内声明 `hooks = Hooks()`；类体内第一个参数为
`self` 的 `@job` 方法与钩子方法会绑定到 Stage 实例：

```python
class Login(Stage[TaskState]):
    name = "login"
    hooks = Hooks()

    @hooks.on_error
    def report(self, ctx: Context[TaskState], error: BaseException) -> None:
        log.warning("%s/%s failed: %s", self.name, ctx.job, error)

    @job(name="session")
    def session(self, ctx: Context[TaskState]) -> None:
        ctx.state["cookies"] = open_session(self.name)

    jobs = (session,)
```

同一钩子位可叠加多个监听器（按注册顺序执行）；`Hooks` 支持 `remove(kind, fn)` / `clear(kind=None)`，运行期
也可增删。钩子异常始终严格：任一监听器抛错即停止该槽位并进入该层失败/重试路径。`on_start` / `on_end` 是
执行环节，钩子对 `state` 的写入随结果一起提交；`on_error` 只在最终失败/中断时触发一次，其写入随失败/中断快照
提交。Job 的 `on_error` 在 `on_error="skip"` 的 Job 最终失败时也会触发，但不触发 Stage 的 `on_error`。
Flow 的 `on_start` 仅在首次运行时触发，`on_end` 仅成功提交前触发，暂停/取消不触发 Flow 钩子。
Stage 钩子中 `ctx.job` 为 `None`、`ctx.job_attempt` 为 `0`，`ctx.attempt` 是 Stage 的访问计数。
完整时点与语义见 [Stage 契约](../guides/stages.md#生命周期钩子)。

## 下一步

- 完整执行语义（后继计划、Job 计划与并行组、失败语义、Job 级续跑、重试/超时、process 后端、wait/signal、
  清理、协调、钩子）：[Stage 契约](../guides/stages.md)
- 选择持久化后端：[状态存储](../guides/state-stores.md)
- 字段级签名：[Python API](../reference/python-api.md)
