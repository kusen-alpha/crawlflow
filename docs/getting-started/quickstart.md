# 第一个流程

用三段 Stage 跑通一条带并行的流程，再演示 Stage 内 Job 计划、失败续跑、暂停/注入/恢复与控制面重试。

## 1. 定义状态

`state` 只放可序列化的值；session、浏览器等活对象放进 `runtime`（用 `ctx.acquire` 惰性获取）。

```python title="demo_flow.py"
from typing import TypedDict


class TaskState(TypedDict, total=False):
    task_id: str
    cookies: dict[str, str]
    rows: list[dict]
    uploaded: bool
```

## 2. 定义 Stage 与 Job

```python
from crawlflow import Context, RetryPolicy, Stage, job, parallel


class Collect(Stage[TaskState]):
    name = "collect"
    timeout = 600
    retry = RetryPolicy(max_attempts=2, backoff=3.0)
    next_stages = ("parse", "upload")

    @job(name="session")
    def session(self, ctx: Context[TaskState]) -> None:
        session = ctx.acquire("session", open_session)   # 每次运行最多构建一次
        ctx.state["cookies"] = fetch_cookies(session)

    jobs = (session,)


class Parse(Stage[TaskState]):
    name = "parse"

    @job(name="rows")
    def rows(self, ctx: Context[TaskState]) -> None:
        ctx.state["rows"] = parse(ctx.state["cookies"])

    jobs = (rows,)


class Upload(Stage[TaskState]):
    name = "upload"
    on_error = "skip"
    concurrency = 2

    @job(name="upload_main", timeout=60)
    def upload_main(self, ctx: Context[TaskState]) -> None:
        upload(ctx.state["cookies"], bucket="main")
        ctx.state["uploaded"] = True

    @job(name="upload_backup", timeout=60, required=False)
    def upload_backup(self, ctx: Context[TaskState]) -> None:
        upload(ctx.state["cookies"], bucket="backup")

    jobs = parallel(upload_main, upload_backup)
```

`collect` 成功才提交 `state`，并通过 `next_stages` 指向 `parse` 与 `upload`，因此两者**并行**执行；`upload`
里的两个 Job 并行，`upload_backup` 失败只记录在 Job 摘要里。`state` 是共享的普通字典：引擎不校验
键是否存在，并行写同一键按提交顺序合并（last-writer-wins），形状由 `TaskState` 表达。

## 3. 构建并运行

```python
from crawlflow import Flow, SQLiteStateStore

flow = Flow(name="demo", entry=("collect",), stages=[Collect(), Parse(), Upload()])
store = SQLiteStateStore("runs.db")
engine = flow.build(store=store)

snapshot = engine.run(run_id="task-1", initial_state={"task_id": "task-1"})
print(snapshot.status.value)   # succeeded
print(dict(snapshot.state))    # {'task_id': ..., 'cookies': {...}, 'rows': [...], 'uploaded': True}
print(snapshot.stages["upload"].jobs["upload_backup"].status)   # failed（required=False 不拖垮 Stage）
```

一次运行的生命周期（并行分支并发推进）：

```mermaid
flowchart LR
    A[run_started] --> B[collect]
    B --> C[parse]
    B --> D[upload]
    C --> E{全部满足?}
    D --> E
    E -- 是 --> F[run_succeeded]
    E -- 某分支 abort 失败 --> G[run_failed]
```

## 4. 失败与续跑

失败 Stage 不会被自动重排，其下游保持 `pending`，其余并行分支继续跑完，运行判 `failed`。
重新执行失败分支有两条路径：

```python
# 直接对引擎：先用控制面把失败 Stage（及其下游）重置并置为 running，再 resume
from crawlflow import ControlPlane

ControlPlane(store=store).retry(run_id="task-2", stage="collect")
snapshot = engine.resume(run_id="task-2")
```

> `engine.resume` 对 `succeeded` / `failed` / `cancelled` 直接返回不执行；要让失败的运行继续，必须先用
> `ControlPlane.retry` 重置失败 Stage（会把运行置回 `running` 并入队一条指令）。

Stage 重试默认 `retry_unfinished=True`：已成功 Job 不重跑，从落盘的 Stage 工作副本续跑；
`retry(..., mode="all")` 或 `retry_unfinished=False` 强制整段重跑。

## 5. 暂停 → 注入 → 恢复

长循环里调用 `ctx.checkpoint()`，暂停/取消即在该点生效（Job 记回 `pending`，Stage 回到 `pending`，
已完成 Job 的产物保留）：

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
control.pause(run_id="task-3")                       # -> paused
control.inject(run_id="task-3", state={"hint": 1}, expected_version=5)   # 版本不符 409
control.resume(run_id="task-3")                      # -> running，入队 START
```

## 6. 控制面与后台执行

```python
from fastapi import FastAPI

from crawlflow import App
from crawlflow.control.fastapi import build_router

app = FastAPI()
app.include_router(build_router(control=ControlPlane(store=store)))   # /runs/...
```

常驻服务更推荐 `App`，它把 worker 池、注册表与执行器都装配好，`router()` 额外暴露
`GET /flows` 与 `POST /runs`。详见[控制面与重试](../guides/control-plane.md)。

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

flow = Flow(name="demo", entry=("collect",), stages=[Collect(), Parse(), Upload()], hooks=hooks)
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
执行环节，钩子对 `state` 的写入随结果一起提交；`on_error` 只在最终失败/中断时触发一次，其写入随失败快照
提交。Flow 的 `on_start` 仅在首次运行时触发，`on_end` 仅成功时触发，暂停/取消不触发 Flow 钩子。完整时点与
语义见 [Stage 契约](../guides/stages.md#生命周期钩子)。

## 下一步

- 完整执行语义（Job 计划、并行、环回、失败、子 Run、协调、暂停）：[Stage 契约](../guides/stages.md)
- 选择持久化后端：[状态存储](../guides/state-stores.md)
- 字段级签名：[Python API](../reference/python-api.md)
