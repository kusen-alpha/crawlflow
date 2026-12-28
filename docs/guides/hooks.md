# 生命周期钩子

Flow / Stage / Job 三层各有 `on_start` / `on_end` / `on_error` 生命周期钩子。本页给出钩子的完整语义：多监听器、
运行期增删、执行链与失败传播、三层触发时点。钩子的定义方式与类内绑定规则见
[Stage 契约](stages.md#类内-job-与-self)，快速示例见 [第一个流程](../getting-started/quickstart.md)，
事件时点见 [状态机与事件](../reference/state-machine.md)。

> 示例中的 `log`、`fetch_page`、`on_flow_start`、`flush_metrics` 等为业务占位函数。

## 监听器与运行期增删

`Hooks` 为 Flow / Stage / Job 三层提供 `on_start` / `on_end` / `on_error`。每个钩子位支持多个监听器：
叠加装饰器按注册顺序追加，构造参数可传单个可调用对象或序列；同一钩子位重复登记同一函数抛
`FlowConfigError`。`remove(kind, fn)` 与 `clear(kind=None)` 可在运行期增删监听器（`kind` 取 `"start"` /
`"end"` / `"error"`；每次触发取监听器快照，修改只影响之后的触发）。定义构造时校验签名、Flow 构建期复核；每个 `Stage` 实例
持有独立副本。

```python
from crawlflow import Hooks, Job, Stage, job

hook = Hooks()

@hook.on_start
def before(ctx: Context[TaskState]) -> None:
    log.info("start %s/%s", ctx.run_id, ctx.stage)

@hook.on_error
def failed(ctx: Context[TaskState], error: BaseException) -> None:
    log.warning("failed: %s", error)

job_hook = Hooks(on_end=lambda ctx: log.info("job %s done", ctx.job))

stage = Stage(name="fetch", jobs=(Job(fetch_page, hooks=job_hook),), hooks=hook)
flow = Flow(name="demo", entry=stage, hooks=Hooks(on_start=on_flow_start))
```

类体内也可以先声明 `hooks = Hooks()`，再用 `@hooks.on_start` 装饰带 `self` 的方法；绑定规则与类内 Job
相同，每个实例获得独立副本。

## 执行链与失败传播

多个监听器按注册顺序执行，也能在运行期增删；`on_start` / `on_end` 共享同一个 `Context`，写入随本次结果
提交：

```python
hooks = Hooks()

@hooks.on_start
def first(ctx: Context[TaskState]) -> None:
    ctx.state.setdefault("trace", []).append("start:1")

@hooks.on_start
def second(ctx: Context[TaskState]) -> None:
    ctx.state["trace"].append("start:2")   # 能看到 first 的写入

hooks.remove("start", second)              # 之后的触发只调用 first
# hooks.clear("end")                       # 也可清空单个槽位；clear() 清空全部
```

`on_error` 只在最终失败/中断时触发一次；Job / Stage 的 `on_error` 收到 `BaseException`，Flow 钩子接收
`RunSnapshot`，失败错误参数为字符串：

```python
from crawlflow import Hooks, RunSnapshot

flow_hooks = Hooks()

@flow_hooks.on_start
def prepare(snapshot: RunSnapshot) -> None:
    snapshot.state["started"] = True       # 随首次运行提交

@flow_hooks.on_error
def report(snapshot: RunSnapshot, error: str) -> None:
    log.error("run %s failed: %s", snapshot.run_id, error)

flow = Flow(name="demo", entry=stage, hooks=flow_hooks)
```

`async def` 钩子同样受支持，复用引擎的异步执行通道（在调用线程的事件循环中运行，不单独设超时）：

```python
job_hooks = Hooks()

@job_hooks.on_end
async def flush(ctx: Context[TaskState]) -> None:
    await flush_metrics(ctx.run_id, ctx.job, ctx.job_attempt)
```

钩子的异常**始终严格**：任一监听器抛错即停止该槽位剩余监听器，并按该层既有失败/重试路径传播；
没有 `strict` 开关。`on_start` / `on_end` 是执行环节，`on_error` 只做失败收尾（详见下表）。

## 分层时点与语义

| 层 | 入参 | `on_start` / `on_end` | `on_error` |
| --- | --- | --- | --- |
| Job | `Context`（`ctx.job` / `ctx.job_attempt` 已填） | 每次尝试前 / 业务成功后 | 仅最终失败/中断一次 |
| Stage | `Context`（`ctx.job=None`、`ctx.job_attempt=0`、`ctx.attempt` 为 Stage 访问计数） | 每次 Stage 执行前 / 成功后 | 仅最终失败/中断一次 |
| Flow | `RunSnapshot` | 首次运行开始前 / 仅成功提交前 | 仅失败终态提交前 |

- **统一执行链**：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件。`on_start` / `on_end` 是执行环节：
  监听器共享同一个活 `Context`（前一个监听器的写入对后一个可见）；全部通过后，钩子写入随本次结果一起提交
  （Stage `on_start` / `on_end` 写入合并进工作副本；Job 钩子写入随 Job 结果合并）。任一监听器抛错则按该层
  既有失败/重试路径处理，不提交成功结果。
- **事件顺序**：Stage / Job 的 `on_start` 全部通过后、业务执行前才发出对应的 `*_started` 事件；成功结果
  在 `on_end` 通过并提交后发出 `*_succeeded` / `*_finished`；`on_start` 失败时不发对应 `*_started`。
- **`on_error`**：只在最终失败/中断时触发一次（中间失败重试不触发）；在失败快照提交与失败事件之前执行，
  其写入随失败/中断快照提交；自身异常只记日志，不覆盖原始错误，不重试也不再触发钩子；同一槽位部分监听器
  失败时，该槽位的写入整体回滚。
- **Flow 语义**：`on_start` 只在 Run 首次运行触发（`resume` 不重触发）；其失败使 Run 以钩子错误落盘为
  `failed` 且不执行任何 Stage。`on_end` 仅 `succeeded` 提交前触发，失败会把 Run 改为 `failed`（错误为钩子
  错误）并走 Flow `on_error`，钩子写入不泄漏。`on_error` 仅 `failed` 终态前触发，错误参数是
  `snapshot.error` 字符串（`snapshot.status == "failed"`）。`paused` / `cancelled` 不触发 Flow 任何钩子
  （取消不触发 `on_end`）。
- **特殊失败**：Job / Stage 的 `RunInterrupted` 最终中断触发各自 `on_error` 一次；`on_error="skip"` 的 Job
  最终失败会触发该 Job 的 `on_error`，但不会触发 Stage 的 `on_error`。
- **sync/async**：同步函数直接调用；`async def` 复用引擎的异步通道执行，不单独设超时。
- **线程**：Flow 钩子在驱动线程（`run` / `resume` 调用方）执行；Stage / Job 钩子在 Stage 任务线程执行
  （thread 后端）或在 process 子进程内执行（process 后端）。

