# Stage 与 Job 契约

crawlflow 的概念只有四层：**App** 管理 Flow、运行实例、控制面与 UI；**Flow** 是入口 Stage 加
`next_stages` 后继计划（元组串行、`parallel(...)` 并行）；**Stage** 管理一份有序 Job 计划（串行 Job + `parallel(...)` 组）；**Job** 才是真正的执行逻辑。

## 定义方式

一个 Stage 是一份**有序 Job 计划**。常见写法：

- `Stage(jobs=...)`：显式构造，可传 `Job`、`parallel(...)` 或它们的元组，适合按配置拼装；
- 继承 `Stage` 并声明类属性 `jobs`；
- 在 `Stage` 子类体内用 `@job` 定义带 `self` 的方法（见[类内 Job 与 self](#类内-job-与-self)）；
- `@stage`：单 Job Stage 的简写；
- `@job`：把函数包成一个 `Job`，供上面的 `jobs` 使用；
- 直接把普通可调用对象作为 `Flow(entry=...)` 或 `next_stages` 目标会规范化为单 Job 的 `FunctionStage`。

```python
from typing import TypedDict


class TaskState(TypedDict):
    payload: dict
    rows: list[dict]
```

```python
from crawlflow import Context, RetryPolicy, Stage, job, parallel, stage


class Parse(Stage[TaskState]):
    name = "parse"

    @job(name="rows", timeout=300, retry=RetryPolicy(max_attempts=1))
    def rows(self, ctx: Context[TaskState]) -> None:
        ctx.state["rows"] = parse(ctx.state["payload"])

    jobs = (rows,)


@job(name="page_1", timeout=60)
def page_1(ctx: Context[TaskState]) -> None:
    fetch(ctx, page=1)


@job(name="page_2", timeout=60, on_error="skip")
def page_2(ctx: Context[TaskState]) -> None:
    fetch(ctx, page=2)


Fetch = Stage(
    name="fetch",
    jobs=parallel(page_1, page_2, max_workers=2),
)


@stage(name="upload")
def upload(ctx: Context[TaskState]) -> None:
    send(ctx.state["payload"])
```

上面的 `parse`、`fetch`、`upload` 用 `next_stages` 组成后继计划后按声明顺序执行，
`fetch` 成功后才轮到 `upload`；`fetch` 内部先尝试 `page_1` 与 `page_2` 组成的并行组（`max_workers=2`
允许两者重叠，`page_2` 失败只记录）。`@stage` 的简写不接受 Job 级 `timeout` / `retry` / `on_error`；
需要这些配置时请使用 `@job` + `Stage(jobs=...)` 或 `Stage` 子类。

## Flow 与后继计划

计划由“入口 Stage + 每个 Stage 的 `next_stages`”声明，Flow 不接收整个 Stage 列表。`next_stages` 必须写成
**类属性或实例属性（值），不能写成方法**；被引用的 Stage 需要先定义，或先构造再赋值：

```python
from crawlflow import Flow, Stage, job, parallel


@job(name="prepare")
def prepare(ctx: Context[TaskState]) -> None:
    ctx.state["ready"] = True


@job(name="parse_rows")
def parse_rows(ctx: Context[TaskState]) -> None:
    ctx.state["rows"] = parse(ctx.state["payload"])


@job(name="report")
def report(ctx: Context[TaskState]) -> None:
    send(ctx.state["rows"])


class Parse(Stage[TaskState]):
    name = "parse"
    jobs = (parse_rows,)


class Report(Stage[TaskState]):
    name = "report"
    jobs = (report,)


class Fanout(Stage[TaskState]):
    name = "fanout"
    jobs = (prepare,)
    next_stages = parallel(Parse, Report, max_workers=2)   # 两条后继分支并发推进


flow = Flow(name="demo", entry=Fanout())
```

也可以在构造后将实例属性赋值（适合循环引用或动态装配）：

```python
parse = Parse()
fetch = Fetch()
parse.next_stages = (fetch,)       # 与类属性等价
flow = Flow(name="demo", entry=parse)
```

`Flow(name=..., entry=..., policies=(), hooks=None)`：

- `entry` 必填，可以是 `Stage` 实例、`Stage` 子类（自动实例化）或普通可调用对象（自动包装为
  `FunctionStage`）；计划从 `entry` 出发沿 `next_stages` 展开；
- `next_stages` 默认空（叶子 Stage）。值可以是单个目标、元组（按声明顺序串行）、`parallel(...)` 组
  （组内 Stage 并发，上限由组自身的 `max_workers` 指定，`None` 表示全部同时启动）或它们的混合元组；目标可以是
  `Stage` 实例、`Stage` 子类或普通可调用对象。每个 Stage 的 `next_stages` 继续展开自己的分支，因此整体是一棵
  Stage 计划树；
- 同一 Flow 内 Stage 名称必须唯一，且不能重复引用同一 Stage 或形成环；构建期解析整棵计划，违约抛
  `FlowConfigError`；
- 元组项按顺序推进：前一项的整棵子树完成后才启动下一项；`parallel(...)` 组的全部成员（含各自子树）
  完成后，计划才继续；
- Flow 的 `policies` 是围绕每个 Stage 申请的协调策略元组；`hooks` 是 Flow 级生命周期钩子；
- Flow 构建后冻结所有 Stage 的属性（再赋值抛 `FlowConfigError`），但 `hooks` 不冻结，运行期仍可增删监听器。

`Flow.describe()` 按计划顺序列出 Stage、Job 与直接后继：

```pycon
>>> print(flow.describe())
flow 'demo' stages=(parse, fetch, upload)
  parse  jobs=(rows)  next=(fetch)
  fetch  jobs=(page_1, page_2)
  upload  jobs=(upload)
```

`Flow.build(store=..., executor=None, sleep=None, clock=None, run_lease=30.0, defer_retries=False)` 返回
`Engine`：`store` 必填；`executor` 省略时自行创建；`sleep` / `clock` 可注入用于测试；`run_lease` 默认 30 秒，
传 `None` 关闭运行租约（脚本化单写入者用法）；`defer_retries=True` 让 `backoff > 0` 的重试持久化
`retry_at` 并让出 worker（`App` 默认启用）。

引擎按计划推进：

- 串行步骤按声明顺序取**第一个可运行的 `pending` Stage**；`parallel(...)` 组按组自身的 `max_workers`
  （`None` 不限）并发启动多个 Stage；
- Stage 完成后才进入后继计划的下一项；整棵计划全部 `succeeded` 后运行 `succeeded`；
- 任一 Stage 为 `failed` 时，不再启动新的 Stage；并行组中已在运行的兄弟 Stage 会先跑完，随后运行判
  `failed`（错误取首个失败 Stage），未启动的 Stage 保持 `pending`；
- 所有 Stage 都出现在快照与控制面中，没有可见性过滤。

`Job` / `Stage` / `Hooks` 在构造时先校验自身字段与监听器签名（类体里尚未绑定的方法按含 `self` 的形态
放行）；`Flow(...)` 构建期对已绑定定义复核一遍，并检查跨 Stage 结构（违约抛 `FlowConfigError`）：

1. Flow 名称非空字符串、`entry` 可规范化为 Stage；计划沿 `next_stages` 展开，Stage 名称非空且同一 Flow 内唯一；
   出现环、重复 Stage、空并行后继组或把 `next_stages` 写成方法抛 `FlowConfigError`；Flow 的 `policies` 为
   `Policy` 序列、`hooks` 为 `Hooks` 实例；
2. Stage `executor` 为 `Backend` 或 `"thread"` / `"process"`（构造期归一化为 `Backend`）；`policies` 为 `Policy` 元组；`parallel(...)` 组的
   `max_workers` 为 `None` 或正整数（拒绝 `bool` 与 `0`）；`hooks` 为 `Hooks` 实例且监听器签名可接受对应入参；
3. Job 计划非空，条目只能是 `Job` 或非空 `parallel` 组；Job 名非空且同一 Stage 内唯一；`timeout` 为正数或
   `None`；`retry` 为 `RetryPolicy`；`on_error` 为 `OnError`（`"abort"` / `"skip"`）；`executor` 为
   `None` / `Backend` / `"thread"` / `"process"`；process Stage 内禁止显式 process Job（禁止嵌套进程）；
4. Job 可调用对象必须能接受 1 个参数（`Context`）；Flow / Stage / Job 钩子签名匹配（`on_start` / `on_end`
   1 个参数，`on_error` 2 个参数）；同一钩子位重复登记同一监听器、非可调用监听器、未知钩子 kind 抛
   `FlowConfigError`；
5. process 定义（process Stage / Job 的函数与钩子，以及跨进程传递的 runtime 回调）必须可按模块路径
   pickle 还原，否则抛 `FlowConfigError`；
6. 非法 `on_error` 值在构造 `Job` / `@job` 时即抛 `FlowConfigError`；`RetryPolicy` 的 `max_attempts < 1`
   或 `backoff < 0` 抛 `ValueError`。

## 执行模型

- **串行步骤**：`jobs` 按声明顺序执行；一个 Job 正常返回后，它写入的状态才并入 Stage 工作副本。
- **并行分组**：`parallel(a, b, ...)` 是一个步骤。组内 Job 并发运行，并发数 = `min(max_workers, 待运行 Job 数)`；
  `max_workers=None`（默认）时组内全部同时启动，`max_workers=1` 退化为按声明顺序串行。
- **工作副本**：每个 Job 从 Stage 当前工作副本的深拷贝出发；成功后把**变化的键**合并回去，删除的键同样生效。
- **同键写入**：同一并行组内两个 Job 写同一个 `state` 键（或一个删除、另一个写入）按提交顺序合并，
  后完成的覆盖先完成的（last-writer-wins），不报错；不同组、串行步骤之间同理。
- **组内失败**：`on_error="abort"` 的 Job 失败时，**组内已启动的 Job 跑完、未启动的不再启动**，后续组不再启动，Stage 失败；
  `on_error="skip"` 的失败只写入 Job 摘要并继续执行后续 Job。详见[Job 失败语义](#job-失败语义)。
- **返回值**：Job 的返回值不改变流程控制（不会跳到其他 Stage）；若返回 awaitable 会被等待执行。

```python
@job(name="prepare")
def prepare(ctx: Context[TaskState]) -> None:
    ctx.state["pages"] = [1, 2]


@job(name="page_one")
def page_one(ctx: Context[TaskState]) -> None:
    ctx.state["page_1"] = fetch(ctx.state["url"], page=1)


@job(name="page_two")
def page_two(ctx: Context[TaskState]) -> None:
    ctx.state["page_2"] = fetch(ctx.state["url"], page=2)


@job(name="save")
def save(ctx: Context[TaskState]) -> None:
    store_page(ctx.state["page_1"], ctx.state["page_2"])


stage = Stage(
    name="fetch",
    jobs=(
        prepare,                                    # 第 1 步：串行
        parallel(page_one, page_two, max_workers=2),  # 第 2 步：组内并行
        save,                                       # 第 3 步：前两组都完成后执行
    ),
)
```

同步函数与 `async def` 可以混排（`@stage`、`Stage` 类方法、`Job` 都支持）。`async def` 在**调用线程**的私有
asyncio 事件循环中执行；如果当前线程已经运行着 asyncio 事件循环，则不能直接运行 async Stage / Job
（抛 `CrawlflowError`），请改用同步实现或把引擎放到工作线程。**0.7 不提供 gevent 自动适配**：
不检测 gevent monkey-patch，也不会在 gevent 环境下内联切换事件循环。

## Stage 与 Job 配置

| Stage 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `name` | 必填，非空且同一 Flow 内唯一 | Stage 标识，也是控制面路径参数 |
| `jobs` | 必填，至少一个 `Job` / `JobGroup`；序列用元组，单个步骤也可直接传入 | 有序 Job 计划 |
| `next_stages` | `()` | 后继计划：单个 Stage、元组（串行）或 `parallel(...)`（并行）；必须是值，不能是方法 |
| `policies` | `()` | 围绕本 Stage 每次执行申请的协调策略（`Policy` 元组） |
| `hooks` | `None` | Stage 级生命周期钩子，见[生命周期钩子](#生命周期钩子) |
| `executor` | `Backend.THREAD` | 执行后端：`thread` 或 `process`（整次 Stage 执行在子进程运行）；接受 `Backend` 或同名字符串，构造期归一化 |

| Job 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `name` | 函数名；`@stage` 用 Stage 名 | 同一 Stage 内唯一，出现在 `JOB_*` 事件与快照摘要中 |
| `timeout` | `None`（不限） | 单次 Job 尝试超时（秒）；超时抛 `StageTimeoutError` 并按失败处理 |
| `retry` | `RetryPolicy(max_attempts=1, backoff=0.0)` | Job 自身重试；`max_attempts` 含首次尝试 |
| `on_error` | `OnError.ABORT`（`"abort"`） | 失败策略：`"abort"` 中止 Stage/Run，或 `"skip"` 记录失败并继续；见[Job 失败语义](#job-失败语义) |
| `hooks` | `None` | Job 级生命周期钩子，见[生命周期钩子](#生命周期钩子) |
| `executor` | `None` | 执行后端：`None` 继承 Stage；`thread` 强制线程；`process` 表示该 Job 每次尝试进入子进程（接受 `Backend` 或同名字符串，构造期归一化）；thread Stage 下可用，process Stage 内显式 `process` 在构造期被拒绝 |

```text
FunctionStage(fn, *, name=None, policies=(), hooks=None, executor=Backend.THREAD)

@stage(name=None, policies=(), hooks=None, executor=Backend.THREAD)

Job(fn, *, name=None, timeout=None, retry=None, on_error=OnError.ABORT, hooks=None, executor=None)

@job(name=None, timeout=None, retry=None, on_error=OnError.ABORT, hooks=None, executor=None)

parallel(*items, max_workers=None)
```

`max_workers` 属于 `parallel(...)` 组本身，不是 Stage 属性：`None`（默认）同时启动组内全部条目，正整数封顶，
`1` 按声明顺序串行；多个组各自独立配置。全部传 `Job` 时得到 Job 组，全部传 Stage 定义（实例、子类或可调用对象）
时得到后继组，混传或空组抛 `FlowConfigError`。

Job 用 `on_error="skip"` 表达非关键步骤，默认 `on_error="abort"` 表达必需步骤；Stage 本身没有超时、
重试或失败策略字段。`@stage(name=...)` 生成单 Job Stage，该 Job 名称取 Stage 名；它不接受 Job 级
`timeout` / `retry` / `on_error`，需要这些配置时请用 `@job` + `Stage(jobs=...)` 或 `Stage` 子类。
`on_error` 接受 `OnError` 枚举或字符串 `"abort"` / `"skip"`，其它值抛 `FlowConfigError`；同理 `executor`
接受 `Backend` 枚举或同名字符串，构造期统一归一化为 `Backend`，非法值当场抛 `FlowConfigError`。

## 执行后端：thread 与 process

```python
import os

from crawlflow import Context, Hooks, Job, Stage, job


def isolated_step(ctx: Context[TaskState]) -> None:   # 必须可按模块路径导入还原
    ctx.state["pid"] = os.getpid()


def stage_start(ctx: Context[TaskState]) -> None:
    ctx.state["stage_started"] = True


@job(name="single", executor="process")              # thread Stage 里的单 Job 进程隔离
def single(ctx: Context[TaskState]) -> None:
    ctx.state["pid"] = os.getpid()


isolated = Stage(name="isolated", jobs=(single,))     # Stage 默认 thread
whole = Stage(                                       # 整次 Stage 执行在子进程
    name="whole",
    jobs=(Job(isolated_step, name="step"),),
    executor="process",
    hooks=Hooks(on_start=stage_start),                # process 钩子也须可导入
)
```

- **两级进程后端**：
  - `Stage(executor="process")`：整次 Stage 执行（Job 计划、Stage / Job 钩子、Job 重试）在同一个 spawn
    子进程内运行；Job 的 `timeout` 在子进程内执行，Job 失败按 `retry` / `on_error` 在子进程内处理，最终
    Stage 快照、state 差分、事件、等待与清理结果经 IPC 回传父 Engine。该请求本身没有父进程侧的 Stage 级硬超时。
  - `Stage(executor="thread")`（默认）+ `Job(executor="process")`：Stage 仍在父进程线程执行，该 Job 每次
    尝试（含该次尝试的 Job `on_start` / `on_end` 钩子）作为进程池任务进入子进程；Job 的 `timeout` 由父进程
    侧进程池执行，到期 `terminate → kill` 并抛 `StageTimeoutError`，按普通 Job 失败进入 `retry` /
    `on_error`。
  - `Job(executor=None)` 继承所在 Stage；`Stage.executor="process"` 内显式 `Job(executor="process")` 属于
    嵌套进程，在 `Flow` 构建期抛 `FlowConfigError`。
- **构建期校验**：process 定义（Stage / Job 的函数与钩子，以及跨进程传递的 `ctx.acquire` `factory` /
  `dispose` 与 `on_cleanup` 回调）必须可按模块路径导入、可被 pickle 还原（不能是 lambda、闭包、局部类/函数），
  否则 `Flow(...)` 构建期抛 `FlowConfigError`。
- **runtime 与清理**：process 执行时 `ctx.runtime` 初始为空，`ctx.acquire` 在子进程内惰性创建，不读取也不
  回写父进程 runtime；thread 后端保持 Run 内共享语义。子进程作用域在正常结束、异常、等待挂起退出前执行
  LIFO 清理并随结果回传事件；超时或强杀不保证清理回调执行（由操作系统回收进程）。
- **IPC 边界**：子进程只运行业务尝试，通过 IPC 向父进程回传事件、Job 摘要、state 差分、等待/信号确认与
  清理结果；所有落盘、CAS、租约与终态事件仍由父 Engine 完成。自定义事件与 `log_context` 字段同样
  传入/传回子进程。
- **超时 / 取消 / 暂停 / 崩溃**：process 任务超时为硬截止，到期 `terminate → kill` 并抛
  `StageTimeoutError`；`cancel` 先设置协作标志并在 `cancel_grace` 内等待 `ctx.checkpoint()` / 边界响应，
  超时强杀并转成 `RunInterrupted`；`pause` 只发协作标志，不设宽限强杀。子进程崩溃/非正常退出转成
  `ProcessExecutionError`，按普通 Job / Stage 失败与重试语义处理。`ctx.wait` 挂起时子进程先执行清理再退出，
  恢复时由新子进程重建 runtime。
- **进程池配置**：`Executor(max_workers=8, process_workers=1, max_tasks_per_child=None, cancel_grace=5.0)`
  固定使用 spawn（Windows 兼容）；每个子进程同时执行一个任务，达到 `max_tasks_per_child` 后回收并在下次
  任务时补位。`max_workers` 控制线程池并发，`process_workers` 控制进程池并发。

## 类内 Job 与 self

`@job` 可以直接写在 `Stage` 子类体内。第一个参数名为 `self` 的类内方法会在实例化时绑定到该 Stage
实例，可以像普通方法一样读取 Stage 配置：

```python
from crawlflow import Context, Stage, job, parallel


class Fetch(Stage[TaskState]):
    name = "fetch"
    host = "https://example.test"

    @job(name="page_1", timeout=60)
    def page_1(self, ctx: Context[TaskState]) -> None:
        fetch(ctx, host=self.host, page=1)

    @job(name="page_2", timeout=60, on_error="skip")
    def page_2(self, ctx: Context[TaskState]) -> None:
        fetch(ctx, host=self.host, page=2)

    jobs = parallel(page_1, page_2, max_workers=2)
```

规则：

- 只绑定**第一个参数名为 `self`**、且函数确实属于该类（按 MRO 的函数身份或限定名识别）的方法；
  模块级函数、类内 lambda、之后被重新赋值的同名函数都不绑定。
- `@job` 放在最外层，可与 `@staticmethod` 组合（`staticmethod` 不绑定）；`classmethod` 明确拒绝并抛
  `FlowConfigError`。
- 子类继承的类内 Job / 钩子同样绑定到子类实例。
- 绑定发生在 `Stage` 实例化时；每个实例获得类体 `Hooks` 与全部 `Job` 的独立副本（无 `self` 的静态/模块级
  Job 也会复制为实例专属 `Job`）。`Flow` 构建后 Stage **属性**只读，但 `hooks` 不冻结，运行期仍可增删监听器。

## 生命周期钩子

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

`on_error` 只在最终失败/中断时触发一次；Job / Stage 的 `on_error` 收到 `BaseException`，Flow 钩子拿到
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

## Job 失败语义

Job 是失败策略的唯一配置层。`on_error` 接受 `OnError.ABORT` / `OnError.SKIP` 或字符串 `"abort"` /
`"skip"`，非法值在构造 `Job` 时抛 `FlowConfigError`。

- **`on_error="abort"`（默认，必需 Job）**：Job 在其 `retry` 耗尽后仍失败 → Job 记为 `failed`，触发该 Job
  的 `on_error`（若有）；**组内已启动的 Job 会跑完、未启动的不再启动**，后续 Job 组与串行步骤不再启动；Stage 记为 `failed`，运行最终
  记为 `failed`，不再启动新 Stage，未启动的 Stage 保持 `pending`。失败 Stage 的工作副本不并入已提交 `state`（但保存为
  `partial_state` 供续跑），Stage `on_error` 在最终失败时触发一次，其写入随失败快照提交。
- **`on_error="skip"`（非关键 Job）**：Job 记为 `failed`（保留错误与尝试次数），触发该 Job 的 `on_error`
  （若有）；后续 Job 继续执行，Stage 最终可以 `succeeded`，运行也不会因此失败；不触发 Stage 的
  `on_error`。失败记录仍出现在 `JobSnapshot` 与 `job_failed` 事件中（`data["on_error"] == "skip"`）。
- **状态取值**：Stage 状态只有 `pending` / `running` / `succeeded` / `failed` 四种，没有 skipped 状态。
- **错误来源**：
  - 业务异常、Job 超时（`StageTimeoutError`）、process 崩溃（`ProcessExecutionError`）、等待超时重跑
    （`WaitTimeoutError`）都先进入该 Job 的 `retry`，耗尽后按 `on_error` 处理；
  - Job 钩子异常同样按失败路径处理：`on_start` / `on_end` 抛错视为该次尝试失败并进入 `retry`；
    `on_error` 自身异常只记日志，不覆盖原始错误、不再重试；
  - `RunInterrupted` 是协作式中断：不计为失败，Job 记回 `pending`、Stage 重置为 `pending`，已完成 Job 与
    `partial_state` 保留；Job / Stage 的 `on_error` 在最终中断时各触发一次（写入随中断快照提交）。

```python
@job(name="upload_main")
def upload_main(ctx: Context[TaskState]) -> None:
    upload(ctx.state["rows"], bucket="main")


@job(name="upload_backup", on_error="skip")
def upload_backup(ctx: Context[TaskState]) -> None:
    upload(ctx.state["rows"], bucket="backup")


stage = Stage(
    name="upload",
    jobs=(upload_main, upload_backup),
)
```

`upload_main` 使用默认 `abort`：失败使 Stage 与 Run 失败；`upload_backup` 的失败只写入 Job 摘要，Stage
继续并可以成功。失败 Stage 的重新执行由控制面 `retry` 驱动（只接受 `failed` 的 Stage，重置该 Stage 本身
并重新入队），详见[Job 级续跑](#job-级续跑)与[控制面与重试](control-plane.md#重试规则)。

## 重试与超时

重试与超时都只在 Job 上生效；Stage 没有重试循环，也没有整段 Stage 的总截止时间。

```python
retry = RetryPolicy(max_attempts=3, backoff=5.0)
```

- `max_attempts` 包含首次尝试（`< 1` 抛 `ValueError`）；`backoff` 为两次尝试之间的等待秒数（`< 0` 抛
  `ValueError`）。
- 每次 Job 尝试都累加 `JobSnapshot.attempts`，并让 `ctx.job_attempt` 从 1 递增；重试间隔发出
  `job_retry_scheduled` 事件；尝试耗尽后 Job 记为 `failed`，进入 `on_error` 策略。
- **非阻塞退避**：在 `App` 驱动（`FlowRegistry` 开启 `defer_retries=True`）的引擎中，`backoff > 0`
  不阻塞驱动线程——引擎持久化 `JobSnapshot.retry_at` / `retry_attempt`，Run 转为 `queued` 并入队一条到期
  `START` 指令（`due_at`），到期后重新准入继续；`backoff == 0` 仍在当前驱动内就地重试。直接 `Engine.run`
  （未经 `App`）保留阻塞等待（通过 `sleep`）以兼容脚本用法。
- **Job 超时**：`Job(timeout=...)` 作用于单次尝试。异步 Job 用 `asyncio.wait_for`；同步 Job 在守护线程中
  `join(timeout)`。超时抛 `StageTimeoutError`（消息形如 `stage '...' timed out after ...s`，错误类型名是
  历史保留），该次尝试失败并进入 `retry` / `on_error`。
- **进程后端**：`Stage(executor="process")` 的 Job 超时在子进程内按上述规则执行；thread Stage 里的
  `Job(executor="process")` 由父进程侧进程池超时执行，到期终止/强杀子进程并抛 `StageTimeoutError`，
  同样进入 Job `retry` / `on_error`。
- 同步函数本身无法被强制终止，超时后可能仍在后台线程跑完；有严格超时要求时优先用 `async def` 或 process
  执行后端。

```python
@job(name="fetch", timeout=5, retry=RetryPolicy(max_attempts=2, backoff=1.0))
def fetch_job(ctx: Context[TaskState]) -> None:
    ctx.state["page"] = fetch(ctx.state["url"])


stage = Stage(name="fetch", jobs=(fetch_job,))
```

每个 Job 的超时互相独立，互不共享预算；Job 超时与重试组合生效（每次尝试各有一次 `timeout` 预算，重试由
`RetryPolicy` 控制）。

## Job 级续跑

Job 级续跑是默认行为：Stage 的工作副本保存为 `partial_state`，各 Job 状态保存在 `jobs` 快照。恢复或重试时
跳过已 `SUCCEEDED` 的 Job，从落盘的工作副本继续。

- `StageSnapshot` 字段：`name`、`status`（`pending` / `running` / `succeeded` / `failed`）、`visits`、
  `started_at`、`finished_at`、`error`、`jobs`（`dict[str, JobSnapshot]`）、`partial_state`。
- `JobSnapshot` 字段：`name`、`status`（同为 `StageStatus`）、`attempts`、`started_at`、`finished_at`、
  `error`、`retry_at`、`retry_attempt`。
- `StageSnapshot.visits` 每次 Stage 开始执行时加一（暂停恢复、失败重试导致的重新执行同样累加）；
  `ctx.attempt` 是 Stage 访问计数，`ctx.job_attempt` 是当前 Job 的尝试计数（从 1 起；Stage 级钩子中为 `0`）。
- 暂停/中断时：当前 Job 记回 `pending`，Stage 回到 `pending`，已完成 Job 的结果和 Stage 工作副本保留在
  `partial_state` 与 `jobs` 中；恢复时把 `partial_state` 叠加在当前 `state` 之上（注入产生的新键保留，
  两边都有的键以工作副本为准）。
- `ControlPlane.retry(run_id=..., stage=..., mode=None)`：
  - 只接受状态为 `failed` 的 Stage（其它状态抛 `ConflictError`；未知 Stage 抛 `NotFoundError`）；
  - 只重置该 Stage 自身（没有下游级联），把运行置回 `running`（有准入回调时为 `queued`）并入队一条 `START`
    指令；该 Stage 成功后，后面仍为 `pending` 的 Stage 会沿链继续执行；
  - `mode=None` / `"unfinished"`（默认）：保留已成功 Job 与 `partial_state`，只重跑未完成 Job；
  - `mode="all"`：清空 `partial_state` 与 Job 快照，整段重跑该 Stage；非法 `mode` 抛 `ControlError`。
- `engine.resume` 对 `succeeded` / `failed` / `cancelled` 直接返回不执行；失败的运行需要先用控制面 `retry`
  重置失败 Stage（`ControlPlane.resume` 也可以把 `paused` / `cancelled` 写回 `running` 并入队）。

```python
from crawlflow import ControlPlane, InMemoryStateStore

store = InMemoryStateStore()
engine = flow.build(store=store)
try:
    snapshot = engine.run(run_id="r1")
finally:
    engine.close()

print(snapshot.status.value)                           # failed
print(snapshot.state)                                  # 只含已成功 Stage 的产物
print(snapshot.stages["fetch"].partial_state)          # 失败 Stage 的工作副本
print(snapshot.stages["fetch"].jobs["page_1"].status)  # succeeded
print(snapshot.stages["fetch"].jobs["page_2"].status)  # failed

control = ControlPlane(store=store)
control.retry(run_id="r1", stage="fetch")              # 默认 mode="unfinished"：保留 page_1

engine = flow.build(store=store)
try:
    resumed = engine.resume(run_id="r1")
finally:
    engine.close()
```

## 共享 state

`state` 是一个所有 Stage 共享的普通字典，引擎不校验键、不裁决写入：

- 每个 Job 在 Stage 工作副本的深拷贝上执行，成功后按变更键合并回工作副本；Stage 成功后同样按变更键合并回
  快照；删除的键也会随提交生效；
- 并行的 Job 写同一个键时，按提交顺序合并，**last-writer-wins**，不报错；
- Stage 失败时工作副本不并入已提交 `state`，只保留在 `partial_state` 中；Stage 的 `on_error` 钩子写入会
  随失败快照提交；
- 缺键在 Job 内表现为普通 `KeyError`，按该 Job 的 `retry` 与 `on_error` 语义处理；
- 形状与键名建议用 `TypedDict` 表达（`Stage[TaskState]`），并在测试中覆盖关键字段。

```python
from typing import TypedDict


class TaskState(TypedDict):
    cookies: dict[str, str]
    rows: list[dict]


@job(name="parse")
def parse_rows(ctx: Context[TaskState]) -> None:
    cookies = ctx.require_state(key="cookies")
    ctx.state["rows"] = parse(cookies)


stage = Stage(name="parse", jobs=(parse_rows,))
```

需要先后保证时使用 Stage 的 `next_stages` 后继计划与 Stage 内 Job 计划的顺序：执行顺序是唯一的数据可见性保证。
通过 `ctx.require_state(key=...)` / `ctx.require_runtime(key=...)` 读取必需键，缺失时抛带 Stage 名的
`KeyError`。

```python
@job(name="cleanup")
def cleanup(ctx: Context[TaskState]) -> None:
    rows = ctx.require_state(key="rows")   # 缺键时抛带 Stage 名的 KeyError
    ctx.state["rows"] = rows[:10]
    ctx.state.pop("scratch", None)         # 删除的键也会随提交合并


stage = Stage(name="cleanup", jobs=(cleanup,))
```

## runtime、`ctx.acquire` 与作用域清理

`Context.runtime` 承载 session、浏览器、文件句柄等活对象，不进入快照。`ctx.acquire(key, factory, *, dispose=None)`
惰性构建，并可登记清理回调；`ctx.on_cleanup(fn)` 直接登记任意清理操作：

```python
@job(name="collect")
def collect(ctx):
    session = ctx.acquire(
        "session",
        lambda: login(ctx.state["account"]),
        dispose=lambda session: session.close(),
    )
    ctx.on_cleanup(lambda: release_sticky_proxy(ctx.state["proxy"]))
    ctx.state["cookies"] = session.cookies
    ctx.emit("collect.logged_in", {"account": ctx.state["account"]})
```

- 同一运行作用域内同一 key 的 `factory` **最多执行一次**（按 key 加锁）；并行 Job 共享同一个 thread 后端对象。
- `dispose` 与 `on_cleanup` 登记到当前执行作用域，按 **LIFO** 执行且同一项只执行一次；清理失败继续执行
  其余项，追加 `cleanup_failed` 事件（`data={"key": ..., "error": ...}`，`on_cleanup` 的 `key` 为
  `None`）并记日志，不覆盖原始错误、不改变 Run 终态。
- **thread 后端**：Run 级作用域由 Engine/App 维护，跨 `pause` / `waiting` **保留**；在 Run `succeeded` /
  `failed` / `cancelled` 或 `engine.close()` 时清理。暂停/等待恢复不再重建 thread 后端已持有的资源
  （进程崩溃后重组引擎仍按需重建）。
- **process 后端**：作用域只属于子进程；正常结束、异常、等待挂起退出前执行清理并随结果回传事件；超时或
  强杀不保证清理回调执行（由操作系统回收进程）。
- 业务级跨 Run 资源（浏览器会话池、代理池、Cookie 库）仍由宿主资源服务管理，不进本 API。
- `ctx.acquire` 的 `factory` / `dispose` 与 `on_cleanup` 回调在 process 后端内运行时同样必须可按模块路径
  还原为顶层定义（若它们在子进程内动态创建而不跨进程传递，则只需在子进程内有效）。

## 等待外部信号：`ctx.wait` 与 `control.signal`

`ctx.wait(name, *, timeout=None)` 是通用持久化等待原语，不包含任何业务协议：

```python
@job(name="gate")
def gate(ctx):
    approval = ctx.wait("approve", timeout=3600)      # 挂起期间不占 worker / 准入槽位
    ctx.state["approval"] = approval


# 另一进程或 HTTP 请求：
# service.control.signal(run_id="r1", name="approve", payload={"by": "ops"})
```

规则：

1. `name` 必须是非空字符串；`timeout` 为 `None` 或 `> 0`，非法抛 `ValueError`。
2. Run 邮箱已有同 `name` 待消费信号时立即占用最旧一条并返回 `payload`，不切换状态。
3. 否则持久化 `WaitRecord`（`deadline = now + timeout`），当前 Job 记回 `pending`、Stage 回到 `pending`
   并保留 `partial_state`；在途任务收敛后 Run 进入 `waiting`（`run_waiting` 事件）并释放 worker 与准入。
4. `control.signal(run_id=, name=, payload=None)` 将信号写入持久化邮箱并追加 `signal_received`；信号可
   早到缓存。若 Run 正在 `waiting` 且存在同名等待，唤醒时按准入结果转 `running` 或 `queued`，追加带
   `reason="signal"` 的 `run_resumed`。
5. 占用随 Job（或 Stage 执行）成功结果提交；Job 失败/中断时未确认占用释放，同一 payload 可再次获得
   （**至少一次**交付，业务回调需幂等）。终态 Run 的 `signal` 返回冲突（HTTP 409）。
6. 等待超时由 `App` 调度线程扫描：过期且无同 `name` 待消费信号时唤醒（`run_resumed` 的
   `reason="timeout"`，追加 `wait_timeout`）；Stage 重跑时 `ctx.wait` 抛 `WaitTimeoutError`，按普通
   Job / Stage 失败与重试路径处理。信号优先于同刻超时。
7. `wait` 可在 Job、Stage 钩子（`ctx.job=None`、`ctx.job_attempt=0`）与 thread/process 后端使用；process
   挂起时子进程先执行清理再退出，恢复时由新子进程重建 runtime。`waiting` 不计入 `max_active_runs`；
   `cancel` 允许 `queued` / `running` / `waiting` / `paused`。
8. 同名信号按 FIFO 交付；并行 Job 各自 `wait` 时会跳过已被其它 Job 预留的信号，避免同一 payload 被重复消费。

## 自定义事件与日志上下文

```python
import logging

@job(name="upload")
def upload(ctx):
    ctx.emit("invoice.uploaded", {"invoice_id": ctx.state["id"]})
    logging.getLogger("billing").info("uploaded")     # 挂 LogContextFilter 后带 crawlflow_* 字段
```

- `ctx.emit(name, data=None)`：`name` 匹配 `[A-Za-z0-9_.-]+`，`data` 必须是映射且可被 state codec 序列化，
  否则分别抛 `ValueError` / `TypeError` / `StateSerializationError`；追加 `custom` 事件，
  `data={"name": name, "payload": dict(data or {})}`。
- `EventHooks.subscribe(name, listener)` / `unsubscribe` 同时匹配内置事件类型名（如 `"job_failed"`）与自定义
  事件名；`strict` 语义不变（默认隔离监听器异常，`strict=True` 时传播首个监听器失败）。`App(..., on_event=...)`
  可挂全局事件监听器。
- 事件数据约定：Job 事件的 `data` 带 `job`、`attempt` 与 `on_error`（`"abort"` / `"skip"`）；
  `stage_started` / `stage_succeeded` 带 `{"visit": visit}`；`stage_failed` 的 `data` 只有
  `{"error": str}`。完整事件目录见[状态机与事件](../reference/state-machine.md)。
- `crawlflow.log_context` 用 `ContextVar` 保存 `run_id`、`stage`、`job`、`attempt`，在线程池、Job 私有线程、
  async 任务与 process 子进程入口显式复制：

```python
from crawlflow.log_context import LogContextFilter, current_log_context

handler = logging.StreamHandler()
handler.setFormatter(logging.Formatter("%(crawlflow_run_id)s %(crawlflow_stage)s %(message)s"))
handler.addFilter(LogContextFilter())
logging.getLogger().addHandler(handler)

# 或：App(..., log_context=True) 为 root logger 所有 handler 安装一次 Filter
assert current_log_context()["run_id"] == "r1"
```

`LogContextFilter` 为每条日志写入 `crawlflow_run_id` / `crawlflow_stage` / `crawlflow_job` /
`crawlflow_attempt`（不在上下文中时为 `None`）。

## 暂停与取消（checkpoint）

引擎在 **Stage 与 Job 边界**检查运行状态：`paused` / `cancelled` 时不再调度新的 Stage 或 Job。
已在运行的 Job 只有主动调用 `ctx.checkpoint()` 才会被更快地打断：

```python
@job(name="loop")
def loop(ctx):
    while True:
        ctx.checkpoint()          # paused/cancelled 时抛 RunInterrupted
        step(ctx)
        if done(ctx):
            break
```

- `checkpoint()` 检测到 `paused` / `cancelled` 抛 `RunInterrupted`；引擎把该 Job 记回 `pending`、
  未开始的 Job 不启动，Stage 重置为 `pending`，已完成的 Job 结果与工作副本保留在 `partial_state` 与
  `jobs` 快照中。
- 暂停可在后续 `resume` 继续（跳过已完成 Job）；取消是终态，恢复需先经控制面 `resume` 把状态写回
  `running`。控制面 `pause` 只允许 `running`；`cancel` 允许 `queued` / `running` / `waiting` / `paused`。
- 等待协调许可、等待信号期间也会被暂停/取消打断（`abort` 谓词与等待状态迁移）。
- 已提交但尚未拿到执行线程的 Stage 在运行已暂停/取消时不会启动。
- process 后端通过 IPC 协作标志感知 `ctx.checkpoint()` 与 Job/Stage 边界；`cancel` 超过 `cancel_grace`
  后被强杀并转成 `RunInterrupted`，`pause` 不设宽限强杀。thread 作用域在暂停/等待后保留，不重建资源。

## 并发与调度准入

0.7 没有子 Run 机制，并发通过以下方式表达：

- **Stage 间**：`next_stages = parallel(...)` 组配合组自身的 `max_workers` 同时推进多条后继分支；
  组内分支各自拥有独立的后续计划，全部完成后计划才继续。
- **Stage 内**：`parallel(...)` 组同样用 `max_workers` 控制组内并发；Stage 任务本身占用执行器一个线程，
  并行组使用 Stage 私有线程。
- **Run 间**：`App` 的 worker 池与执行器并发运行多个 Run；`App(store=, flows=, workers=4,
  poll_interval=0.2, on_event=(), executor=None, run_lease=30.0, strict_events=False,
  max_active_runs=None, label_limits=None, log_context=False)` 统一装配这些组件。
- **准入调度**：`App.start(flow=, run_id=None, state=None, labels=None, priority=0, delay=0.0)`；
  `labels` 为创建后不可修改的扁平 `str -> str`，`priority` 越高越先准入，`delay > 0` 时 Run 初始为
  `queued` 并由 `App` 调度线程在到期后准入。配置了 `max_active_runs` 或 `label_limits={"tenant:tax": 2}`
  时只统计 `running` 的 Run；空槽位出现（完成/失败/取消/进入 `waiting`）时按优先级、创建时间提升
  `queued` Run。
- **非阻塞退避**：`RetryPolicy.backoff > 0` 在 App 驱动下同样转为 `queued` + 到期 `START` 指令，不阻塞
  worker；`waiting` 与 `queued` 不占准入槽位。
- **跨 Run 限速限并**：Flow / Stage 上的 `Policy` 在进程内对所有 Stage 生效，适合限制对同一主机或租户的
  访问速率与并发。
- **Run 租约与孤儿回收**：`Engine.run` / `resume` 认领运行租约（`run_lease` 默认 30 秒，心跳续租），
  第二个驱动者会得到 `RunLockedError`；`App` 调度线程把租约已过期且无待处理指令的 `running` Run 重新
  入队，并回收过期指令租约。详见[部署与安全](deployment.md)与[状态存储](state-stores.md)。

## 协调（限速 / 限并发 / 互斥）

`Policy` 挂在 `Flow.policies` 或 `Stage.policies` 上，围绕 Stage 的每次执行申请/释放许可：

```python
from crawlflow import Flow, Policy, stage

@stage(name="hit", policies=(Policy(key="host:{host}", min_interval=0.5, max_concurrency=2),))
def hit(ctx):
    call(ctx.state["host"])


flow = Flow(
    name="demo",
    entry=hit,
    policies=[Policy(key="tenant:{tenant}", max_concurrency=8)],   # 整个 Flow 再叠一层
)
```

| 字段 | 作用 |
| --- | --- |
| `min_interval` | 同一 key 两次进入之间的最小间隔（秒，`>= 0`） |
| `max_concurrency` | 同一 key 同时持有许可的上限（`>= 1`） |
| `exclusive` | 等价于 `max_concurrency=1` |
| `key` | 模板，可用 `{run_id}` / `{stage}` / `{flow}` 与任意 `state` 键 |

- 许可在 Stage 每次执行前申请、执行结束后释放；Flow 与 Stage 的策略合并申请，同一 key 取更小容量，所有
  许可按 key 全局排序申请以避免多策略互相等待成死锁；任一许可未拿到时不开始执行，等待期间可被暂停/取消
  打断。
- 协调器是**进程内**的（挂在 `Executor.coordinator` 上），对同一 `App` / 执行器下的所有 Stage 与 Run 生效；
- Job `parallel` 组为组内并发启动 Stage 私有线程，Stage 任务本身占用执行器一个线程；并行后继组的
  每个 Stage 各占一个执行器任务；
- **多进程部署时进程内协调失效**，需要宿主侧分布式锁（如 Redis）。

## 控制面与可观测性

所有 Stage 都出现在快照与控制面中，没有可见性过滤。控制面把查询与干预抽象为 `ControlPlane`，并附
FastAPI 路由适配，真正的推进仍由引擎与 worker 完成：

- `ControlPlane` 方法：`runs(status=, labels=, limit=)`、`run(run_id=)`、`stages(run_id=)`、
  `events(run_id=, after_seq=, limit=)`、`retry(run_id=, stage=, mode=)`、`pause(run_id=)`、
  `resume(run_id=)`、`cancel(run_id=)`、`signal(run_id=, name=, payload=)`、
  `inject(run_id=, state=, expected_version=)`、`expire_wait`。
- `App.router(prefix="/runs", ui_prefix="/ui")` 暴露控制路由与内置最小控制台 `GET /ui`（观察运行 / Stage /
  Job 状态与错误，执行重试、暂停/恢复/取消与发送 signal；`ui_prefix=None` 可关闭），并额外提供
  `GET /flows`、`POST /runs`（202，入队）与 `POST /runs/{id}/signals/{name}`；`POST /runs` 支持
  `flow` / `run_id` / `state` / `labels` / `priority` / `delay`。
- HTTP 路由（默认前缀 `/runs`）：`GET /runs`、`GET /runs/{id}`、`GET /runs/{id}/stages`、
  `GET /runs/{id}/events?after_seq=&limit=`、`POST /runs`、`POST /runs/{id}/signals/{name}`、
  `POST /runs/{id}/pause`、`/resume`、`/cancel`、`POST /runs/{id}/stages/{stage}/retry?mode=`、
  `PATCH /runs/{id}/state`。
- `retry` 只接受 `failed` 的 Stage 且只重置该 Stage 自身；`mode` 为 `unfinished`（默认）或 `all`；
  详见[Job 级续跑](#job-级续跑)与[控制面与重试](control-plane.md#重试规则)。
- 事件按游标拉取（`after_seq` + `limit`），`EventHooks` 支持进程内订阅与 `strict`，`ctx.emit` 追加自定义
  事件，`log_context` 把上下文字段传播到线程、async 与子进程。
- 控制面不带鉴权，可以改写运行状态与注入任意 `state`；部署时置于反向代理/网关鉴权之后并只绑定回环地址，
  详见[部署与安全](deployment.md)。
- FastAPI 适配器是可选 extra（`pip install crawlflow[fastapi]`），核心执行零运行时依赖；未安装时调用
  `crawlflow.control.fastapi` 中的构建函数会抛带安装提示的 `RuntimeError`。

字段级签名见[Python API](../reference/python-api.md)，错误类型见[错误处理](../reference/errors.md)，事件与
状态枚举见[状态机与事件](../reference/state-machine.md)。

## 状态类型

`Flow[S]`、`Stage[S]`、`Context[S]` 共享同一个状态类型参数，推荐用 `TypedDict` 描述：

```python
class TaskState(TypedDict):
    task_id: str
    payload: dict[str, Any]
    rows: list[dict[str, Any]]
```

运行时会按后端 codec 序列化；不可序列化的值在写入快照时抛 `StateSerializationError`，而不是静默转换。
状态枚举与事件目录见[状态机与事件](../reference/state-machine.md)。
