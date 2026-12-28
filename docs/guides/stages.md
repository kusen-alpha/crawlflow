# Stage 与 Job 契约

crawlflow 的概念只有四层：**App** 管理 Flow、运行实例、控制面与 UI；**Flow** 是入口 Stage 加
`next_stages` 后继计划（元组串行、`parallel(...)` 并行）；**Stage** 管理一份有序 Job 计划（串行 Job + `parallel(...)` 组）；**Job** 才是真正的执行逻辑。

## 定义方式

一个 Stage 是一份**有序 Job 计划**。推荐继承 `Stage` 并用类属性声明计划：

- 在 `Stage` 子类体内用 `@job` 定义带 `self` 的方法（见[类内 Job 与 self](#类内-job-与-self)），再用类属性 `jobs` 组合成串行步骤或 `parallel(...)` 组；
- `Stage(jobs=...)`：显式构造，可传 `Job`、`JobGroup`、`parallel(...)` 或它们的元组，适合按配置动态拼装；
- `@job`：把函数包成一个 `Job`，供 `Stage(jobs=...)` 或动态组合使用；
- Stage 入口与后继目标只接受 `Stage` 实例或 `Stage` 子类；函数、方法或 `Job` 不能直接作为 Stage 使用。

```python
from typing import TypedDict


class TaskState(TypedDict):
    payload: dict
    rows: list[dict]
```

```python
from crawlflow import Context, RetryPolicy, Stage, job, parallel


class Upload(Stage[TaskState]):
    name = "upload"

    @job(name="upload")
    def upload(self, ctx: Context[TaskState]) -> None:
        send(ctx.state["payload"])

    jobs = (upload,)


class Fetch(Stage[TaskState]):
    name = "fetch"
    next_stages = (Upload,)

    @job(name="page_1", timeout=60)
    def page_1(self, ctx: Context[TaskState]) -> None:
        fetch(ctx, page=1)

    @job(name="page_2", timeout=60, on_error="skip")
    def page_2(self, ctx: Context[TaskState]) -> None:
        fetch(ctx, page=2)

    jobs = parallel(page_1, page_2, max_workers=2)


class Parse(Stage[TaskState]):
    name = "parse"
    next_stages = (Fetch,)

    @job(name="rows", timeout=300, retry=RetryPolicy(max_attempts=1))
    def rows(self, ctx: Context[TaskState]) -> None:
        ctx.state["rows"] = parse(ctx.state["payload"])

    jobs = (rows,)


flow = Flow(name="demo", entry=Parse)
```

`Parse`、`Fetch`、`Upload` 用类属性 `next_stages` 组成后继计划后按声明顺序执行，
`Fetch` 成功后才轮到 `Upload`；`Fetch` 内部先尝试 `page_1` 与 `page_2` 组成的并行组（`max_workers=2`
允许两者重叠，`page_2` 失败只记录）。需要 Job 级 `timeout` / `retry` / `on_error` 时直接在 `@job(...)`
上声明；单 Job Stage 写 `jobs = (only_job,)` 即可。

## Flow 与后继计划

计划由“入口 Stage + 每个 Stage 的 `next_stages`”声明，Flow 不接收整个 Stage 列表。`next_stages` 必须写成
**类属性或实例属性（值），不能写成方法**；被引用的 Stage 需要先定义，或先构造再赋值：

```python
from crawlflow import Flow, Stage, job, parallel


class Report(Stage[TaskState]):
    name = "report"

    @job(name="report")
    def report(self, ctx: Context[TaskState]) -> None:
        send(ctx.state["rows"])

    jobs = (report,)


class Parse(Stage[TaskState]):
    name = "parse"

    @job(name="parse_rows")
    def parse_rows(self, ctx: Context[TaskState]) -> None:
        ctx.state["rows"] = parse(ctx.state["payload"])

    jobs = (parse_rows,)


class Fanout(Stage[TaskState]):
    name = "fanout"
    next_stages = parallel(Parse, Report, max_workers=2)   # 两条后继分支并发推进

    @job(name="prepare")
    def prepare(self, ctx: Context[TaskState]) -> None:
        ctx.state["ready"] = True

    jobs = (prepare,)


flow = Flow(name="demo", entry=Fanout)
```

也可以在构造后将实例属性赋值（适合循环引用或动态装配）：

```python
parse = Parse()
fetch = Fetch()
parse.next_stages = (fetch,)       # 与类属性等价
flow = Flow(name="demo", entry=parse)
```

`Flow(name=..., entry=..., policies=(), hooks=None, entry_executor=None)`：

- `entry` 必填，可以是 `Stage` 实例或 `Stage` 子类（自动实例化）；计划从 `entry` 出发沿 `next_stages` 展开；
- `next_stages` 默认空（叶子 Stage）。值可以是单个目标、元组（按声明顺序串行）、`parallel(...)` 组
  （组内 Stage 并发，在组自身的线程池或进程池中执行，池类型由组 `executor` 决定（默认 `thread`），
  池大小由 `max_workers` 指定，`None` 表示同时启动全部成员）或它们的混合元组；
  目标可以是 `Stage` 实例或 `Stage` 子类。每个 Stage 的 `next_stages` 继续展开自己的分支，因此整体是一棵
  Stage 计划树；
- `entry_executor` 接受 `Backend` / `"thread"` / `"process"` / `None`（默认 `thread`），只决定入口 Stage 的执行
  环境（`"process"` 时入口 Stage 整次尝试在 spawn 子进程执行），不继承给入口 Stage 的后继；后继默认在
  `thread` 环境执行，需要进程隔离时用 `parallel(..., executor="process")` 组声明；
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
  （`None` 不限）在组池内并发启动多个 Stage；
- Stage 完成后才进入后继计划的下一项；整棵计划全部 `succeeded` 后运行 `succeeded`；
- 任一 Stage 为 `failed` 时，不再启动新的 Stage；并行组中已在运行的兄弟 Stage 会先跑完，随后运行判
  `failed`（错误取首个失败 Stage），未启动的 Stage 保持 `pending`；
- 所有 Stage 都出现在快照与控制面中，没有可见性过滤。

`Job` / `Stage` / `Hooks` 在构造时先校验自身字段与监听器签名（类体里尚未绑定的方法按含 `self` 的形态
放行）；`Flow(...)` 构建期对已绑定定义复核一遍，并检查跨 Stage 结构（违约抛 `FlowConfigError`）：

1. Flow 名称非空字符串、`entry` 为 `Stage` 实例或子类；计划沿 `next_stages` 展开，Stage 名称非空且同一 Flow 内唯一；
   出现环、重复 Stage、空并行后继组或把 `next_stages` 写成方法抛 `FlowConfigError`；Flow 的 `policies` 为
   `Policy` 序列、`hooks` 为 `Hooks` 实例；
2. `Flow` 的 `entry_executor` 为 `None`（默认 `thread`）或 `Backend` / `"thread"` / `"process"`；Stage 自身没有
   `executor`，`policies` 为 `Policy` 元组；`parallel(...)` 组的 `max_workers` 为 `None` 或正整数（拒绝 `bool` 与
   `0`），`executor` 为 `None`（默认 `thread`）/ `Backend` / `"thread"` / `"process"`；`hooks` 为 `Hooks` 实例且
   监听器签名可接受对应入参；
3. Job 计划非空，条目只能是 `Job` 或非空 `parallel` 组；Job 名非空且同一 Stage 内唯一；`timeout` 为正数或
   `None`；`retry` 为 `RetryPolicy`；`on_error` 为 `OnError`（`"abort"` / `"skip"`）；Job 自身没有 `executor`；
   禁止嵌套进程：`Flow` 构建期沿计划树按执行环境（`entry_executor` 与所在 `parallel` 组）校验，process
   环境（`entry_executor="process"` 或外层 process 组）内再出现 process Job 组或 process Stage 组均抛
   `FlowConfigError`。process 环境内的默认/thread 组在子进程内使用线程；
4. Job 可调用对象必须能接受 1 个参数（`Context`）；Flow / Stage / Job 钩子签名匹配（`on_start` / `on_end`
   1 个参数，`on_error` 2 个参数）；同一钩子位重复登记同一监听器、非可调用监听器、未知钩子 kind 抛
   `FlowConfigError`；
5. process 定义（process 入口 Stage 的函数/Job/钩子与 process Job 组内的 Job 及其钩子）必须可按模块路径
   pickle 还原，否则抛 `FlowConfigError`；
6. 非法 `on_error` 值在构造 `Job` / `@job` 时即抛 `FlowConfigError`；`RetryPolicy` 的 `max_attempts < 1`
   或 `backoff < 0` 抛 `ValueError`。

## 执行模型

- **串行步骤**：`jobs` 按声明顺序执行；一个 Job 正常返回后，它写入的状态才并入 Stage 工作副本。
- **并行分组**：`parallel(a, b, ...)` 是一个步骤。组拥有自己的线程池或进程池，池类型由组 `executor` 决定
  （默认 `thread`），容量为组的 `max_workers`；组内并发数 = `min(max_workers, 待运行 Job 数)`；
  `max_workers=None`（默认）时池容量等于待运行 Job 数，`max_workers=1` 退化为按声明顺序串行（process 组仍在
  单进程池中执行）。未分组步骤在默认线程按声明顺序执行。
- **工作副本**：每个 Job 从 Stage 当前工作副本的深拷贝出发；成功后把**变化的键**合并回去，删除的键同样生效。
- **同键写入**：同一并行组内两个 Job 写同一个 `state` 键（或一个删除、另一个写入）按提交顺序合并，
  后完成的覆盖先完成的（last-writer-wins），不报错；不同组、串行步骤之间同理。
- **组内失败**：`on_error="abort"` 的 Job 失败时，**组内已启动的 Job 跑完、未启动的不再启动**，后续组不再启动，Stage 失败；
  `on_error="skip"` 的失败只写入 Job 摘要并继续执行后续 Job。详见[Job 失败语义](#job-失败语义)。
- **返回值**：Job 的返回值不改变流程控制（不会跳到其他 Stage）；若返回 awaitable 会被等待执行。

```python
class Fetch(Stage[TaskState]):
    name = "fetch"

    @job(name="prepare")
    def prepare(self, ctx: Context[TaskState]) -> None:
        ctx.state["pages"] = [1, 2]

    @job(name="page_one")
    def page_one(self, ctx: Context[TaskState]) -> None:
        ctx.state["page_1"] = fetch(ctx.state["url"], page=1)

    @job(name="page_two")
    def page_two(self, ctx: Context[TaskState]) -> None:
        ctx.state["page_2"] = fetch(ctx.state["url"], page=2)

    @job(name="save")
    def save(self, ctx: Context[TaskState]) -> None:
        store_page(ctx.state["page_1"], ctx.state["page_2"])

    jobs = (
        prepare,                                      # 第 1 步：串行
        parallel(page_one, page_two, max_workers=2),  # 第 2 步：组内并行
        save,                                         # 第 3 步：前两组都完成后执行
    )
```

同步函数与 `async def` 可以混排（`Stage` 类方法、`@job`、`Job` 都支持）。`async def` 在**调用线程**的私有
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

| Job 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `name` | 函数名（`@job` / `Job` 未显式传入 `name` 时） | 同一 Stage 内唯一，出现在 `JOB_*` 事件与快照摘要中 |
| `timeout` | `None`（不限） | 单次 Job 尝试超时（秒）；超时抛 `StageTimeoutError` 并按失败处理 |
| `retry` | `RetryPolicy(max_attempts=1, backoff=0.0)` | Job 自身重试；`max_attempts` 含首次尝试 |
| `on_error` | `OnError.ABORT`（`"abort"`） | 失败策略：`"abort"` 中止 Stage/Run，或 `"skip"` 记录失败并继续；见[Job 失败语义](#job-失败语义) |
| `hooks` | `None` | Job 级生命周期钩子，见[生命周期钩子](#生命周期钩子) |

```text
Stage(*, name=None, jobs=None, policies=None, hooks=None)

Job(fn, *, name=None, timeout=None, retry=None, on_error=OnError.ABORT, hooks=None)

@job(name=None, timeout=None, retry=None, on_error=OnError.ABORT, hooks=None)

parallel(*items, max_workers=None, executor=None)
```

执行方式只在两处声明：`Flow(entry_executor=...)` 控制入口 Stage 环境，`parallel(..., executor=...)` 控制组的
环境/池类型（默认 `thread`）。`max_workers` 属于 `parallel(...)` 组本身，是**组内线程池 / 进程池的容量**
（不是 Stage 属性）：`None`（默认）时池容量等于组内待运行条目数，正整数封顶，`1` 按声明顺序串行；多个组
各自独立建池。全部传 `Job` 时得到 Job 组，全部传 Stage 定义（实例或子类）时得到后继组，混传或空组抛
`FlowConfigError`。

Job 用 `on_error="skip"` 表达非关键步骤，默认 `on_error="abort"` 表达必需步骤；Stage 本身没有超时、
重试或失败策略字段。单 Job Stage 直接在 `jobs` 中放一个 Job（如 `jobs = (only_job,)`）。
`on_error` 接受 `OnError` 枚举或字符串 `"abort"` / `"skip"`，其它值抛 `FlowConfigError`；`executor`
接受 `Backend` 枚举或同名字符串，非法值当场抛 `FlowConfigError`。

## 执行后端：thread 与 process

```python
import os

from crawlflow import Context, Flow, Hooks, Job, Stage, job, parallel


def isolated_step(ctx: Context[TaskState]) -> None:   # 必须可按模块路径导入还原
    ctx.state["pid"] = os.getpid()


def stage_start(ctx: Context[TaskState]) -> None:
    ctx.state["stage_started"] = True


def process_job(ctx: Context[TaskState]) -> None:
    ctx.state["pid"] = os.getpid()


whole = Stage(                                       # 由 Flow.entry_executor 指定整段在子进程
    name="whole",
    jobs=(Job(isolated_step, name="step"),),
    hooks=Hooks(on_start=stage_start),                # process 钩子也须可导入
)
flow = Flow(name="process_demo", entry=whole, entry_executor="process")

other = Stage(                                       # 组内 Job 进入组自己的进程池
    name="other",
    jobs=(parallel(Job(process_job, name="one"), executor="process", max_workers=1),),
)
fan = Stage(name="fan", jobs=(Job(isolated_step, name="prep"),))
fan.next_stages = parallel(other, executor="process", max_workers=1)
```

- **声明点只有两处**：`Flow(entry_executor="process")` 让入口 Stage 整次尝试进入 spawn 子进程；`parallel(...,
  executor="process", max_workers=N)` 让组拥有自己的进程池（容量 `N`）。`Stage` 与 `Job` 不携带 `executor`；
  未分组步骤始终在默认线程执行。`entry_executor` 只作用于入口 Stage，不继承给后继；入口 Stage 的后继默认回到
  `thread` 环境，需要进程隔离时由后继计划中的 process 组声明。
- **入口 process Stage**：整个 Stage 执行（Job 计划、Stage / Job 钩子、Job 重试）在同一个 spawn 子进程内运行；
  Job 的 `timeout` 在子进程内执行，Job 失败按 `retry` / `on_error` 在子进程内处理，最终 Stage 快照、state 差分、
  事件、等待与清理结果经 IPC 回传父 Engine。该请求本身没有父进程侧的 Stage 级硬超时。入口 process 使用
  `Executor.process_workers` 控制的全局进程池。
- **process Job 组**：Stage 仍在父进程（或其所在环境）执行，组内每个 Job 尝试（含该次尝试的 Job `on_start` /
  `on_end` 钩子）在组自己的进程池子进程中执行；Job 的 `timeout` 由父进程侧硬超时，到期 `terminate → kill` 并抛
  `StageTimeoutError`，按普通 Job 失败进入 `retry` / `on_error`。组池容量为组 `max_workers`，`max_workers=1`
  时退化为单进程串行，不受 `Executor.process_workers` 限制，组结束后销毁。
- **process Stage 组**：`next_stages = parallel(a, b, executor="process", max_workers=N)` 的组拥有容量为 `N` 的
  进程池，每个成员 Stage 尝试（包括其子树中的串行后继）在组池子进程中执行；组池按 Run 缓存，Run 收尾或
  `Engine.close()` 时销毁。thread 组同理拥有容量为 `max_workers` 的组内线程池，不占执行器线程池。
- **默认/thread 组**：`executor` 省略时默认 `thread`。process 入口 Stage 或 process 组环境内的 thread 组在子
  进程内使用线程池。
- **嵌套进程禁止**：process 环境（`entry_executor="process"` 或外层 process 组）内不能出现 process Job 组或
  process Stage 组，构建期抛 `FlowConfigError`。
- **构建期校验**：process 定义（process 入口 Stage 的函数/Job/钩子与 process Job 组内的 Job 及其钩子）必须可按
  模块路径导入、可被 pickle 还原（不能是 lambda、闭包、局部类/函数），否则 `Flow(...)` 构建期抛 `FlowConfigError`。
  跨进程传递的 `ctx.acquire` `factory` / `dispose` 与 `on_cleanup` 回调同样须可导入。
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
  任务时补位。`max_workers` 控制执行器线程池并发，`process_workers` 控制入口 process Stage 使用的全局进程池；
  `parallel` 组的 `max_workers` 独立控制该组自己的线程池或进程池，组池沿用 `max_tasks_per_child` /
  `cancel_grace` 配置。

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

Flow / Stage / Job 各有 `on_start` / `on_end` / `on_error`，每槽支持多监听器与运行期增删。`on_start` / `on_end`
属于执行链，写入随结果提交，任一监听器抛错即停止该槽位并按该层失败/重试路径传播；`on_error` 仅在最终
失败/中断时触发一次。完整语义、分层时点与 Flow 钩子规则见 [生命周期钩子](hooks.md)；
状态机中的事件时点见 [状态机与事件](../reference/state-machine.md#生命周期钩子时点)。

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
- **进程后端**：入口 process Stage（`Flow(entry_executor="process")`）的 Job 超时在子进程内按上述规则执行；
  process Job 组内 Job 由父进程侧进程池超时执行，到期终止/强杀子进程并抛 `StageTimeoutError`，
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

`Context.runtime` 承载 session、浏览器、文件句柄等活对象，不进入快照。`ctx.acquire(key, factory, *,
dispose=None, scope="run")` 在指定作用域惰性构建资源，`dispose` 与 `ctx.on_cleanup(fn)` 按 LIFO 清理：
thread 后端的 Run 作用域跨 `pause` / `waiting` 保留，在 Run 终态、取消或 `engine.close()` 时清理；
process 后端作用域属于子进程，正常结束、异常或等待挂起退出前清理，超时/强杀不保证。清理失败继续执行其余项，
追加 `cleanup_failed` 事件并记日志，不覆盖原始错误、不改变 Run 终态。

完整的三级作用域（`run` / `task` / `app`）、`App.resources`、可序列化句柄 `ResourceRef` 与
`register_resolver` / `ctx.resolve`、持久化资源租约以及 App 生命周期与维护任务，见
[资源与生命周期](resources.md)。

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

## 相关指南

- 生命周期钩子：[生命周期钩子](hooks.md)
- 资源作用域、ResourceRef/Resolver、租约与 App 生命周期：[资源与生命周期](resources.md)
- 调度准入、Policy 协调、暂停/取消与 `wait`/`signal`：[并发与等待](concurrency.md)
- 事件订阅、日志上下文与控制面观测入口：[可观测性](observability.md)
