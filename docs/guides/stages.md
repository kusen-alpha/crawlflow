# Stage 与 Job 契约

## 定义方式

一个 Stage 是一份**有序 Job 计划**。常见写法：

- `Stage(jobs=...)`：显式构造，可传 `Job`、`parallel(...)` 或它们的元组，适合按配置拼装；
- 继承 `Stage` 并声明类属性 `jobs`；
- 在 `Stage` 子类体内用 `@job` 定义带 `self` 的方法（见[类内 Job 与 self](#类内-job-与-self)）；
- `@stage`：单 Job Stage 的简写，0.3 的写法完全不变；
- `@job`：把函数包成一个 `Job`，供上面的 `jobs` 使用。

```python
from crawlflow import Context, RetryPolicy, Stage, job, parallel, stage


class Parse(Stage[TaskState]):
    name = "parse"
    timeout = 300
    retry = RetryPolicy(max_attempts=1)

    @job(name="rows")
    def rows(self, ctx: Context[TaskState]) -> None:
        ctx.state["rows"] = parse(ctx.state["payload"])

    jobs = (rows,)


@job(name="page_1", timeout=60)
def page_1(ctx: Context[TaskState]) -> None:
    fetch(ctx, page=1)


@job(name="page_2", timeout=60, required=False)
def page_2(ctx: Context[TaskState]) -> None:
    fetch(ctx, page=2)


Fetch = Stage(
    name="fetch",
    next_stages=("upload",),
    concurrency=2,
    jobs=parallel(page_1, page_2),
)


@stage(name="upload", on_error="skip")
def upload(ctx: Context[TaskState]) -> None:
    send(ctx.state["payload"])
```

（示例片段省略了 `collect`：它通过 `next_stages=("parse", "fetch")` 分别指向两者。）

| Stage 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `name` | 必填，非空且同一 Flow 内唯一 | Stage 标识，也是控制面路径参数 |
| `jobs` | 必填，至少一个 `Job` / `ParallelGroup`；序列用元组，整段并行组可直接 `parallel(...)` | 有序 Job 计划 |
| `concurrency` | `1` | 一个 `parallel` 组最多同时运行的 Job 数；默认 1 表示组内串行 |
| `timeout` | `None`（不限） | 单次 Stage 尝试的总截止时间（所有 Job 共享） |
| `retry` | `RetryPolicy(max_attempts=1)` | Stage 级重试；续跑语义见[两层重试](#两层重试) |
| `retry_unfinished` | `True` | 重试/恢复时跳过已成功 Job（从落盘的工作副本续跑） |
| `on_error` | `"abort"` | 最终失败后终止运行，或 `"skip"` 跳过继续 |
| `next_stages` | `()` | 前向边：本 Stage 成功后可以启动哪些 Stage。声明顺序不携带含义 |
| `next_limit` | `None` | 本 Stage 的后续组在单次 Run 内的并发上限；框架自动生成协调策略，需配合非空 `next_stages` |
| `policies` | `()` | 围绕本 Stage 执行申请的协调策略 |
| `sub_run_policies` | `()` | 围绕本 Stage 启动的每个子 Run 申请的协调策略 |
| `hooks` | `None` | Stage 级生命周期钩子，见[生命周期钩子](#生命周期钩子) |

| Job 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `name` | 函数名 | 同一 Stage 内唯一，出现在 `JOB_*` 事件与快照摘要中 |
| `required` | `True` | 失败是否拖垮 Stage；`False` 只记录 |
| `retry` | `RetryPolicy(max_attempts=1)` | Job 自身重试，先于 Stage 重试 |
| `timeout` | `None` | 单 Job 超时；与 Stage 剩余截止时间取较小者 |
| `hooks` | `None` | Job 级生命周期钩子，见[生命周期钩子](#生命周期钩子) |

同步函数与 `async def` 可以混排（Stage 的 `@stage` 与每个 `Job` 都支持）。引擎通过函数是否为协程函数自动识别；
协程在私有 asyncio 事件循环中执行，gevent 环境下切换为内联（见[部署与安全](deployment.md)）。

## 执行模型

- **串行步骤**：`jobs` 按声明顺序执行；一个 Job 正常返回后，它写入的状态才并入 Stage 工作副本。
- **并行分组**：`parallel(a, b, ...)` 是一个步骤。组内 Job 并发运行，并发数 = `min(concurrency, 待运行 Job 数)`；
  `concurrency=1`（默认）时组内按声明顺序串行——语义安全优先，需要真并发时显式调大。
- **工作副本**：每个 Job 从 Stage 当前工作副本的深拷贝出发；成功后把**变化的键**合并回去，删除的键同样生效。
- **同键写入**：同一并行组内两个 Job 写同一个 `state` 键（或一个删除、另一个写入）按提交顺序合并，
  后完成的覆盖先完成的（last-writer-wins），不报错；不同组、串行步骤之间同理。
- **组内失败**：必需 Job 失败时，**当前组跑完**（已在运行的 Job 不被打断），后续组不再启动，Stage 失败；
  `required=False` 的失败只写入 Job 摘要并继续。
- **分支**：Job 返回字符串视为“下一个 Stage”。一次 Stage 尝试最多返回一个名字；多个名字或未声明的名字抛
  `ContractError`。详见[环回（分支）](#环回分支)。

```python
def prepare(ctx: Context[TaskState]) -> None:
    ctx.state["pages"] = [1, 2]


def page_one(ctx: Context[TaskState]) -> None:
    ctx.state["page_1"] = fetch(ctx.state["url"], page=1)


def page_two(ctx: Context[TaskState]) -> None:
    ctx.state["page_2"] = fetch(ctx.state["url"], page=2)


def save(ctx: Context[TaskState]) -> None:
    store_page(ctx.state["page_1"], ctx.state["page_2"])


stage = Stage(
    name="fetch",
    jobs=(
        prepare,                       # 第 1 步：串行
        parallel(page_one, page_two),  # 第 2 步：组内并行
        save,                          # 第 3 步：前两组都完成后执行
    ),
    concurrency=2,
)
```

`StageSnapshot.jobs` 保存每个 Job 的状态、尝试次数与错误；`StageSnapshot.partial_state` 保存失败/中断时
Stage 的工作副本（仅 `retry_unfinished=True`），供续跑。

## 类内 Job 与 self

`@job` 可以直接写在 `Stage` 子类体内。第一个参数名为 `self` 的类内方法会在实例化时绑定到该 Stage
实例，可以像普通方法一样读取 Stage 配置：

```python
from crawlflow import Context, Stage, job, parallel


class Fetch(Stage[TaskState]):
    name = "fetch"
    host = "https://example.test"
    concurrency = 2

    @job(name="page_1", timeout=60)
    def page_1(self, ctx: Context[TaskState]) -> None:
        fetch(ctx, host=self.host, page=1)

    @job(name="page_2", timeout=60, required=False)
    def page_2(self, ctx: Context[TaskState]) -> None:
        fetch(ctx, host=self.host, page=2)

    jobs = parallel(page_1, page_2)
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
`FlowConfigError`。`remove(kind, fn)` 与 `clear(kind=None)` 可在运行期增删监听器（每次触发取监听器快照，
修改只影响之后的触发）。Flow 构建时校验签名；每个 `Stage` 实例持有独立副本。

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
flow = Flow(name="demo", entry=("fetch",), stages=[stage], hooks=Hooks(on_start=on_flow_start))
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

`on_error` 只在最终失败/中断时触发一次；Flow 钩子拿到 `RunSnapshot`，失败错误参数为字符串：

```python
from crawlflow import Hooks, RunSnapshot

flow_hooks = Hooks()

@flow_hooks.on_start
def prepare(snapshot: RunSnapshot) -> None:
    snapshot.state["started"] = True       # 随首次运行提交

@flow_hooks.on_error
def report(snapshot: RunSnapshot, error: str) -> None:
    log.error("run %s failed: %s", snapshot.run_id, error)

flow = Flow(name="demo", entry=("fetch",), stages=[stage], hooks=flow_hooks)
```

`async def` 钩子同样受支持，复用引擎的异步执行通道：

```python
job_hooks = Hooks()

@job_hooks.on_end
async def flush(ctx: Context[TaskState]) -> None:
    await flush_metrics(ctx.run_id, ctx.job, ctx.job_attempt)
```

钩子的异常**始终严格**：任一监听器抛错即停止该槽位剩余监听器，并按该层既有失败/重试路径传播；
不再有 `strict` 开关。`on_start` / `on_end` 是执行环节，`on_error` 只做失败收尾（详见下表）。

| 层 | 入参 | `on_start` / `on_end` | `on_error` |
| --- | --- | --- | --- |
| Job | `Context`（`ctx.job` / `ctx.job_attempt` 已填） | 每次调用前 / 业务成功后 | 仅最终失败/中断一次 |
| Stage | `Context`（`ctx.job=None`、`ctx.job_attempt=0`） | 每次尝试前 / 成功后 | 仅最终失败/中断一次 |
| Flow | `RunSnapshot` | 首次运行开始前 / 仅成功提交前 | 仅失败终态提交前 |

- **统一执行链**：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件。`on_start` / `on_end` 是执行环节：
  监听器共享同一个活 `Context`（前一个监听器的写入对后一个可见）；全部通过后，钩子写入随本次结果一起提交
  （Stage `on_start`/`on_end` 写入合并进工作副本；Job 钩子写入随 Job 结果合并）。任一监听器抛错则按该层
  既有失败/重试路径处理，不提交成功结果。
- **事件顺序**：`*_started` 在 `on_start` 全部通过后、业务执行前发出；终态事件在 `on_end` 通过并提交后发出；
  `on_start` 失败时不发 `*_started`。
- **`on_error`**：只在最终失败/中断时触发一次（中间失败重试不触发）；在失败快照提交与失败事件之前执行，
  其写入随失败快照提交；自身异常只记日志，不覆盖原始错误，不重试也不再触发钩子；同一槽位部分监听器失败时，
  该槽位的写入整体回滚。
- **Flow 语义**：`on_start` 只在 Run 首次运行触发（`resume` 不重触发）；其失败使 Run 以钩子错误落盘为
  `failed` 且不执行任何 Stage。`on_end` 仅 `succeeded` 提交前触发，失败会把 Run 改为 `failed`（错误为钩子
  错误）并走 Flow `on_error`，钩子写入不泄漏。`on_error` 仅 `failed` 终态前触发，错误参数是
  `snapshot.error` 字符串（`snapshot.status == "failed"`）。`paused` / `cancelled` 不触发 Flow 任何钩子
  （取消不触发 `on_end`）。
- **特殊失败**：Job/Stage 的 `RunInterrupted` 最终中断触发各自 `on_error` 一次；`on_error="skip"` 的原始失败
  仍触发 Stage `on_error`。
- **sync/async**：同步函数直接调用；`async def` 复用引擎的异步通道执行，不单独设超时。
- **线程**：Flow 钩子在驱动线程（`run` / `resume` 调用方）执行；Stage / Job 钩子在该 Stage 任务线程执行。

## 前向边与并行

执行次序只由 `next_stages` 给出：每个 Stage 声明成功后可以启动哪些 Stage。声明顺序不携带任何含义。

```python
class Collect(Stage[TaskState]):
    name = "collect"
    next_stages = ("parse", "upload")     # 成功后两者并行
    next_limit = 2                        # 后续组在单次 Run 内最多并发 2

class Parse(Stage[TaskState]):
    name = "parse"
    next_stages = ("report",)

class Upload(Stage[TaskState]):
    name = "upload"
    next_stages = ("report",)

class Report(Stage[TaskState]):
    name = "report"                       # 汇合节点：parse、upload 都成功后启动

flow = Flow(
    name="demo",
    entry=("collect",),                   # 入口：不得有上游
    stages=[Collect(), Parse(), Upload(), Report()],
)
```

| 概念 | 含义 |
| --- | --- |
| `next_stages` | 前向边。目标必须存在于同一 Flow，不能自指，不能重复 |
| `entry` | `Flow(entry=...)` 必填；入口 Stage 不得有上游，称为就绪根源 |
| `unused` | 从 entry 不可达的 Stage。允许声明，但**不执行**：创建 Run 时直接记为 `skipped`，错误为 `unused: not reachable from entry` |
| `next_limit` | 后续组的并发上限，作用域为**单次 Run**；框架自动合成 `Policy(key="{flow}:{stage}:next:{run_id}")`，无需手写 |

`next_limit` 的规则：

- 每个目标 Stage 在每次尝试前申请所在组的许可；多父 Stage 必须**同时**拿到所有入边组的许可（全有或全无），否则等待；
- 与 `Flow.policies` / `Stage.policies` 叠加：全部许可都拿到才会开始尝试；
- 同 key 的多个策略合并时取更小的容量；所有许可按 key 全局排序申请，避免多策略互相等待成死锁；
- 子 Run 不受父 Flow 的 `next_limit` 影响。

`Flow.build()` 时做静态校验，违约抛 `FlowConfigError`：

1. `next_stages` 引用不存在的 Stage、自指、重复目标；
2. 依赖关系成环（Kahn 检测）；
3. `entry` 为空、引用不存在的 Stage、包含上游、重复；
4. `next_limit` 非正整数或缺少 `next_stages`；
5. Job 计划非法：空计划、空的 `parallel` 组、非 `Job` 条目、重名或无名的 Job、非正超时、非法重试/`required`、
   `concurrency` 非正整数、`retry_unfinished` 非布尔；
6. 钩子非法：`hooks` 不是 `Hooks` 实例、签名无法接受对应入参（`on_error` 还需接受 `error`）、
   同一钩子位重复登记同一监听器、非可调用监听器、`classmethod` Job。

运行期还有一条：Job 环回返回的目标如果属于 `unused`，抛 `ContractError`（它不在本次运行的调度范围内）。
控制面 `retry` 一个 `unused` Stage 仍是有效的“激活”手段——重置后它会重新参与调度。

`Flow.describe()` 按拓扑序渲染计划，标注入口、前向边、`next_limit` 与未使用 Stage：

```text
flow 'demo' entry=('collect',)
  collect -> parse, upload (limit 2/run)
  parse -> report  <- collect
  upload -> report  <- collect
  report  <- parse, upload
```

> 就绪集合 = 状态仍为 `pending` 且所有上游都满足（`succeeded`/`skipped`）的 Stage；引擎把所有就绪 Stage
> 一次性提交到执行器。

## 环回（分支）

任一 Job 返回一个**已声明的 Stage 名**即触发环回：引擎把该目标及其传递下游重置为 `pending` 后重跑。
返回其它类型一律忽略。一次尝试中：

- 0 个字符串：正常结束；
- 1 个字符串：环回到该 Stage（未声明则 `ContractError`）；
- 2 个及以上：`ContractError`（无法确定目标），Stage 失败且不重试。

```python
@job(name="paginate")
def paginate(ctx):
    ctx.state["page"] = ctx.state.get("page", 0) + 1
    if has_more(ctx):
        return "fetch"     # 回到 fetch（fetch 及其下游都会重跑）
    return None
```

- 环回是**回到目标并重跑目标与下游**，不做“跳过中间节点”的语义。
- 每次进入 Stage 都让 `StageSnapshot.visits` 加一；`attempts` 只统计真实尝试次数（重试累加）。
- 终止条件由 Job 自身根据 `state` 判断。

## 状态提交语义

每个 Stage 开始时对快照 `state` 做深拷贝作为工作副本。Stage 成功时把**变化的键**合并回快照，失败则丢弃：

- 失败 Run 的 `state` 等于最后一批成功 Stage 的产物，不会残留失败 Stage 的半成品；
- 失败 Stage 的工作副本存进 `partial_state`（`retry_unfinished=True` 时），供后续续跑；
- 并行分支各自在独立工作副本上提交，最终按成功顺序合并（快照写入用运行级锁串行化）。

```python
@job(name="cleanup")
def cleanup(ctx: Context[TaskState]) -> None:
    rows = ctx.require_state(key="rows")   # 缺键时抛带 Stage 名的 KeyError
    ctx.state["rows"] = rows[:10]
    ctx.state.pop("scratch", None)         # 删除的键也会随提交合并


stage = Stage(name="cleanup", jobs=(cleanup,))
```

失败后可通过快照查看保留的工作副本：

```python
snapshot = engine.run(run_id="r1", initial_state={"url": "https://example.com"})
if snapshot.status.value == "failed":
    print(snapshot.state)                          # 只含已成功 Stage 的产物
    print(snapshot.stages["fetch"].partial_state)  # 失败 Stage 的工作副本
```

通过 `ctx.require_state(key=...)` / `ctx.require_runtime(key=...)` 读取必需键，缺失时抛带 Stage 名的 `KeyError`。

## 两层重试

```python
retry = RetryPolicy(max_attempts=3, backoff=5.0)
```

1. **Job 重试**：`Job(retry=...)` 在 Job 内快速重试，发 `job_retry_scheduled` 事件；耗尽后 Job 记 `failed`。
2. **Stage 重试**：`Stage(retry=...)` 在必需 Job 失败（或 Stage 超时/异常）后重新执行整份计划，
   发 `stage_retry_scheduled` 事件。

`max_attempts` 都包含首次尝试；两次尝试之间按 `backoff` 秒等待。Stage 重试时：

- `retry_unfinished=True`（默认）：**跳过已成功 Job**，工作副本沿用落盘内容——已完成的采集不会重跑；
- `retry_unfinished=False`：清空工作副本与 Job 摘要，整段重跑；
- 每次 Stage 尝试都重新申请协调许可。

契约错误（`ContractError`）永远不重试。控制面 `retry?mode=all` 等价于强制整段重跑；
`mode=unfinished`（默认）跳过已成功 Job。

## 超时

- **Job 超时**：`Job(timeout=...)`。异步 Job 用 `asyncio.wait_for`；同步 Job 在守护线程中 `join(timeout)`。
  超时抛 `StageTimeoutError`，按该 Job 的重试/必需性处理。
- **Stage 截止时间**：`Stage(timeout=...)` 是整次尝试的总预算。引擎为每个 Job 计算剩余时间，
  实际超时 = `min(job.timeout, 剩余)`；预算耗尽后下一个 Job 直接以 `StageTimeoutError` 失败。

```python
@job(name="fetch", timeout=5, retry=RetryPolicy(max_attempts=2, backoff=1.0))
def fetch_job(ctx: Context[TaskState]) -> None:
    ctx.state["page"] = fetch(ctx.state["url"])


stage = Stage(
    name="fetch",
    timeout=15,                            # 本次尝试的总预算，所有 Job 共享
    retry=RetryPolicy(max_attempts=2),
    jobs=(fetch_job,),
)
```

同步函数本身无法被强制终止，超时后可能仍在后台线程跑完；有严格超时要求时优先用 `async def`。
超时与重试组合生效（Job 超时先触发，预算耗尽后整段进入 Stage 重试）。

## 失败语义

- Job 级：`required=False` 失败只记录（摘要 + `job_failed` 事件，`required: false`），Stage 继续；
  必需 Job 失败则当前并行组跑完、后续组停止、Stage 进入 Stage 重试/最终失败。
- Stage 级 `on_error="abort"`（默认）：Stage 记 `failed`，其下游保持 `pending`（不会被调度），
  其余并行分支照常跑完，运行最终记 `failed`，`error` 取自首个失败 Stage。
- Stage 级 `on_error="skip"`：Stage 记 `skipped`，下游视其依赖已满足可继续；适合通知、收尾等非关键步骤。

```python
@job(name="main")
def upload_main(ctx: Context[TaskState]) -> None:
    upload(ctx.state["rows"], bucket="main")


@job(name="backup", required=False)
def upload_backup(ctx: Context[TaskState]) -> None:
    upload(ctx.state["rows"], bucket="backup")


stage = Stage(
    name="upload",
    on_error="skip",                       # 最终失败时记为 skipped，下游继续
    jobs=(upload_main, upload_backup),     # backup 失败只写 Job 摘要
)
```

失败分支的重新执行由控制面 `retry` 驱动：它把失败/跳过 Stage 及其下游重置为 `pending`、把运行置回
`running`，并重新入队执行。详见[控制面与重试](control-plane.md#重试规则)。

## 共享 state

`state` 是一个所有 Stage 共享的普通字典，引擎不校验键、不裁决写入：

- 每个 Job 在 Stage 工作副本的深拷贝上执行，成功后按变更键合并回工作副本；Stage 成功后同样按变更键合并回快照；
- 并行的 Job 或 Stage 写同一个键时，按提交顺序合并，**last-writer-wins**，不报错；
- 缺键在 Job 内表现为普通 `KeyError`，按该 Job 的 `retry` / `required` 与 Stage 的 `on_error` 语义处理；
- 形状与键名建议用 `TypedDict` 表达（`Stage[TaskState]`），并在测试中覆盖关键字段。

```python
from typing import TypedDict


class TaskState(TypedDict, total=False):
    cookies: dict[str, str]
    rows: list[dict]


@job(name="parse")
def parse_rows(ctx: Context[TaskState]) -> None:
    cookies = ctx.require_state(key="cookies")
    ctx.state["rows"] = parse(cookies)


stage = Stage(name="parse", jobs=(parse_rows,))
```

需要先后保证时用 `next_stages` 串起边：执行顺序是唯一的数据可见性保证。

## runtime 与 `ctx.acquire`

`Context.runtime` 承载 session、浏览器、文件句柄等活对象，不进入快照。`ctx.acquire(key, factory)` 惰性构建：

```python
@job(name="collect")
def collect(ctx):
    session = ctx.acquire("session", lambda: login(ctx.state["account"]))
    ctx.state["cookies"] = session.cookies
```

- 同一运行的并行 Stage / Job 共享同一个对象，`factory` **最多执行一次**（按 key 加锁）；
- 续跑会重建引擎/运行作用域，`acquire` 在恢复后的首次调用时重新构建——不需要“重放”声明；
- 这取代了 0.2 的 `runtime_only` 重放机制。

## 暂停与取消（checkpoint）

引擎在 **Stage 与 Job 边界**检查运行状态：`paused`/`cancelled` 时不再调度新的 Stage 或 Job。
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

- `checkpoint()` 检测到 `paused`/`cancelled` 抛 `RunInterrupted`；引擎把该 Job 记回 `pending`、
  未开始的 Job 不启动，Stage 重置为 `pending`，已完成的 Job 结果与工作副本保留在快照中。
- 暂停可在后续 `resume` 继续（跳过已完成 Job）；取消是终态，恢复需先经控制面 `resume` 把状态写回 `running`。
- 等待协调许可、等待子 Run 时也会被暂停/取消打断（`abort` 谓词）。
- 已提交但尚未拿到执行线程的 Stage 在运行已暂停/取消时不会启动。

## 子 Run

`ctx.spawn` 启动另一个 Flow 的运行（非阻塞），`ctx.join` 阻塞等待并返回每条 `RunSummary`：

```python
@job(name="fanout")
def fanout(ctx):
    ids = [ctx.spawn(flow="grab", state={"item": item}) for item in ctx.state["items"]]
    summaries = ctx.join(ids, timeout=600)
    failed = [s.run_id for s in summaries if s.status is not RunStatus.SUCCEEDED]
    if failed:
        raise RuntimeError(f"sub-runs failed: {failed}")
    ctx.state["done"] = len(summaries)
```

- 子 Run 有**独立**的快照、事件与续跑；父运行用 `sub_run_started` / `sub_run_finished` 事件指向子 `run_id`。
- `join` 只返回状态列表（`RunSummary`），**不返回子 Run 的 state**；需要子产物时按 `run_id` 读存储。
- `join` 返回前会等待每个子 Run 的收尾完成，父事件流中的 `sub_run_finished` 已经写入。
- **失败是数据不是异常**：子 Run 失败不会让 `join` 抛出，由父 Job 决定如何处理。
- `join(timeout=...)` 是整体等待上限，到期抛 `SubRunError`，按该 Job 的重试/失败策略处理；省略则一直等到子 Run 停止。
- 需要宿主提供 `SubRunner`——通过 `App` 构建的引擎默认具备；裸 `Flow.build()` 的引擎调用 `spawn` 会报错。
- 执行器是**固定大小**线程池：父 Job 在 `join` 中会占住一个 worker。执行器最多允许 `max_workers - 1`
  个并发 `join`，为子 Run 预留最后一个线程；达到上限时 `ctx.join` 立即抛 `SubRunError` 而不是死锁。

## 协调（限速 / 限并发 / 互斥）

`Policy` 挂在 `Flow.policies` 或 `Stage.policies` 上，围绕 Stage 执行申请/释放：

```python
from crawlflow import Flow, Policy, stage

@stage(name="hit", policies=(Policy(key="host:{host}", min_interval=0.5, max_concurrency=2),))
def hit(ctx):
    call(ctx.state["host"])


flow = Flow(
    name="demo",
    entry=("hit",),
    stages=[hit],
    policies=[Policy(key="tenant:{tenant}", max_concurrency=8)],   # 整个 Flow 再叠一层
)
```

| 字段 | 作用 |
| --- | --- |
| `min_interval` | 同一 key 两次进入之间的最小间隔（秒） |
| `max_concurrency` | 同一 key 同时持有许可的上限 |
| `exclusive` | 等价于 `max_concurrency=1` |
| `key` | 模板，可用 `{run_id}` / `{stage}` / `{flow}` 与任意 `state` 键 |

- 协调器是**进程内**的（挂在 `Executor.coordinator` 上），对同一 `App` 下的所有 Stage 与子 Run 生效；
- `parallel` 组使用 Stage 私有线程，**不占用**执行器线程池，但也不受协调器以外的全局背压限制；
- `stage.sub_run_policies` 在子 Run 整体执行前后申请，常用于限制并发起的子 Run 数量或对目标站点限速；
- **多进程部署时进程内协调失效**，需要宿主侧分布式锁（如 Redis）。

## 状态类型

`Flow[S]`、`Stage[S]`、`Context[S]` 共享同一个状态类型参数，推荐用 `TypedDict` 描述：

```python
class TaskState(TypedDict, total=False):
    task_id: str
    payload: dict[str, Any]
    rows: list[dict[str, Any]]
```

运行时会按后端 codec 序列化；不可序列化的值在写入快照时抛 `StateSerializationError`，而不是静默转换。
状态枚举与事件目录见[状态机与事件](../reference/state-machine.md)。
