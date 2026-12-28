# Python API

只列公开导出（见[参考概览](index.md)）的签名与字段。参数校验在构造期或调用期抛异常，类型见[错误处理](errors.md)。

## 模型总览

0.7 只有四层概念：

| 层 | 职责 | 定义方式 |
| --- | --- | --- |
| `App` | 装配 Flow、worker、控制面与可选 UI | `App(store=, flows=[...])` |
| `Flow` | 从入口沿 `next_stages` 管理后继计划；元组串行、`parallel(...)` 并行；`entry_executor` 控制入口 Stage 环境 | `Flow(name=, entry=, entry_executor=None)` |
| `Stage` | 有序 Job 计划（串行步骤 + `parallel` 组） | `Stage` 子类（推荐）、`Stage(jobs=...)` |
| `Job` | 真实执行逻辑（超时 / 重试 / `on_error` / 钩子） | `Job(fn, ...)`、`@job()` |

Flow 从 `entry` 出发执行后继计划：元组按顺序推进，`parallel(...)` 组在组自己的线程池或进程池中并发推进
（`parallel(a, b, max_workers=2, executor=...)`；`executor` 默认 `thread`，`max_workers` 为组池容量，`None` 时等于待运行条目数）；某 Stage 失败后不再启动新 Stage，在飞兄弟跑完后
Run 以 `failed` 终止。执行后端只由 `Flow(entry_executor=...)`（只管入口 Stage）与 `parallel(executor=...)`
（组及其子树的环境/池）声明，`Stage` 与 `Job` 自身没有 `executor` 配置。

## Job / JobGroup

`Job` 是一个叶子执行单元：普通函数或 `async def`，引擎自动识别。`parallel(*jobs, max_workers=..., executor=...)`
把若干 Job 组成一个可并发步骤（`JobGroup`）；传入 Stage 定义时返回 `StageGroup`。两者共享 `Group[T]` 基类，
`executor` 决定组的池类型（thread / process，`None` 默认 `thread`），`max_workers` 是组内线程池 / 进程池容量：
`None`（默认）时池容量等于待运行条目数，正整数封顶，`1` 按声明顺序串行。未分组步骤在默认线程执行。

```python
class OnError(str, Enum):
    ABORT = "abort"
    SKIP = "skip"

class Backend(str, Enum):
    THREAD = "thread"
    PROCESS = "process"

@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 1   # >= 1，否则 ValueError
    backoff: float = 0.0    # >= 0，秒，否则 ValueError

class Job(Generic[S]):
    def __init__(
        self,
        fn: Callable[[Context[S]], Any],
        *,
        name: str | None = None,          # 默认取函数名
        timeout: float | None = None,
        retry: RetryPolicy | None = None, # 默认 RetryPolicy(max_attempts=1, backoff=0.0)
        on_error: OnError | str = OnError.ABORT,
        hooks: Hooks[Context[S]] | None = None,
    ) -> None
    name: str
    timeout: float | None
    retry: RetryPolicy
    on_error: OnError
    hooks: Hooks[Context[S]]
    def run(self, ctx: Context[S]) -> Any
    @property
    def is_async(self) -> bool
    @property
    def description(self) -> str | None   # Job 函数/方法的 docstring（cleandoc 规范化后）
    def __repr__(self) -> str              # Job('name')

@dataclass(frozen=True)
class Group(Generic[T]):
    items: tuple[T, ...]           # 非空，构造期校验
    max_workers: int | None = None # 组内池容量：None 或正整数，构造期校验
    executor: Backend = Backend.THREAD # 组内池后端：thread / process；None 默认 thread

class JobGroup(Group[Job[Any]]):
    """可并发的 Job 组；组拥有自己的线程池或进程池。"""

class StageGroup(Group[Any]):
    """可并发的后继 Stage 组；Flow 构建期把条目归一化为 StageNode。"""

JobCallable = Callable[[Context[Any]], Any]
JobStep = Job[Any] | JobGroup
JobPlan = JobStep | Sequence[JobStep]

def parallel(
    *items: Job[Any] | Stage | type[Stage],
    max_workers: int | None = None,
    executor: Backend | str | None = None,
) -> JobGroup | StageGroup
def job(
    *,
    name: str | None = None,
    timeout: float | None = None,
    retry: RetryPolicy | None = None,
    on_error: OnError | str = OnError.ABORT,
    hooks: Hooks[Context[Any]] | None = None,
) -> Callable[[JobCallable], Job[Any]]
```

| 属性/参数 | 含义 |
| --- | --- |
| `name` | 默认取函数名；必须非空且在同一 Stage 内唯一（构造期校验名称，Flow 构建期复核唯一性） |
| `timeout` | 单 Job 单次尝试超时（秒）；必须 `> 0`（构造期校验）；超时抛 `StageTimeoutError` |
| `retry` | Job 自身重试策略 `RetryPolicy`；`max_attempts` 默认 1（不重试）；`attempts` 累计写入 `JobSnapshot.attempts` |
| `on_error` | 失败策略：`OnError.ABORT`（默认）或 `OnError.SKIP`；构造参数接受枚举或 `"abort"`/`"skip"` 字符串，非法值抛 `FlowConfigError` |
| `hooks` | Job 级生命周期钩子，见 [Hooks](#hooks) |
| `description` | 只读属性：原函数/方法的 docstring（`inspect.getdoc` 清理后），无 docstring 时为 `None`；会出现在 Flow 计划载荷与控制台节点详情中 |

- `on_error=abort`：失败后当前并行组内已启动的 Job 跑完、未启动的不再启动，后续 Job 组不再启动，Stage 置 `failed`，Run 置
  `failed`。
- `on_error=skip`：`JobSnapshot` 记录 `failed` 与错误，后续 Job / Stage 继续执行；最终 Stage 仍可为
  `succeeded`。
- Job 重试按 `RetryPolicy` 进行：每次尝试前发 `job_started`，失败且还有余量时发
  `job_retry_scheduled`；`backoff > 0` 在 `App` / `FlowRegistry` 驱动下不阻塞 worker——持久化
  `JobSnapshot.retry_at` / `retry_attempt`，Run 转 `queued` 并入队带 `due_at` 的 `START` 指令；
  直接 `Engine.run` 保留阻塞 `sleep(backoff)`。
- 最终失败/中断时，Job 的 `on_error` 钩子触发一次；`on_error=skip` 的失败也会触发该钩子并继续。
- `@job(...)` 返回 `Job` 实例；直接传给 `Stage(jobs=...)` 即可。`fn` 可以是普通函数、`async def`、
  `staticmethod`；`classmethod` 构造期抛 `FlowConfigError`。类体内第一个参数名为 `self` 的 `@job()`
  方法在 `Stage` 实例化时绑定到实例。
- `parallel(...)` 只接受所有条目都是 `Job`，或所有条目都是 Stage 定义（`Stage` 实例或子类）；普通函数/可调用对象不是 Stage；
  空参数、混用或非法条目抛 `FlowConfigError`。`max_workers` 必须是 `None` 或正整数且非 `bool`（`0` 拒绝）；
  `executor` 接受 `Backend` 或同名字符串或 `None`（默认 `thread`）。`executor="process"` 的 Job 组拥有自己的
  进程池并在子进程执行各 Job（含钩子，父进程按 Job `timeout` 硬超时）；`executor="process"` 的 Stage 组拥有
  自己的进程池并在子进程执行各后继 Stage。process 环境（`Flow(entry_executor="process")` 或外层 process 组）
  内禁止再声明 process 组（嵌套 process 抛 `FlowConfigError`）。
  Job 组没有环回返回值语义：Job 的返回值被忽略。

## Hooks

完整语义（执行链、分层时点、Flow 钩子与异常传播）见 [生命周期钩子](../guides/hooks.md)。

```python
class Hooks(Generic[P]):
    def __init__(
        self,
        *,
        on_start: Callable[[P], Any] | Sequence[Callable[[P], Any]] | None = None,
        on_end: Callable[[P], Any] | Sequence[Callable[[P], Any]] | None = None,
        on_error: Callable[[P, BaseException], Any]
        | Sequence[Callable[[P, BaseException], Any]]
        | None = None,
    ) -> None

    def on_start(self, fn: Callable[[P], Any]) -> Callable[[P], Any]
    def on_end(self, fn: Callable[[P], Any]) -> Callable[[P], Any]
    def on_error(self, fn: Callable[[P, BaseException], Any]) -> Callable[[P, BaseException], Any]
    def remove(self, kind: str, fn: Callable[..., Any]) -> None
    def clear(self, kind: str | None = None) -> None
    def copy(self) -> Hooks[P]
    def validate(self, label: str = "") -> None   # 校验监听器入参个数
```

每个钩子位支持**多个监听器**：叠加装饰器按注册顺序追加；构造参数可传单个可调用对象或其序列。
同一钩子位重复登记同一个可调用对象、非可调用或未知 `kind` 抛 `FlowConfigError`。
`remove(kind, fn)` 移除单个监听器（不存在时为空操作），`clear(kind=None)` 清空指定或全部钩子位。
`Hooks` **不冻结**：运行期可随时增删监听器，每次触发对当前监听器元组取快照，修改只影响之后的触发。
每个 `Stage` 实例获得类体 `Hooks` 与全部 `Job` 的独立副本（内部有锁，跨线程增删安全）。

| 层 | 入参 `P` | `on_start` / `on_end` | `on_error` |
| --- | --- | --- | --- |
| Job | `Context` | 每次尝试前 / 业务成功后 | 仅最终失败/中断一次 |
| Stage | `Context`（`job=None`、`job_attempt=0`） | 每次 Stage 进入前 / 成功后 | 仅最终失败/中断一次 |
| Flow | `RunSnapshot` | 首次运行开始前 / 仅成功提交前 | 仅失败终态提交前 |

- 统一执行链、事件顺序、`on_error` 写入与回滚、Flow 钩子语义、异步/线程规则与类内绑定规则见
  [生命周期钩子](../guides/hooks.md)。

## Stage

`Stage` 是泛型类 `Stage[S]`，`S` 是 `state` 的类型。子类声明类属性，或用 `Stage(jobs=...)` 构造。

```python
class Stage(Generic[S]):
    name: str = ""
    policies: tuple[Policy, ...] = ()
    jobs: JobPlan = ()                # Job | JobGroup | Sequence[Job | JobGroup]
    hooks: Hooks[Context[Any]] | None = None
    next_stages: NextStagePlan = ()   # 单个 Stage / 元组（串行）/ parallel(...)（并行）

    def __init__(
        self,
        *,
        name: str | None = None,
        jobs: JobPlan | None = None,
        policies: tuple[Policy, ...] | None = None,
        hooks: Hooks[Context[Any]] | None = None,
    ) -> None

    def iter_jobs(self) -> tuple[Job[Any], ...]    # 按声明顺序展开全部 Job
    def freeze(self) -> None                       # 冻结 Stage 属性；Flow 构建后自动调用
    @property
    def description(self) -> str | None            # Stage 子类 docstring（沿 MRO 到 Stage 为止）

def as_stage(item: Any) -> Stage[Any]
```

`as_stage(item)` 只把 `Stage` 实例或 `Stage` 子类（无参实例化）规范化为 Stage；普通函数、可调用对象、`Job`
或 `Stage` 入口不接受，抛 `FlowConfigError`。

| 属性 | 含义 |
| --- | --- |
| `name` | Flow 内唯一名称，必须非空字符串；为空在构造期抛 `FlowConfigError`，重名在 Flow 构建期抛 |
| `jobs` | 有序 Job 计划，至少一个条目；可写单个 `Job` / `JobGroup`，或它们的序列（实例化后归一化为元组，元素为 `Job` 或 `JobGroup`）；只接受 `Job`/`JobGroup`，且所有 Job 名在 Stage 内唯一 |
| `policies` | 围绕该 Stage 自身执行获取的协调规则（`Policy` 元组） |
| `hooks` | Stage 级生命周期钩子，见 [Hooks](#hooks) |
| `next_stages` | 后继计划：单个目标、元组（串行）或 `parallel(...)`（并行），每个目标可为 `Stage` 实例或 `Stage` 子类。必须写成类属性或实例属性值，写成方法抛 `FlowConfigError`；未声明视为叶子 Stage |
| `description` | 只读属性：Stage 子类自身（或最近的 Stage 子类基类）的 docstring；直接构造的 `Stage(...)` 实例没有 docstring，返回 `None`。会出现在 Flow 计划载荷与控制台节点详情中 |

- Stage **不再拥有** `timeout`、`retry`、`on_error`、`retry_unfinished`、`next_limit`、`executor` 等配置；
  重试/超时/失败策略都在 Job 上。并发上限也不在 Stage 上，而由各 `parallel(...)` 组的 `max_workers` 决定；
  执行环境由 `Flow(entry_executor=...)` 与所在 `parallel(executor=...)` 组决定。
  Stage 状态也没有 `skipped`。
- Stage 每次进入（visit）只执行一次 Job 计划，不重试；`ctx.attempt` 是 Stage 的 `visits` 计数，
  `ctx.job_attempt` 是当前 Job 的尝试序号（Stage 级钩子为 0）。
- 并行组内写同一个 `state` 键时按提交顺序合并（last-writer-wins），引擎不报错也不重试。
- 类式定义（推荐）与显式构造/动态拼装：

```python
class Collect(Stage[TaskState]):
    name = "collect"
    policies = (Policy(key="api", min_interval=0.5),)
    next_stages = (Parse,)

    @job(name="page", timeout=60, retry=RetryPolicy(max_attempts=2, backoff=1.0),
         on_error="skip")
    def page(self, ctx: Context[TaskState]) -> None:
        ...

    jobs = (page,)
```

```python
@job(name="page", timeout=60)
def page(ctx: Context[TaskState]) -> None:
    ...


collect = Stage(name="collect", jobs=(page,))
```

`@stage` 单 Job 简写与“普通可调用对象直接作为 Stage/后继”已移除；`@job` 把函数或类方法包成 `Job`，
供 `Stage(jobs=...)` 或 `Stage` 子类组合。`as_stage(item)` 只规范化 `Stage` 实例或 `Stage` 子类；无法转换时抛
`FlowConfigError`。process 入口 Stage、process Job 组内的 Job 及其钩子必须可按模块路径导入还原（禁止 lambda / 闭包 / 局部定义）。

### 类内绑定与 Job 计划

```python
class Collect(Stage[TaskState]):
    name = "collect"
    jobs = (parallel(fetch_a, fetch_b, max_workers=2), Job(save, name="save"))
    hooks = Hooks()

    @job(name="fetch_a")
    def fetch_a(self, ctx: Context[TaskState]) -> None:
        ...

    @job(name="fetch_b")
    def fetch_b(self, ctx: Context[TaskState]) -> None:
        ...

    @hooks.on_start
    def before(self, ctx: Context[TaskState]) -> None:
        ...
```

- 每个 Stage 实例获得类体 `Hooks` 与全部 `Job` 的独立副本；实例化时把类体内第一个参数为 `self` 的 Job
  方法 / 钩子方法绑定到实例。
- `staticmethod` 解包后不绑定，`classmethod` 构造期抛 `FlowConfigError`。
- Stage 属性在 Flow 构建通过校验后冻结：此后修改任意 Stage 属性（包括 `name`）抛 `FlowConfigError`；
  `Hooks` 本身不冻结（运行期仍可增删监听器）。

## Flow

```python
class Flow(Generic[S]):
    def __init__(
        self,
        *,
        name: str,
        entry: Stage[S] | type[Stage[S]],
        policies: Sequence[Policy] = (),
        hooks: Hooks[RunSnapshot] | None = None,
        entry_executor: Backend | str | None = None,
    ) -> None

    name: str
    plan: FlowPlan                     # 已编译的只读计划树
    stages: tuple[Stage[Any], ...]
    policies: tuple[Policy, ...]
    hooks: Hooks[RunSnapshot]
    entry_executor: Backend            # 默认 Backend.THREAD

    def stage(self, name: str) -> Stage[Any]      # 未知名抛 FlowConfigError
    def index_of(self, name: str) -> int          # 未知名抛 FlowConfigError
    def describe(self) -> str
    def build(
        self,
        *,
        store: StateStore,
        executor: Executor | None = None,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] | None = None,
        run_lease: float | None = 30.0,
        defer_retries: bool = False,
        app_scope: ResourceScope | None = None,
    ) -> Engine[Any]
```

`Flow` 从 `entry` 出发解析后继计划树：元组按声明顺序串行，`parallel(...)` 组并发，每个 Stage 的
`next_stages` 继续展开自己的分支；任一 Stage 失败即停止启动新 Stage，在飞 Stage 跑完后整个 Run 失败。
计划树的编译、静态校验、Stage 索引、`describe()`、就绪 Stage 计算与控制面载荷由 `crawlflow/plan.py` 的
`FlowPlan` 负责，通过 `flow.plan` 只读访问；`Flow.stage()` / `index_of()` / `describe()` 与 `flow.plan`
上的同名接口一致，Engine 与 FastAPI 适配器不直接读取计划内部结构。`flow.plan.payload()` 的每个 Stage 节点
携带 `name`、`description`（Stage 子类 docstring）与 `jobs`，每个 Job 项携带 `name`、`description`（Job 函数
docstring）、`timeout`、`on_error`、`is_async` 与 `retry{max_attempts,backoff}`；`plan` 树的 Stage 节点同样带
`description`。这些字段直接用于 Flow 详情 API 与控制台拓扑节点侧栏，未写 docstring 时为 `null`。
`entry_executor` 接受 `Backend` / `"thread"` / `"process"` / `None`（默认 `thread`），只决定入口 Stage 的
执行环境（`"process"` 时整个入口 Stage 在 spawn 子进程运行），不继承给入口 Stage 的后继；后继默认回到
`thread` 环境，需要进程隔离时由后继计划中的 `parallel(..., executor="process")` 组声明。

校验分两处：`Job` / `Stage` / `Hooks` 在自身构造时校验字段与监听器签名（类体里尚未绑定的方法先按含
`self` 的形态放行）；`Flow` 构建期再对已绑定的定义复核一遍，并检查跨 Stage 的结构：

- `name` 必须是非空字符串（空白视为空）；`hooks` 若非 `None` 必须是 `Hooks` 实例；
- `entry` 必须为 `Stage` 实例或 `Stage` 子类（`as_stage` 规范化；普通可调用对象拒绝）；沿 `next_stages` 展开整棵计划，Stage 名必须非空且唯一；
  出现环、重复 Stage 或方法形式 `next_stages` 抛 `FlowConfigError`；
- 并行组（`JobGroup` / `StageGroup`）构造时校验非空、`max_workers`（`None` 或正整数，非 `bool`，`0` 拒绝）
  与 `executor`（`None` 默认 `thread`，或 `"thread"` / `"process"`）；`Flow` 构建期沿计划树按执行环境
  （`entry_executor` 与所在 `parallel` 组）校验，禁止 process 环境内再出现 process Job 组或 process
  Stage 组（嵌套 process 抛 `FlowConfigError`）；
- 每个 Stage：`policies` 是 `Policy` 元组；`hooks` 为 `Hooks` 且
  监听器签名可接受（`on_start`/`on_end` 1 参，`on_error` 2 参）；`jobs` 非空且只含 `Job`/`JobGroup`，
  组内只含 `Job`，Job 名非空且 Stage 内唯一；Stage 自身没有 `executor`；
- 每个 Job：`timeout` 若设置必须 `> 0`；`retry` 是 `RetryPolicy`；`on_error` 是 `OnError` 枚举；
  Job 自身没有 `executor`；Job 可调用对象必须能接受 1 个参数；Job `hooks` 为 `Hooks` 且签名合法；
- process 入口 Stage（含其 Job 与 Stage/Job 钩子）与 process Job 组内的 Job（含其钩子）必须可被 `pickle`
  序列化（顶层可导入定义），否则构建期抛 `FlowConfigError`；
- `Flow.policies` 必须是 `Policy` 实例序列。

校验通过后冻结所有 Stage 的属性。

`describe()` 按计划顺序输出 Stage、每个 Stage 的 Job 名与直接后继，例如：

```text
flow 'tax' stages=(collect, parse)
  collect  jobs=(collect)  next=(parse)
  parse  jobs=(parse_a, parse_b)
```

`build()` 接受 `run_lease`（驱动该 Flow 的 Run 租约秒数，默认 30；`None` 关闭租约，仅限单进程且不防重复
驱动；非正数抛 `ValueError`）与 `defer_retries`（`backoff > 0` 的重试改为持久化 `retry_at` 并让出 worker，
`App` 默认开启），以及 `app_scope`（与 `App` 共享的 App 级 `ResourceScope`；省略时该引擎没有 App 作用域，
请求 `scope="app"` 会抛 `ResourceError`）。租约由引擎在驱动期间心跳续约，停止时释放。Flow 级 `policies` 在 Stage 自身
策略之前收集；同一 key 取更小容量，按 key 全局排序后依次获取（避免多策略死锁）。

## Context

```python
class RunServices(Protocol):
    def checkpoint(self) -> None: ...
    def acquire(self, key: str, factory: Callable[[], Any],
                dispose: Callable[[Any], Any] | None = None) -> Any: ...
    def on_cleanup(self, fn: Callable[[], Any]) -> None: ...
    def acquire_scoped(self, scope: str, key: str, factory: Callable[[], Any],
                       dispose: Callable[[Any], Any] | None) -> Any: ...
    def resolve(self, ref: ResourceRef, *, scope: str = "run",
                lease: float | None = None) -> Any: ...
    def wait(self, name: str, timeout: float | None = None, *,
             job: str | None = None) -> Any: ...
    def emit(self, name: str, data: dict[str, Any]) -> None: ...

@dataclass
class Context(Generic[S]):
    run_id: str
    stage: str
    attempt: int
    state: S                       # 可序列化，随快照持久化
    runtime: dict[str, Any] = field(default_factory=dict)   # 活对象，不持久化
    services: RunServices | None = field(default=None, repr=False)
    job: str | None = None         # 当前 Job 名；Stage 级钩子为 None
    job_attempt: int = 0           # 当前 Job 尝试次数（从 1 起）；Stage 级钩子为 0

    def require_state(self, *, key: str) -> Any
    def require_runtime(self, *, key: str) -> Any
    def acquire(self, key: str, factory: Callable[[], Any], *,
                dispose: Callable[[Any], Any] | None = None,
                scope: ScopeName = "run") -> Any
    def resolve(self, ref: ResourceRef | Mapping[str, Any], *,
                scope: ScopeName = "run", lease: float | None = None) -> Any
    def on_cleanup(self, fn: Callable[[], Any]) -> None
    def wait(self, name: str, *, timeout: float | None = None) -> Any
    def emit(self, name: str, data: Mapping[str, Any] | None = None) -> None
    def checkpoint(self) -> None
```

`Context` 没有 `spawn` / `join`：0.7 已移除子 Run。

| 方法 | 行为 |
| --- | --- |
| `require_state(key=)` | 读 `state[key]`；缺失抛带 Stage 名的 `KeyError` |
| `require_runtime(key=)` | 读 `runtime[key]`；缺失抛带 Stage 名的 `KeyError` |
| `acquire(key, factory, *, dispose=None, scope="run")` | 在指定作用域（`run` / `task` / `app`）按 key 惰性构建一次并缓存；`scope="run"` 同时写入 `ctx.runtime`；`dispose` 登记到该作用域 LIFO 清理；无引擎或作用域不可用抛 `CrawlflowError` / `ResourceError`；未知 scope 抛 `ValueError` |
| `resolve(ref, *, scope="run", lease=None)` | 规范化 `ResourceRef` 并在作用域内解析缓存；校验身份（失败抛 `ResourceStaleError`），可选申请持久化租约（冲突抛 `ResourceLeaseError`，`lease <= 0` 抛 `ValueError`，process 子进程不可用抛 `ResourceError`）；作用域关闭时释放租约与资源 |
| `on_cleanup(fn)` | 登记清理回调到当前 Run/子进程作用域（LIFO、单次）；非可调用抛 `TypeError`；无引擎抛 `CrawlflowError`；已关闭作用域立即执行 |
| `wait(name, *, timeout=None)` | 取同 `name` 待消费信号或在 `waiting` 挂起；`name` 非空、`timeout` 为 `None` 或 `>0`；挂起时释放 worker/准入槽位（thread 运行作用域保留），Run 转 `waiting`；超时后重跑抛 `WaitTimeoutError`；无引擎抛 `CrawlflowError` |
| `emit(name, data=None)` | 校验名称 `[A-Za-z0-9_.-]+` 与映射数据，追加 `custom` 事件；负载不可序列化抛 `StateSerializationError`；无引擎抛 `CrawlflowError` |
| `checkpoint()` | 运行被暂停/取消时抛 `RunInterrupted`，Stage 回到 `pending`；无引擎时为空操作；process 内通过子进程协作标志响应 |

- `state` 是 Stage 开始时的深拷贝；每个 Job 又从 Stage 工作副本深拷贝出发，成功后只合并变化的键。
  Stage 成功才把工作副本相对原状态的差异提交回快照；**失败 Stage 的 `partial_state` 保留在快照供续跑，
  但不会合并进已提交的 `run.state`**（`on_error` 钩子的写入除外）。正在运行时注入的 `state` 对在途 Stage
  不可见，需 `pause → inject → resume` 才生效。
- `ctx.attempt` 是本次 Stage 进入序号（`StageSnapshot.visits`）；`ctx.job` / `ctx.job_attempt` 由引擎在
  Job 调用与 Job 钩子中填写，Stage 级钩子看到 `None` / `0`，Job 调用与 Job 钩子看到当前 Job 名与从 1 起的
  尝试序号。
- 清理作用域：thread 后端按 Run 维护并跨 `pause` / `waiting` 保留，Run `succeeded`/`failed`/`cancelled`、
  `close_run_scope` 或 `engine.close()` 时 LIFO 清理；Job 每次尝试另有 `task` 作用域在尝试结束时强制清理；
  `app` 作用域由 App 持有并在 `App.close()` 排空执行器后清理；process 作用域属于子进程，结束/异常/等待挂起退出前
  清理（超时/强杀不保证）。清理失败只追加 `cleanup_failed` 事件（Job 任务作用域附带 `job` 字段）并记日志，
  不覆盖原始错误。详见 [资源与生命周期](../guides/resources.md)。
- 没有 `services` 的独立 `Context` 上，`acquire`/`resolve`/`on_cleanup`/`wait`/`emit` 抛 `CrawlflowError`，
  `checkpoint()` 为空操作。

### 异步 Job 与事件循环

- 同步 Job 直接调用；配置 `timeout` 时在守护线程中执行并 `join(timeout)`，超时抛 `StageTimeoutError`。
- `async def` Job（或返回 awaitable 的 Job、`async def` 钩子）在**调用线程**内新建 asyncio 事件循环运行，
  `timeout` 用 `asyncio.wait_for` 实现，超时抛 `StageTimeoutError`。
- 如果调用线程已经处于运行中的 asyncio 事件循环内（例如在 `async def` 服务处理函数里同步驱动引擎），
  引擎拒绝执行异步 Job/钩子并抛 `CrawlflowError`（提示改用同步 Stage 或在 worker 线程运行引擎）。
- 0.7 不再检测或适配 gevent monkey-patch 环境。

## Policy 与 Coordinator

```python
@dataclass(frozen=True)
class Policy:
    key: str
    min_interval: float | None = None    # >= 0
    max_concurrency: int | None = None   # >= 1
    exclusive: bool = False

    def resolve(self, values: dict[str, Any]) -> str
    @property
    def capacity(self) -> int | None     # exclusive 时为 1，否则 max_concurrency

class Coordinator:
    def __init__(self, *, clock: Callable[[], float] | None = None) -> None
    def acquire(self, policy: Policy, *, key: str,
                abort: Callable[[], bool] | None = None) -> Permit | None
    def wake_all(self) -> None
```

- `key` 是模板，`{run_id}`、`{stage}`、`{flow}` 及任意 `state` 键可用；引用未知值抛 `KeyError`。
- `acquire` 阻塞到策略允许进入；`abort` 为真时返回 `None`（暂停/取消时不再等待）。返回的 `Permit`
  支持 `with`，退出时释放；也可显式 `release()`。
- 协调许可围绕单个 Stage 的一次执行获取（`Flow.policies + Stage.policies`）；`Coordinator` 是
  **进程内**的：多进程各自计数，不提供全局保证。

## Engine

```python
class Engine(Generic[S]):
    def __init__(self, *, flow: Flow[S], store: StateStore,
                 executor: Executor | None = None,
                 sleep: Callable[[float], None] | None = None,
                 clock: Callable[[], float] | None = None,
                 run_lease: float | None = 30.0,
                 defer_retries: bool = False,
                 app_scope: ResourceScope | None = None) -> None

    flow: Flow[S]
    store: StateStore
    executor: Executor
    app_scope: ResourceScope | None    # 与 App 共享的 App 作用域；裸 Engine 默认 None

    def create(self, *, run_id: str,
               initial_state: dict[str, Any] | None = None,
               status: RunStatus = RunStatus.RUNNING,
               labels: Mapping[str, str] | None = None,
               priority: int = 0) -> RunSnapshot                  # 只建记录
    def run(self, *, run_id: str,
            initial_state: dict[str, Any] | None = None) -> RunSnapshot   # 创建并阻塞执行
    def resume(self, *, run_id: str) -> RunSnapshot               # 续跑并阻塞
    def checkpoint(self, run_id: str) -> None
    def close(self) -> None
    def close_run_scope(self, run_id: str, *, emit: bool = True) -> None
```

- `create`：`run_id` 已存在抛 `RunExistsError`；写入初始快照并追加 `run_started`（`status=QUEUED` 时追加
  `run_queued`）。初始化为每个 Stage 创建 `StageSnapshot` 与每个 Job 的 `JobSnapshot`。
- 计划调度：`_advance` 按后继计划找出就绪 `pending` Stage；串行项前一项的整棵子树完成后才进入下一项，
  `parallel(...)` 组按组自身的 `max_workers`（`None` 不限）并发提交多个 Stage。每个 Stage 单次进入只执行一次
  Job 计划（不重试、无环回）。任一 Stage 为 `failed` 且无在途 Stage 任务时收尾为 Run `failed`；全部
  Stage `succeeded` 时收尾为 Run `succeeded`。就绪 Stage 存在未过期 `WaitRecord` 时，Run 转
  `waiting` 并追加 `run_waiting` 后退出驱动（等待会阻止新的 Stage 启动，在飞 Stage 仍会跑完）。
- `run` = `create` + 驱动到停止；无就绪/在途任务且存在未过期等待时停在 `waiting`。直接 `Engine.run`
  对 Job `RetryPolicy.backoff > 0` 采用阻塞 `sleep` 重试。
- `resume`：`succeeded`/`failed`/`cancelled` 直接返回不做任何事；`paused` 时把仍为 `running` 的 Stage
  重置为 `pending`、运行置 `running`，然后驱动到停止；若已有 Stage 进入过会追加 `run_resumed`
  （`reason="manual"`）。要继续失败的运行需先 `ControlPlane.retry`。租约被其他驱动者持有时抛
  `RunLockedError`，不会执行任何 Stage。
- 续跑采用 Job 级恢复：Stage 以快照 `state` 叠加 `partial_state` 为工作副本，`StageSnapshot.jobs` 中已
  `succeeded` 的 Job 跳过。
- `checkpoint(run_id)`：运行暂停/取消时抛 `RunInterrupted`；只读运行状态，不加载 `state`；未知 Run 抛
  `RunNotFoundError`。
- `close`：若引擎自建执行器则 `shutdown(wait=True)`，关闭全部 Run 作用域、清空运行状态并停止资源租约续租线程
  （`LeaseKeeper`）；App 作用域不由引擎关闭，由 `App.close()` 负责。
- `close_run_scope`：LIFO 关闭指定 Run 作用域的 runtime 资源/清理回调；`emit=False` 不追加
  `cleanup_failed` 事件（仍记日志）；终态/取消/关闭时自动调用。

## Executor

```python
class Executor:
    def __init__(self, *, max_workers: int = 8,
                 coordinator: Coordinator | None = None,
                 process_workers: int = 1,
                 max_tasks_per_child: int | None = None,
                 cancel_grace: float = 5.0) -> None
    @property
    def max_workers(self) -> int
    coordinator: Coordinator

    def submit(self, fn: Callable[[], None]) -> Future[None]
    def run_process(self, request: ProcessRequest, *, timeout: float | None,
                    status: Callable[[], Any] | None = None) -> ProcessResult
    def reset(self, run_id: str) -> None
    def notify_stopped(self, run_id: str) -> None
    def forget(self, run_id: str) -> None
    def wait_stopped(self, run_id: str, poll: Callable[[], bool], *,
                     timeout: float | None = None,
                     abort: Callable[[], bool] | None = None) -> bool
    def shutdown(self, *, wait: bool = True) -> None
```

固定大小线程池（**不会扩容**）加可控 spawn 进程池（懒创建）。0.7 删除了 join 线程预留
（`begin_join`/`end_join`）与子 Run 容量守卫。进程池参数校验：`process_workers >= 1`、
`max_tasks_per_child >= 1` 或 `None`、`cancel_grace >= 0`；超时 `terminate → kill` 抛
`StageTimeoutError`，取消宽限后强杀抛 `RunInterrupted`，子进程异常退出抛 `ProcessExecutionError`。
`Flow(entry_executor="process")` 的入口 Stage 在子进程内执行整个 Stage（父进程调用
`run_process(timeout=None)`，Job 的 `timeout` 在子进程内生效）；`parallel(..., executor="process")` 的 Job 组
由组自己的进程池执行单 Job 尝试，父进程以 Job `timeout` 硬超时；`max_workers` 为组池容量，通过
`new_process_pool(max_workers)` 复用 `max_tasks_per_child` / `cancel_grace` 配置，不受全局 `process_workers`
限制；`Executor.process_workers` 只限制 `entry_executor="process"` 的全局入口进程池。
约束与容量公式见[部署与安全](../guides/deployment.md)。

## App

```python
class App:
    def __init__(self, *, store: StateStore, flows: Sequence[Flow[Any]],
                 workers: int = 4, poll_interval: float = 0.2,
                 on_event: Sequence[RunEventListener] = (),
                 executor: Executor | None = None,
                 run_lease: float | None = 30.0,
                 strict_events: bool = False,
                 max_active_runs: int | None = None,
                 label_limits: Mapping[str, int] | None = None,
                 log_context: bool = False,
                 ui: bool = False) -> None
    store: StateStore
    control: ControlPlane
    executor: Executor
    resources: ResourceScope            # App 级资源作用域（App.close() 时清理）

    def flows(self) -> list[str]
    def add_maintenance(self, name: str, fn: Callable[[threading.Event], Any], *,
                        interval: float, run_immediately: bool = False) -> None
    def open(self) -> App
    def close(self, *, timeout: float = 5.0) -> None
    def __enter__(self) -> App
    def __exit__(self, *exc_info: object) -> None
    def start(self, *, flow: str, run_id: str | None = None,
              state: dict[str, Any] | None = None,
              labels: Mapping[str, str] | None = None,
              priority: int = 0, delay: float = 0.0) -> RunSnapshot   # 入队并返回
    def resume(self, *, run_id: str) -> RunSnapshot
    def api_router(self, *, prefix: str = "/api/v1",
                   auth: Callable[..., Any] | None = None,
                   ui: bool | None = None,
                   ui_prefix: str | None = "/ui") -> Any
    is_open: bool
```

- `open()`：启动后台调度/回收线程、`workers` 个 worker 线程与已注册维护任务线程。调度线程周期性回收租约已过期且无 pending
  指令的 `running` 运行、按优先级/FIFO 准入到期 `queued` Run（含延迟启动与到期重试）、处理 `waiting`
  等待超时。重复 `open()` 抛 `RuntimeError`；关闭后再次 `open()` 会重建自建 `Executor` 与 App 作用域
  （外部传入的 `Executor` 由宿主负责）。也可以把 `App` 作为上下文管理器使用。
- `close(timeout=5.0)`：置停止事件并取消本进程内活跃 Run，等待全部后台线程（调度、worker、维护任务）退出；
  若超过 `timeout` 仍有线程存活则抛 `RuntimeError` 且不释放任何资源，可此后重试。成功后依次关闭自建执行器
  （`shutdown(wait=True)`）、`FlowRegistry`（含各引擎 Run 作用域与租约续租线程）、App 作用域（记录清理失败日志）
  并复位。外部传入的 `Executor` 不会被 shutdown。
- `resources`：`App` 持有的 `ResourceScope`，供 `scope="app"` 与 `App.resources.acquire(...)` 共享跨 Run 资源，
  在 `App.close()` 排空执行器后按 LIFO 清理。
- `add_maintenance(name, fn, *, interval, run_immediately=False)`：注册单进程周期维护任务。仅可在未打开时注册
  （已打开抛 `RuntimeError`）；`name` 非空且唯一、`fn` 可调用、`interval > 0`（拒绝 `bool`），否则 `ValueError`。
  任务线程串行执行 `fn(stop_event)` 且不重叠，`run_immediately=True` 先执行一次再按 `interval` 等待；异常只记日志
  不影响循环；`close()` 置停止事件并等待线程退出。详见 [资源与生命周期](../guides/resources.md#单进程维护任务)。
- `start`：`flow` 未注册抛 `FlowConfigError`；`run_id` 必须匹配 `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`
  （否则 `ValueError`），冲突抛 `RunExistsError`；`state` 不可序列化抛
  `StateSerializationError`；`labels` 非映射/键为空/值非字符串、`priority` 非整数（含 `bool`）、
  `delay < 0` 抛 `ValueError`。配置了 `max_active_runs`/`label_limits` 或 `delay > 0` 时初始状态为
  `queued`，否则 `running`；写入 `START` 指令（`delay > 0` 带 `due_at`）；`delay <= 0` 且初始 `queued`
  时立即尝试准入。立即返回最新快照。
- `resume`：要求 App 已打开；未知运行抛 `RunNotFoundError`；`succeeded` 抛 `ConflictError`；等待该运行在
  本进程内空转后调控制面 `resume` 并入队。
- `max_active_runs`：同时 `running` 的 Run 上限（`>=1` 或 `None`）；`label_limits` 形如
  `{"tenant:tax": 2}`，键必须 `key:value`、值为正整数（非 `bool`）。
- `on_event`：附加到内部 `EventHooks` 的事件监听器序列；`strict_events=True` 时监听器异常重新抛出
  （测试/调试用），默认只记日志，不影响运行语义。
- `log_context`：为 `True` 时幂等为 root logger 所有 handlers 安装 `LogContextFilter`。
- `ui`：内置单文件控制台的默认开关，默认 `False`（不注册 UI 路由）；非布尔值抛 `ValueError`。需通过
  `App(ui=True)` 或 `App.api_router(ui=True)` 显式开启（`ui=None` 继承）；控制台只调用 `/api/v1`。
  `App.open()` 不创建 HTTP 服务，宿主负责挂载与鉴权。
- `run_lease`：驱动 Run 的租约秒数（默认 30；`None` 关闭，仅限单进程）。
- `flows()`：返回已注册 Flow 名（排序后）。
- `api_router(prefix="/api/v1", auth=None, ui=None, ui_prefix="/ui")`：唯一的 HTTP 控制面路由，提供版本化
  标准 REST API（响应模型/OpenAPI、统一错误信封、游标分页、ETag/`If-Match`、幂等信号与 SSE）与可选单文件
  控制台；`auth` 为 FastAPI 依赖并应用于除 `/health` 外的路由（启用 `ui` 时 `/ui` 也受保护）；`ui=None`
  继承 App 的 `ui` 配置，`ui_prefix=None` 关闭控制台；缺少 FastAPI 时抛带安装提示的 `RuntimeError`。详见
  [控制面与重试](../guides/control-plane.md#标准-rest-api)。
- `is_open`：App 当前是否已 `open()`（`/health` 使用）。

### HTTP 路由

`App.api_router(prefix="/api/v1", auth=None, ui=None, ui_prefix="/ui")` 暴露标准 REST API 与可选控制台
`GET /ui`；端点、请求/响应模型与错误契约见[控制面与重试](../guides/control-plane.md#标准-rest-api)，OpenAPI
由宿主 FastAPI 生成。没有旧 `/runs` 控制面路由、`/children` 路由或 Stage 可见性过滤。

## ControlPlane

```python
class ControlPlane:
    def __init__(self, *, store: StateStore,
                 clock: Callable[[], float] = time.time,
                 admit: Callable[[str], bool] | None = None,
                 on_terminal: Callable[[str], None] | None = None) -> None
```

方法均返回可 JSON 化的 `dict`/`list`（载荷形状以 `TypedDict` 描述）：

| 方法 | 返回 | 说明 |
| --- | --- | --- |
| `runs_page(statuses=None, flow=None, labels=None, created_after/before=None, updated_after/before=None, q=None, q_field="all", sort="updated_at", order="desc", cursor=None, limit=50)` | 分页载荷 | 服务端筛选、`q`/`q_field` 搜索与键集游标：`{items, limit, has_more, next_cursor, total}`；`q_field` ∈ `all`/`run_id`/`flow`/`label`（非法 400 `invalid_search_field`）；`sort` ∈ `updated_at`/`created_at`/`priority`，`order` ∈ `asc`/`desc`；游标绑定排序，非法 400 `invalid_cursor`；`total` 忽略游标与 `limit` |
| `runs_stats(flow=None, labels=None, created_after/before=None, updated_after/before=None, q=None, q_field="all")` | 统计载荷 | `{total, by_status, by_flow}`；筛选与 `runs_page` 相同但不含状态过滤；`by_status` 固定包含全部 7 个 Run 状态（缺失为 0），`by_flow` 按命中的 Flow 分组并同样补齐状态；非法 `q_field` 400 `invalid_search_field` |
| `run(run_id=)` | 详情 | 摘要 + `state` + `version` + `stages` + `labels` + `priority` + `waits` |
| `stages(run_id=)` | Stage 列表 | 全部 Stage 可见；含 `jobs` 列表 |
| `events_page(run_id=, after_seq=None, before_seq=None, tail=False, limit=50)` | 分页载荷 | `{items, limit, has_more, next_after_seq}`；默认按 `after_seq` 向后升序；`before_seq` 取该序号之前最新 `limit` 条（升序），`tail=True` 取最新 `limit` 条（升序）；三者互斥，`after_seq < 0` / `before_seq < 1` / 互斥冲突均 400 `invalid_query` |
| `events_feed(run_id=None, types=None, cursor=None, limit=50)` | 全局分页载荷 | `{items, limit, has_more, next_cursor}`；事件含 `run_id`，按 `(at, run_id, seq)` 排序，游标不透明 |
| `commands_page(run_id=, limit=100)` | 分页载荷 | `{items, limit, has_more}`；未知运行 404 |
| `delete(run_id=, expected_version=None)` | `None` | 仅终态且无 open 命令的运行可删；否则 409 `run_not_terminal`/`run_busy`；版本不符 409 `version_conflict`；删除快照、事件、命令与信号 |
| `retry(run_id=, stage=, mode=None, job=None, expected_version=None)` | `Command` 载荷 | 仅 `failed` Stage；该 Run 仍被其他驱动者持有时 409；只重置该 Stage 自身（无下游追踪），置 `pending`、Run 置 `queued`（注入 `admit` 时）或 `running`，入队 `start`（记录 `stage`）。`mode=None`/`"unfinished"` 保留已成功 Job 与 `partial_state`；`mode="all"` 清空 Job 摘要与 `partial_state` 整段重跑；`job=<name>` 与 `mode` 互斥，要求目标 Job 存在且为 `failed`（否则 404 `job_not_found` / 409 `job_not_failed`），只重置该 Job，其它失败 Job 保持；目标 Job 成功后若仍有 `on_error="abort"` 的失败 Job，Stage 仍失败，剩余仅 `skip` 失败时 Stage 可成功 |
| `signal_receipt(run_id=, name=, payload=None, signal_id=None)` | 收据 | 名称与 `signal_id` 非空；终态 409（同 `signal_id` 同请求返回 `created=False` 的幂等结果）；写入邮箱并追加 `signal_received`；命中 `waiting` 同名等待时唤醒为 `running` 或 `queued`，清该名等待，`run_resumed.reason="signal"`；负载不可序列化 400；同键不同请求 409 `signal_conflict` |
| `expire_wait(run_id=, name=, deadline=)` | 摘要或 `None` | 仅 `waiting` 且无同名待消费信号、存在 `deadline <= 传入 deadline` 的记录且当前时钟到点才超时唤醒（`reason="timeout"`，追加 `wait_timeout`，保留过期等待供重跑抛 `WaitTimeoutError`） |
| `pause(run_id=, expected_version=None)` | 摘要 | 仅 `running` → `paused`，追加 `run_paused` |
| `resume(run_id=, expected_version=None)` | 摘要 | `paused`/`cancelled` → `running` + 入队 `start`；`run_resumed` 带 `reason="manual"`；该 Run 仍被其他驱动者持有时 409 |
| `cancel(run_id=, expected_version=None)` | 摘要 | `queued`/`running`/`waiting`/`paused` → `cancelled`，追加 `run_cancelled` 并触发 `on_terminal(run_id)`（App 用于关闭 Run 作用域） |
| `inject(run_id=, state=, expected_version=None)` | 详情 | 合并 `state`；空对象或不可序列化 400；已 `succeeded` 409；版本不符 409（`code="version_conflict"`）；追加 `state_injected` |

所有干预方法接受可选 `expected_version`，与当前版本不符时抛 `ConflictError(code="version_conflict")`。
`ControlError` 带机器可读 `code` 属性（默认 `invalid_request`；`NotFoundError` 默认 `not_found`；
`ConflictError` 默认 `conflict`）。

`admit` 回调由 App 注入，用于 `retry` 与等待唤醒后尝试重新准入；`on_terminal` 在 `cancel` 时调用；
裸 `ControlPlane` 不提供回调时唤醒/重试目标为 `running`。控制面没有 `visible_stages`、`children` 或
`descendants`。

## StateStore 后端

```python
class InMemoryStateStore:
    def __init__(self, *, max_events_per_run: int | None = None,
                 command_lease: float | None = None,
                 codec: Codec | None = None,
                 clock: Callable[[], float] | None = None) -> None
    command_lease: float | None

class SQLiteStateStore:
    def __init__(self, path: str, *, max_events_per_run: int | None = None,
                 codec: Codec | None = None, busy_timeout: float = 5.0,
                 command_lease: float | None = None,
                 clock: Callable[[], float] | None = None) -> None
    command_lease: float | None

@runtime_checkable
class Codec(Protocol):
    def dumps(self, value: Any) -> str: ...
    def loads(self, text: str) -> Any: ...

class JsonCodec:
    """默认 codec：json.dumps(ensure_ascii=False) 与 json.loads，无静默类型转换。"""
```

两者都实现 `StateStore` 协议：

```python
@runtime_checkable
class StateStore(Protocol):
    @property
    def command_lease(self) -> float | None: ...
    def create_run(self, *, snapshot: RunSnapshot) -> RunSnapshot: ...
    def snapshot(self, *, run_id: str, include_state: bool = True) -> RunSnapshot | None: ...
    def run_status(self, *, run_id: str) -> RunStatus | None: ...
    def check_state(self, *, state: dict[str, Any]) -> None: ...
    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int: ...
    def append_event(self, *, event: RunEvent) -> RunEvent: ...
    def events(self, *, run_id: str, after_seq: int | None = None,
               limit: int | None = None, before_seq: int | None = None,
               tail: bool = False) -> list[RunEvent]: ...
    def runs(self, *, status: RunStatus | None = None,
             labels: Mapping[str, str] | None = None, limit: int = 50) -> list[RunSummary]: ...
    def query_runs(self, *, query: RunQuery) -> list[RunSummary]: ...
    def count_runs(self, *, query: RunQuery) -> int: ...
    def run_counts(self, *, query: RunQuery) -> dict[str, dict[str, int]]: ...
    def last_event_position(self) -> EventPosition | None: ...
    def all_events(self, *, after: EventPosition | None = None, run_id: str | None = None,
                   types: Sequence[EventType] | None = None, limit: int = 50) -> list[RunEvent]: ...
    def enqueue_command(self, *, run_id: str, stage: str | None = None,
                        kind: CommandKind = CommandKind.START,
                        due_at: float | None = None, priority: int = 0) -> Command: ...
    def claim_command(self, *, worker_id: str, now: float | None = None) -> Command | None: ...
    def next_pending_due(self, *, run_id: str) -> float | None: ...
    def has_open_command(self, *, run_id: str) -> bool: ...
    def commands(self, *, run_id: str | None = None, limit: int = 100) -> list[Command]: ...
    def delete_run(self, *, run_id: str, expected_version: int | None = None) -> None: ...
    def try_admit_run(self, *, run_id: str, active_limit: int | None,
                      label_limits: Mapping[str, int] | None,
                      now: float | None = None) -> bool: ...
    def add_signal(self, *, run_id: str, name: str, payload: Any = None,
                   signal_id: str | None = None) -> tuple[SignalRecord, bool]: ...
    def signal_record(self, *, signal_id: str) -> SignalRecord | None: ...
    def pending_signals(self, *, run_id: str,
                        name: str | None = None) -> list[SignalRecord]: ...
    def ack_signals(self, *, signal_ids: Sequence[str]) -> None: ...
    def renew_command(self, *, command_id: str, worker_id: str) -> bool: ...
    def complete_command(self, *, command_id: str, result: str,
                         worker_id: str) -> None: ...
    def claim_run(self, *, run_id: str, owner: str, lease: float) -> bool: ...
    def renew_run(self, *, run_id: str, owner: str, lease: float) -> bool: ...
    def release_run(self, *, run_id: str, owner: str) -> None: ...
    def run_owner(self, *, run_id: str) -> str | None: ...
    def claim_resource(self, *, kind: str, id: str, owner: str, lease: float) -> bool: ...
    def renew_resource(self, *, kind: str, id: str, owner: str, lease: float) -> bool: ...
    def release_resource(self, *, kind: str, id: str, owner: str) -> None: ...
    def resource_lease(self, *, kind: str, id: str) -> ResourceLease | None: ...
    def resources(self, *, kind: str | None = None,
                  limit: int = 50) -> list[ResourceLease]: ...
```

`StateStore` 没有 `children` 方法。`snapshot(include_state=False)` 跳过 `state` 读取；`events(limit=)`
在存储层截断；`events(tail=True)` 返回最新 `limit` 条（升序），`events(before_seq=)` 返回该序号之前最新
`limit` 条（升序）。`RunQuery` 包含状态/Flow/标签/时间过滤、`q` 与 `q_field`（`all`/`run_id`/`flow`/`label`）、
`sort_by`、`descending`、`after` 键集游标与 `limit`；`run_counts` 按 Flow 与状态聚合返回
`{flow_name: {status: count}}`，`last_event_position()` 返回全局最后一条事件的 `(at, run_id, seq)`（无事件时为
`None`），供 `GET /events/stream?tail=true` 从当前末尾起流。SQLite 使用 WAL 与 `busy_timeout`，表结构首次打开
时新建（含 `resource_leases` 表），**没有旧库迁移路径**。资源租约方法要求 `kind` / `id` / `owner` 非空字符串
且 `lease > 0`，否则抛 `ValueError`；同 owner 重新认领保留 `acquired_at`，过期租约可被他主接管，
`resource_lease` 返回记录（即使已过期），`resources` 按 `expires_at, kind, id` 排序。语义细节见
[状态存储](../guides/state-stores.md)与[资源与生命周期](../guides/resources.md)。

## 资源作用域、Resolver 与租约

```python
from crawlflow.resources import (
    LeaseKeeper,
    ResourceRef,
    ResourceScope,
    ScopeName,
    coerce_ref,
    register_resolver,
    release_resource,
    resolve_resource,
    unregister_resolver,
)

ScopeName = Literal["run", "task", "app"]

class ResourceScope:
    values: dict[str, Any]
    @property
    def closed(self) -> bool: ...
    def acquire(self, key: str, factory: Callable[[], Any],
                dispose: Callable[[Any], Any] | None = None) -> Any: ...
    def on_cleanup(self, fn: Callable[[], Any]) -> None: ...
    def close(self) -> list[tuple[str | None, str]]: ...  # LIFO 执行，返回失败列表

@dataclass(frozen=True)
class ResourceRef:
    kind: str
    id: str
    meta: dict[str, Any] = field(default_factory=dict)
    def to_dict(self) -> dict[str, Any]: ...
    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> ResourceRef: ...

def coerce_ref(value: ResourceRef | Mapping[str, Any]) -> ResourceRef: ...
def register_resolver(kind: str, resolve: Callable[[ResourceRef], Any], *,
                      verify: Callable[[ResourceRef, Any], bool] | None = None,
                      release: Callable[[ResourceRef, Any], Any] | None = None) -> None: ...
def unregister_resolver(kind: str) -> None: ...
def resolve_resource(ref: ResourceRef) -> Any: ...
def release_resource(ref: ResourceRef, value: Any) -> None: ...

class LeaseKeeper:
    def __init__(self, *, store: StateStore) -> None: ...
    def claim(self, *, kind: str, id: str, owner: str, lease: float) -> bool: ...
    def release(self, *, kind: str, id: str, owner: str) -> None: ...
    def close(self) -> None: ...
```

- 顶层导出：`ResourceRef`、`ResourceScope`、`register_resolver`、`unregister_resolver`；其余（`ScopeName`、
  `coerce_ref`、`resolve_resource`、`release_resource`、`LeaseKeeper`）从 `crawlflow.resources` 导入。
- `register_resolver` 每个 `kind` 只允许一个 resolver（重复注册抛 `ResourceError`）；`unregister_resolver`
  未注册时抛 `ResourceError`。`ResourceRef` 构造与 `from_dict` 的校验失败抛 `ResourceError`。
- `resolve_resource` 调用 resolver 的 `resolve`，有 `verify` 时校验身份（返回假值或异常会先尽力 `release` 并抛
  `ResourceStaleError`）；`release_resource` 在未注册 kind 时抛 `ResourceError`。
- `ResourceScope` 与 `LeaseKeeper` 通常不直接使用，由 `Context` / `Engine` / `App` 驱动；`App.resources` 暴露
  App 级作用域。完整用法见 [资源与生命周期](../guides/resources.md)。

## 状态模型

```python
class RunStatus(str, Enum):
    QUEUED = "queued"; RUNNING = "running"; WAITING = "waiting"
    PAUSED = "paused"; SUCCEEDED = "succeeded"
    FAILED = "failed"; CANCELLED = "cancelled"

class StageStatus(str, Enum):        # JobSnapshot.status 也用同一枚举
    PENDING = "pending"; RUNNING = "running"; SUCCEEDED = "succeeded"
    FAILED = "failed"

class CommandStatus(str, Enum):
    PENDING = "pending"; CLAIMED = "claimed"; DONE = "done"

class CommandKind(str, Enum):
    START = "start"; RETRY = "retry"

class EventType(str, Enum):
    RUN_QUEUED = "run_queued"; RUN_STARTED = "run_started"
    RUN_RESUMED = "run_resumed"; RUN_WAITING = "run_waiting"
    SIGNAL_RECEIVED = "signal_received"; WAIT_TIMEOUT = "wait_timeout"
    CLEANUP_FAILED = "cleanup_failed"; CUSTOM = "custom"
    RUN_SUCCEEDED = "run_succeeded"; RUN_FAILED = "run_failed"
    RUN_PAUSED = "run_paused"; RUN_CANCELLED = "run_cancelled"
    STATE_INJECTED = "state_injected"
    STAGE_STARTED = "stage_started"; STAGE_SUCCEEDED = "stage_succeeded"
    STAGE_FAILED = "stage_failed"
    JOB_STARTED = "job_started"; JOB_FINISHED = "job_finished"
    JOB_FAILED = "job_failed"; JOB_RETRY_SCHEDULED = "job_retry_scheduled"
    COMMAND_ENQUEUED = "command_enqueued"; COMMAND_CLAIMED = "command_claimed"
    COMMAND_DONE = "command_done"

@dataclass
class JobSnapshot:
    name: str
    status: StageStatus = StageStatus.PENDING
    attempts: int = 0
    started_at: float | None = None
    finished_at: float | None = None
    error: str | None = None
    retry_at: float | None = None       # 非阻塞延迟重试到期时间
    retry_attempt: int = 0              # 已安排重试次数

@dataclass
class StageSnapshot:
    name: str
    status: StageStatus = StageStatus.PENDING
    visits: int = 0
    started_at: float | None = None
    finished_at: float | None = None
    error: str | None = None
    jobs: dict[str, JobSnapshot] = field(default_factory=dict)
    partial_state: dict[str, Any] | None = None

@dataclass(frozen=True)
class WaitRecord:
    stage: str
    job: str | None
    name: str
    deadline: float | None
    created_at: float

@dataclass
class SignalRecord:
    id: str
    run_id: str
    name: str
    payload: Any
    created_at: float
    status: str = "pending"             # "pending" | "acked"
    acked_at: float | None = None

@dataclass(frozen=True)
class ResourceLease:
    kind: str
    id: str
    owner: str
    acquired_at: float
    expires_at: float

@dataclass
class RunSnapshot:
    run_id: str
    flow_name: str
    status: RunStatus
    version: int
    created_at: float
    updated_at: float
    stages: dict[str, StageSnapshot]
    state: dict[str, Any]
    error: str | None = None
    labels: dict[str, str] = field(default_factory=dict)   # 创建后不可修改
    priority: int = 0
    waits: list[WaitRecord] = field(default_factory=list)
    def summary(self) -> RunSummary

@dataclass(frozen=True)
class RunSummary:
    run_id: str
    flow_name: str
    status: RunStatus
    created_at: float
    updated_at: float
    error: str | None
    labels: dict[str, str] = field(default_factory=dict)
    priority: int = 0

@dataclass(frozen=True)
class RunEvent:
    run_id: str
    seq: int
    type: EventType
    at: float
    stage: str | None = None
    data: dict[str, Any] = field(default_factory=dict)

@dataclass
class Command:
    id: str
    run_id: str
    stage: str | None
    status: CommandStatus
    created_at: float
    claimed_at: float | None = None
    claimed_by: str | None = None
    done_at: float | None = None
    result: str | None = None
    kind: CommandKind = CommandKind.START
    due_at: float = 0.0
    priority: int = 0
```

`RunSnapshot` / `RunSummary` 没有 `parent_run_id`；`StageSnapshot` 没有 `attempts` / `retry_at` /
`retry_attempt`；`StageStatus` 没有 `SKIPPED`。`EventType` 的事件载荷与触发时点见
[状态机与事件](state-machine.md)（0.7 已删除 `sub_run_started`、`sub_run_finished`、`stage_skipped`、
`stage_retry_scheduled`）。序列化辅助 `job_to_dict` / `job_from_dict`、`stage_to_dict` / `stage_from_dict`、
`waits_to_list` / `waits_from_list`、`event_from_dict` 亦从 `crawlflow.state` 导入。

## 错误类型

公开异常均从 `crawlflow` 顶层导出（`RunSuspended` 仅在 `crawlflow.errors` 内部使用）：

```python
from crawlflow import (
    CommandError,
    ConflictError,
    ControlError,
    CrawlflowError,
    FlowConfigError,
    NotFoundError,
    ProcessExecutionError,
    ResourceError,
    ResourceLeaseError,
    ResourceStaleError,
    RunExistsError,
    RunInterrupted,
    RunLockedError,
    RunNotFoundError,
    SnapshotConflictError,
    StageTimeoutError,
    StateSerializationError,
    WaitTimeoutError,
)
```

继承关系：`CrawlflowError` 是所有异常基类；`FlowConfigError`、`RunExistsError`、`RunNotFoundError`、
`RunLockedError`、`RunInterrupted`、`SnapshotConflictError`、`StateSerializationError`、`CommandError`、
`StageTimeoutError`、`ProcessExecutionError`、`WaitTimeoutError`、`ResourceError` 直接继承它；
`ResourceStaleError` 与 `ResourceLeaseError` 继承 `ResourceError`；`ControlError`（定义在
`crawlflow.control.core`，构造参数 `(message, *, status_code=400)`）下有 `NotFoundError`（404）与
`ConflictError`（409）。触发条件与 HTTP 映射见[错误处理](errors.md)。

## log_context 与执行后端辅助

```python
from crawlflow.log_context import (
    LogContextFilter,
    current_log_context,
    install_log_context_filter,
    log_context,
)

current_log_context() -> dict[str, Any]
log_context(**fields: Any) -> ContextManager[None]    # None 值会移除字段
LogContextFilter()                                    # logging.Filter，写入 crawlflow_* 属性
install_log_context_filter(logger: logging.Logger | None = None) -> LogContextFilter

from crawlflow.process_backend import (
    ProcessPool, ProcessRequest, ProcessResult, _execute_request,
)
```

- `ProcessPool(max_workers=1, max_tasks_per_child=None, cancel_grace=5.0)` 管理 spawn 子进程池，
  `run(request, timeout=, status=)` 返回 `ProcessResult`；子进程内 `_execute_request` 用最小 `_ChildFlow`
  （只提供 `name` / `stages` / `policies` / `hooks` / `stage()`）复用 Engine 执行一次已准备的 Stage
  attempt 或 Job 调用。
- 顶层导出：`ProcessExecutionError`、`WaitTimeoutError`、`WaitRecord`、`SignalRecord`、`LogContextFilter`、
  `current_log_context`、`log_context`、`install_log_context_filter`。

## 子模块：worker / hooks / registry / 适配器

```python
from crawlflow.worker import claim_and_run, execute_pending_command, run_worker

claim_and_run(*, store, worker_id, runner, clock=time.time) -> Command | None
execute_pending_command(*, engine, store, worker_id) -> Command | None
run_worker(*, store, worker_id, runner, interval=1.0, once=False, stop=None) -> None

from crawlflow.control.rest import build_api_router, install_error_handlers
build_api_router(*, app: App, prefix: str = "/api/v1",
                 auth: Callable[..., Any] | None = None,
                 ui: bool | None = None,
                 ui_prefix: str | None = "/ui") -> APIRouter
install_error_handlers(app: FastAPI) -> None

from crawlflow.hooks import EventHooks, RunEventListener
from crawlflow.registry import FlowRegistry

RunEventListener = Callable[[RunEvent], None]
```

`EventHooks(store, *, on_event=None, strict=False)` 包装 `StateStore` 并转发完整协议（含 `runs(labels=)`、
`query_runs` / `count_runs` / `run_counts` / `last_event_position`、`events(before_seq=, tail=)`、
`enqueue_command(due_at=, priority=)`、`claim_command(now=)`、`next_pending_due`、`has_open_command`、
`try_admit_run`、`add_signal` / `pending_signals` / `ack_signals`、运行租约与资源租约方法等）；提供
`add(listener)` / `remove(listener)`、`subscribe(name, listener)` / `unsubscribe(name, listener)`
（名称同时匹配内置事件类型名与 `ctx.emit` 自定义事件名）。默认隔离：单个监听器异常只记日志；
`strict=True` 时在该事件的全部监听器执行后重新抛出首个异常。`store` 属性与 `command_lease` 透传底层存储。
`FlowRegistry(store=, executor=None, sleep=None, clock=None, run_lease=30.0, defer_retries=False, app_scope=None)`
按 Flow 名缓存引擎，并提供 `add / flows / engine / run / close` 以及 `set_executor` / `set_app_scope`
（供 `App` 在关闭后重新 `open()` 时重建自建执行器与 App 作用域）；App 使用 `defer_retries=True` 启用非阻塞
退避重试。
