# Python API

只列公开导出（见[参考概览](index.md)）的签名与字段。参数校验在构造期或调用期抛异常，类型见[错误处理](errors.md)。

## Job / ParallelGroup

`Job` 是一个叶子执行单元：普通函数或 `async def`，引擎自动识别。`parallel(*jobs)` 把若干 Job 组成一个
可并发步骤（实际并发数受 `Stage.concurrency` 约束）。

```python
class Job(Generic[S]):
    def __init__(
        self,
        fn: Callable[[Context[S]], Any],
        *,
        name: str | None = None,       # 默认取函数名
        timeout: float | None = None,
        retry: RetryPolicy | None = None,
        required: bool = True,
        hooks: Hooks[Context[S]] | None = None,
    ) -> None
    name: str
    timeout: float | None
    retry: RetryPolicy
    required: bool
    is_async: bool
    hooks: Hooks[Context[S]]

@dataclass
class ParallelGroup:
    jobs: tuple[Job[Any], ...]

def parallel(*jobs: Job[Any]) -> ParallelGroup      # 空参数 / 非 Job 抛 FlowConfigError
def job(*, name=None, timeout=None, retry=None, required=True,
        hooks=None) -> Callable[[JobCallable], Job[Any]]
```

| 属性 | 含义 |
| --- | --- |
| `name` | Stage 内唯一；出现在 `job_*` 事件与 `StageSnapshot.jobs` |
| `required` | `False` 时失败只记录（`job_failed` 带 `required: false`），Stage 继续 |
| `retry` | Job 自身重试，先于 Stage 重试 |
| `timeout` | 单 Job 超时；与 Stage 剩余截止时间取较小者 |
| `hooks` | Job 级生命周期钩子，见 [Hooks](#hooks) |

Job 返回一个已声明的 Stage 名表示**环回**（重置目标及传递下游后重跑）；一次尝试内多个名字或未知名字抛
`ContractError`。`@job` 返回 `Job` 实例；直接传给 `Stage(jobs=...)` 即可。`fn` 可以是普通函数、
`async def`、`staticmethod`；`classmethod` 构造期抛 `FlowConfigError`。类体内第一个参数名为 `self` 的
`@job` 方法在 `Stage` 实例化时绑定到实例。

## Hooks

```python
class Hooks(Generic[P]):
    def __init__(self, *, on_start=None, on_end=None,
                 on_error=None) -> None

    def on_start(self, fn: Callable[[P], Any]) -> Callable[[P], Any]
    def on_end(self, fn: Callable[[P], Any]) -> Callable[[P], Any]
    def on_error(self, fn: Callable[[P, BaseException], Any]) -> Callable[[P, BaseException], Any]
    def remove(self, kind: str, fn: Callable[..., Any]) -> None
    def clear(self, kind: str | None = None) -> None
    def copy(self) -> Hooks[P]
```

每个钩子位支持**多个监听器**：叠加装饰器按注册顺序追加；构造参数可传单个可调用对象或其序列。
同一钩子位重复登记同一个可调用对象抛 `FlowConfigError`；非可调用、未知 `kind` 同样抛 `FlowConfigError`。
`remove(kind, fn)` 移除单个监听器（不存在时为空操作），`clear(kind=None)` 清空指定或全部钩子位。
`Hooks` **不冻结**：运行期可随时增删监听器，每次触发对当前监听器元组取快照，修改只影响之后的触发。
每个 `Stage` 实例获得类体 `Hooks` 与全部 `Job` 的独立副本。

| 层 | 入参 `P` | 触发时点 | 次数 |
| --- | --- | --- | --- |
| Job | `Context` | `on_start` 每次调用前；`on_end` 业务成功后；`on_error` 最终失败/中断时 | `on_start`/`on_end` 每次调用（含重试）；`on_error` 仅最终一次 |
| Stage | `Context`（`job=None`、`job_attempt=0`） | `on_start` 每次尝试前；`on_end` 成功后；`on_error` 最终失败/中断时 | `on_start`/`on_end` 每次尝试；`on_error` 仅最终一次 |
| Flow | `RunSnapshot` | `on_start` 首次运行开始时；`on_end` 仅成功前；`on_error` 仅失败终态前 | 每个 Run 最多一次 |

- **统一执行链**：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件。`on_start` 与 `on_end` 都是执行
  环节：监听器共享同一 `Context`（前一个监听器的写入对后一个可见），全部通过后写入随结果一起提交；
  任一监听器抛错即中断后续监听器，按该层既有失败/重试路径处理，不提交成功结果。
- **事件顺序**：`*_started` 在 `on_start` 全部通过后、业务执行前发出；终态事件在 `on_end` 通过并提交后发出。
  `on_start` 失败时不发 `*_started`。
- **`on_error`**：只在最终失败/中断时触发一次，不在中间重试时触发；在失败快照提交与失败事件前执行；
  其状态写入随失败快照提交。`on_error` 自身异常只记日志，不覆盖原始错误，不重试，也不再递归触发钩子；
  同一槽位已有监听器的写入在该槽位失败时回滚。
- **Flow 也是执行环节**：`on_start` 只在首次运行触发（`resume` 不重触发）；其失败使 Run 不执行任何 Stage、
  以钩子错误落盘为 `failed`（并走 Flow `on_error`）。`on_end` 只在 `succeeded` 提交前触发；其失败把 Run
  改为 `failed`（错误为钩子异常）并走 Flow `on_error`，且不泄漏该钩子写入。`on_error` 只在 `failed`
  终态提交前触发，错误参数是 `snapshot.error` 字符串。`paused` / `cancelled` 是中间/非成功状态，不触发
  Flow 任何钩子（取消不触发 `on_end`）。
- 同步钩子直接调用；`async def` 钩子走引擎异步通道，无独立超时。

## Stage

`Stage` 是泛型类 `Stage[S]`，`S` 是 `state` 的类型。子类声明类属性 `jobs`，或用 `Stage(jobs=...)` 构造。

```python
class Stage(Generic[S]):
    name: str = ""
    jobs: Job[Any] | ParallelGroup | Sequence[Job[Any] | ParallelGroup] = ()
    concurrency: int = 1
    timeout: float | None = None
    on_error: OnError = OnError.ABORT
    retry: RetryPolicy = RetryPolicy()
    retry_unfinished: bool = True
    next_stages: tuple[str, ...] = ()
    next_limit: int | None = None
    policies: tuple[Policy, ...] = ()
    sub_run_policies: tuple[Policy, ...] = ()
    hooks: Hooks[Context[Any]] | None = None

    def __init__(self, *, name=None, jobs=None, timeout=None, on_error=None,
                 retry=None, next_stages=None, next_limit=None,
                 policies=None, sub_run_policies=None, concurrency=None,
                 retry_unfinished=None, hooks=None) -> None

    def iter_jobs(self) -> tuple[Job[Any], ...]    # 按声明顺序展开全部 Job
    def freeze(self) -> None                       # 冻结 Stage 属性；Flow 构建后自动调用
```

| 属性 | 含义 |
| --- | --- |
| `name` | Flow 内唯一名称，为空视为非法的 `FlowConfigError` |
| `jobs` | 有序 Job 计划，至少一个条目；可写单个 `Job` / `ParallelGroup`，或它们的序列（实例化后归一化为元组） |
| `concurrency` | 每个 `parallel` 组最多同时运行的 Job 数（`>= 1`，默认 1 即串行） |
| `timeout` | 单次尝试的总截止时间（秒，所有 Job 共享），`<=0` 非法；超时抛 `StageTimeoutError` |
| `on_error` | `OnError.ABORT`（默认，失败终止）或 `OnError.SKIP`（标记 `skipped`，下游继续） |
| `retry` | `RetryPolicy(max_attempts=1, backoff=0.0)` |
| `retry_unfinished` | `True` 时重试/恢复跳过已成功 Job（从落盘工作副本续跑） |
| `next_stages` | 前向边：成功后允许启动的 Stage 名元组；声明顺序不携带含义 |
| `next_limit` | 后续组在单次 Run 内的并发上限（`>= 1`）；要求 `next_stages` 非空，框架自动生成协调策略 |
| `policies` | 围绕该 Stage 自身执行获取的协调规则 |
| `sub_run_policies` | 围绕该 Stage 每个子 Run 获取的协调规则 |
| `hooks` | Stage 级生命周期钩子，见 [Hooks](#hooks) |

并行的 Job 或 Stage 写同一个 `state` 键时按提交顺序合并（last-writer-wins），引擎不报错也不重试。

### 函数式定义

```python
@job(name="page", timeout=60, required=False)
def page(ctx: Context[TaskState]) -> None:
    ...


@stage(name="collect", next_stages=("parse",),
       retry=RetryPolicy(max_attempts=2, backoff=3.0), timeout=600,
       on_error="skip", policies=(Policy(key="api", min_interval=0.5),))
def collect(ctx: Context[TaskState]) -> None:
    ...
```

`stage(...)` 返回装饰器，产出 `FunctionStage`（单 Job 的 Stage，Job 名与 Stage 名一致）。
`FunctionStage(fn, **same_kwargs)` 是等价构造。`as_stage(item)` 把 `Stage` 实例、`Stage` 子类或普通可调用
对象规范化为 Stage（普通可调用对象包装为单 Job Stage）；无法转换时抛 `FlowConfigError`。

### OnError / RetryPolicy

```python
class OnError(str, Enum):
    ABORT = "abort"
    SKIP = "skip"

@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 1   # >= 1
    backoff: float = 0.0    # >= 0，秒
```

## Flow

```python
class Flow(Generic[S]):
    def __init__(
        self,
        *,
        name: str,
        entry: Sequence[str],
        stages: Sequence[Stage[S] | Callable[[Context[S]], Any]],
        policies: Sequence[Policy] = (),
        hooks: Hooks[RunSnapshot] | None = None,
    ) -> None

    name: str
    entry: tuple[str, ...]
    stages: tuple[Stage[Any], ...]
    policies: tuple[Policy, ...]
    hooks: Hooks[RunSnapshot]
    unused: frozenset[str]                 # 从 entry 不可达，不执行

    def stage(self, name: str) -> Stage[Any]
    def index_of(self, name: str) -> int
    def dependencies(self, name: str) -> tuple[str, ...]
    def ancestors(self, name: str) -> frozenset[str]
    def descendants(self, name: str) -> frozenset[str]   # 含自身
    def group_policies(self, name: str) -> tuple[Policy, ...]   # 由上游 next_limit 合成
    def describe(self) -> str              # 拓扑序渲染：入口、边、并发上限与 unused
    def build(
        self,
        *,
        store: StateStore,
        executor: Executor | None = None,
        subrunner: SubRunner | None = None,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] | None = None,
        run_lease: float | None = 30.0,
    ) -> Engine[Any]
```

构造期静态校验：名称非空；至少一个 Stage；Stage 名唯一；`next_stages` 目标存在、不自指、不重复；无环（Kahn）；`entry` 非空、存在、无上游、无重复；`next_limit` 为正整数且配合 `next_stages`。`hooks` 必须是 `Hooks`，每个 Job / 钩子可调用对象的签名必须能接受 `Context`（`on_error` 还要能接受 `error`）。校验通过后冻结所有 Stage 的属性（`hooks` 不冻结，仍可在运行期增删监听器）：此后再改 Stage 属性抛 `FlowConfigError`。Flow 级 `policies` 在 Stage 自身策略**之前**获取；Stage 尝试前还会叠加由上游 `next_limit` 合成的组策略（同 key 取更小容量，按 key 全局排序申请）。

`run_lease` 是驱动该 Flow 的 Run 租约秒数（默认 30，`None` 关闭租约，仅限单进程且不防重复驱动）。
租约由引擎在驱动期间心跳续约，停止时释放。

## Context

```python
@dataclass
class Context(Generic[S]):
    run_id: str
    stage: str
    attempt: int
    state: S                       # 可序列化，随快照持久化
    runtime: dict[str, Any]        # 活对象，不持久化
    services: RunServices | None
    job: str | None = None         # 当前 Job 名；Stage 级钩子为 None
    job_attempt: int = 0           # 当前 Job 尝试次数；Stage 级钩子为 0

    def require_state(self, *, key: str) -> Any
    def require_runtime(self, *, key: str) -> Any
    def acquire(self, key: str, factory: Callable[[], Any]) -> Any
    def checkpoint(self) -> None
    def spawn(self, *, flow: str, state: dict[str, Any] | None = None,
              run_id: str | None = None) -> str
    def join(self, run_ids: Sequence[str], *, timeout: float | None = None) -> list[RunSummary]
```

| 方法 | 行为 |
| --- | --- |
| `require_state(key=)` | 读 `state[key]`；缺失抛带 Stage 名的 `KeyError` |
| `require_runtime(key=)` | 读 `runtime[key]`；缺失抛 `KeyError` |
| `acquire(key, factory)` | 若 `runtime[key]` 不存在则用 `factory` 构建一次，并行 Stage 共享同一对象 |
| `checkpoint()` | 运行被暂停/取消时抛 `RunInterrupted`，Stage 回到 `pending`；无引擎时为空操作 |
| `spawn(...)` | 启动一个子 Run，立即返回其 `run_id`（不阻塞）；需宿主 `SubRunner` |
| `join(run_ids, timeout=)` | 阻塞直到每个子 Run 停止，返回 `RunSummary` 列表；返回前子 Run 的 `sub_run_finished` 已写入父事件流；子 Run 失败是数据不是异常；本 Run 被暂停/取消时抛 `RunInterrupted`；`timeout` 到期抛 `SubRunError`；执行器无可留给子 Run 的 worker 时立即抛 `SubRunError` |

`state` 是 Stage 开始时的深拷贝；每个 Job 又从 Stage 工作副本深拷贝出发，成功后只合并变化的键。
Stage 成功才把变更提交回快照；正在运行时注入的 `state` 对在途 Stage 不可见。`job` / `job_attempt`
由引擎在 Job 调用与 Job 钩子中填写；Stage 级钩子看到 `None` / `0`。

## Policy 与 Coordinator

```python
@dataclass(frozen=True)
class Policy:
    key: str
    min_interval: float | None = None    # >= 0
    max_concurrency: int | None = None   # >= 1
    exclusive: bool = False

    def resolve(self, values: dict[str, Any]) -> str
    capacity: int | None     # exclusive 时为 1，否则 max_concurrency

class Coordinator:
    def __init__(self, *, clock: Callable[[], float] | None = None) -> None
    def acquire(self, policy: Policy, *, key: str,
                abort: Callable[[], bool] | None = None) -> Permit | None
    def wake_all(self) -> None
```

- `key` 是模板，`{run_id}`、`{stage}`、`{flow}` 及任意 `state` 键可用；引用未知值抛 `KeyError`。
- `acquire` 阻塞到策略允许进入；`abort` 为真时返回 `None`（暂停/取消时不再等待）。返回的 `Permit`
  支持 `with`，退出时释放；也可显式 `release()`。
- `Coordinator` 是**进程内**的：多进程各自计数，不提供全局保证。

## Engine

```python
class Engine(Generic[S]):
    def create(self, *, run_id: str,
               initial_state: dict[str, Any] | None = None,
               parent_run_id: str | None = None) -> RunSnapshot   # 只建记录
    def run(self, *, run_id: str,
            initial_state: dict[str, Any] | None = None,
            parent_run_id: str | None = None) -> RunSnapshot      # 创建并阻塞执行
    def resume(self, *, run_id: str) -> RunSnapshot               # 续跑并阻塞
    def checkpoint(self, run_id: str) -> None
    def close(self) -> None
    flow: Flow[S]
    store: StateStore
    executor: Executor
```

- `create`：`run_id` 已存在抛 `RunExistsError`；写入初始快照并追加 `run_started`。
- `run` = `create` + 驱动到停止。
- `resume`：`succeeded`/`failed`/`cancelled` 直接返回不做任何事；`paused` 时把 `running` Stage 重置为
  `pending`、运行置 `running`，再驱动到停止。要继续失败的运行需先 `ControlPlane.retry`。租约被其他
  驱动者持有时抛 `RunLockedError`，不会执行任何 Stage。
- `checkpoint(run_id)`：运行暂停/取消时抛 `RunInterrupted`；只读运行状态，不加载 `state`。
- `close`：若引擎自建执行器则 `shutdown(wait=True)`，并清空运行状态。

## Executor

```python
class Executor:
    def __init__(self, *, max_workers: int = 8,
                 coordinator: Coordinator | None = None) -> None
    max_workers: int
    coordinator: Coordinator
    def submit(self, fn: Callable[[], None]) -> None
    def reset(self, run_id: str) -> None
    def notify_stopped(self, run_id: str) -> None
    def forget(self, run_id: str) -> None
    def wait_stopped(self, run_id: str, poll: Callable[[], bool], *,
                     timeout: float | None = None,
                     abort: Callable[[], bool] | None = None) -> bool
    def begin_join(self) -> bool
    def end_join(self) -> None
    def shutdown(self, *, wait: bool = True) -> None
```

固定大小线程池，**不会扩容**。父 Stage 阻塞在 `join` 时占用一个线程；执行器最多允许
`max_workers - 1` 个并发 join，达到上限时 `ctx.join` 立即抛 `SubRunError`，避免把最后一个 worker
也挂起。约束与容量公式见[部署与安全](../guides/deployment.md)。

## App

```python
class App:
    def __init__(self, *, store: StateStore, flows: Sequence[Flow[Any]],
                 workers: int = 4, poll_interval: float = 0.2,
                 on_event: Sequence[RunEventListener] = (),
                 visible_stages: set[str] | None = None,
                 executor: Executor | None = None,
                 run_lease: float | None = 30.0,
                 strict_events: bool = False) -> None
    store: StateStore
    control: ControlPlane
    executor: Executor
    def flows(self) -> list[str]
    def open(self) -> App
    def close(self) -> None
    def start(self, *, flow: str, run_id: str | None = None,
              state: dict[str, Any] | None = None) -> RunSnapshot   # 入队并返回
    def resume(self, *, run_id: str) -> RunSnapshot
    def router(self, *, prefix: str = "/runs") -> Any
```

- `open()`：启动后台回收线程与 `workers` 个 worker 线程。回收线程周期性把**租约已过期的** `running`
  运行重新入队；仍持有有效租约（其他进程正在驱动）的运行不会重复入队。只能调一次。
- `start`：`flow` 未注册抛 `FlowConfigError`；`run_id` 冲突抛 `RunExistsError`；`state` 不可序列化抛
  `StateSerializationError`；立即返回。
- `resume`：`succeeded` 抛 `ConflictError`；等待该运行空闲后调控制面 `resume` 并入队。
- `run_lease`：驱动 Run 的租约秒数（默认 30；`None` 关闭，仅限单进程）。
- `strict_events`：为 `True` 时监听器异常重新抛出（测试/调试用）；默认只记日志，不影响运行语义。
- `router`：需要 FastAPI，否则 `RuntimeError`。

## ControlPlane

```python
class ControlPlane:
    def __init__(self, *, store: StateStore,
                 visible_stages: set[str] | None = None,
                 clock: Callable[[], float] = time.time,
                 descendants: Callable[[str, str], Sequence[str]] | None = None) -> None
```

方法均返回可 JSON 化的 `dict`/`list`（载荷形状以 `TypedDict` 描述）：

| 方法 | 返回 | 说明 |
| --- | --- | --- |
| `runs(status=None, limit=50)` | 摘要列表 | `limit` 1–1000；未知 `status` 抛 `ControlError` |
| `run(run_id=)` | 详情 | 摘要 + `state` + `version` + `stages` |
| `stages(run_id=)` | Stage 列表 | 受 `visible_stages` 过滤 |
| `events(run_id=, after_seq=None, limit=500)` | 事件列表 | `limit` 1–1000，下推到存储层截断 |
| `children(run_id=)` | 子 Run 摘要 | 直接子 Run |
| `retry(run_id=, stage=, mode=None)` | `Command` 载荷 | 仅 `failed`/`skipped`；该 Run 仍被其他驱动者持有时 409；重置该 Stage 及下游，置 `running`，入队 `start`（记录 `stage`）。`mode="all"` 清空 Job 摘要整段重跑；`mode=None`/`"unfinished"` 跳过已成功 Job；其它值 400 |
| `pause(run_id=)` | 摘要 | 仅 `running` → `paused`，级联子 Run |
| `resume(run_id=)` | 摘要 | `paused`/`cancelled` → `running` + 入队 `start`，级联；该 Run 仍被其他驱动者持有时 409 |
| `cancel(run_id=)` | 摘要 | `running`/`paused` → `cancelled`，级联 |
| `inject(run_id=, state=, expected_version=None)` | 详情 | 合并 `state`；空对象或不可序列化 400；已 `succeeded` 409；版本不符 409 |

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
```

两者都实现 `StateStore` 协议：`create_run / snapshot / run_status / save_snapshot / append_event /
events / runs / children / enqueue_command / claim_command / renew_command / complete_command /
check_state / claim_run / renew_run / release_run / run_owner`。`snapshot(include_state=False)` 跳过
`state` 读取；`events(limit=)` 在存储层截断。语义见[状态存储](../guides/state-stores.md)。

## 状态模型

```python
class RunStatus(str, Enum):
    RUNNING = "running"; PAUSED = "paused"; SUCCEEDED = "succeeded"
    FAILED = "failed"; CANCELLED = "cancelled"

class StageStatus(str, Enum):
    PENDING = "pending"; RUNNING = "running"; SUCCEEDED = "succeeded"
    FAILED = "failed"; SKIPPED = "skipped"

class CommandStatus(str, Enum):
    PENDING = "pending"; CLAIMED = "claimed"; DONE = "done"

class CommandKind(str, Enum):
    START = "start"; RETRY = "retry"

@dataclass
class JobSnapshot:
    name: str
    status: StageStatus = StageStatus.PENDING
    attempts: int = 0
    started_at: float | None = None
    finished_at: float | None = None
    error: str | None = None

@dataclass
class StageSnapshot:
    name: str
    status: StageStatus = StageStatus.PENDING
    attempts: int = 0
    visits: int = 0
    started_at: float | None = None
    finished_at: float | None = None
    error: str | None = None
    jobs: dict[str, JobSnapshot] = field(default_factory=dict)
    partial_state: dict[str, Any] | None = None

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
    parent_run_id: str | None = None
    def summary(self) -> RunSummary

@dataclass(frozen=True)
class RunSummary:
    run_id: str
    flow_name: str
    status: RunStatus
    created_at: float
    updated_at: float
    error: str | None
    parent_run_id: str | None = None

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
```

`EventType` 取值见[状态机与事件](state-machine.md)。序列化辅助：`stage_to_dict/stage_from_dict`、
`event_from_dict` 亦从 `crawlflow.state` 导入。

## 子模块：worker / hooks / registry / 适配器

```python
from crawlflow.worker import claim_and_run, execute_pending_command, run_worker

claim_and_run(*, store, worker_id, runner, clock=time.time) -> Command | None
execute_pending_command(*, engine, store, worker_id) -> Command | None
run_worker(*, store, worker_id, runner, interval=1.0, once=False, stop=None) -> None

from crawlflow.control.fastapi import build_app_router, build_router
build_router(*, control: ControlPlane, prefix: str = "/runs", tags=None) -> APIRouter
build_app_router(*, app: App, prefix: str = "/runs", tags=None) -> APIRouter

from crawlflow.hooks import EventHooks
from crawlflow.registry import FlowRegistry
```

`EventHooks(store, *, on_event=None, strict=False)` 包装 `StateStore`，转发所有事件到注册的监听器。
默认隔离：单个监听器异常只记日志；`strict=True` 时在该事件的全部监听器执行后重新抛出首个异常。
`FlowRegistry(store=, executor=None, subrunner=None, sleep=None, clock=None, run_lease=30.0)` 按 Flow 名
缓存引擎，并提供 `add / flows / engine / run / close`。
