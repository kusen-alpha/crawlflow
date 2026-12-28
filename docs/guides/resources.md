# 资源与生命周期

crawlflow 的 `Context` 分为两个区：`state` 保存可序列化、随快照持久化的数据；`runtime` 与资源作用域保存
session、浏览器、文件句柄等活对象，不进入快照。本页说明三级资源作用域、可序列化句柄 `ResourceRef` 与
resolver 协议、持久化资源租约，以及 `App` 的启动/关闭顺序与单进程维护任务运行器。

## 作用域模型

资源按生命周期分为三级，每级由一个 `ResourceScope` 承载（线程安全、惰性构建、LIFO 清理、关闭后拒绝新获取）：

| 作用域 | 归属 | 获取方式 | 生命周期与清理 |
| --- | --- | --- | --- |
| `run`（默认） | 每个 Run 一个作用域 | `ctx.acquire(key, factory, dispose=...)` 或 `ctx.acquire(..., scope="run")`；值同时写入 `ctx.runtime` | thread 后端跨 `pause` / `waiting` 保留，在 Run `succeeded` / `failed` / `cancelled`、`close_run_scope` 或 `engine.close()` 时清理；process 后端作用域属于子进程，正常结束、异常或等待挂起退出前清理，超时/强杀不保证 |
| `task` | 每个 Job 每次尝试（attempt）一个独立作用域 | `ctx.acquire(..., scope="task")` 或 `ctx.resolve(..., scope="task")` | Job 本次尝试结束时（成功、失败、超时、异常）在 `finally` 中强制 LIFO 清理；释放失败追加 `cleanup_failed` 事件（`stage` 为当前 Stage，`data` 含 `key` / `error` / `job`）并记日志。只能在 Job 内使用；Stage / Flow 级钩子或非 Job 上下文请求抛 `ResourceError` |
| `app` | 每个 `App` 一个作用域（`app.resources`） | `app.resources` 或 `ctx.acquire(..., scope="app")` / `ctx.resolve(..., scope="app")` | 跨 Run 共享，直到 `App.close()` 在停止后台线程并排空执行器后清理；裸 `Flow.build()` / `Engine` 未传入 `app_scope` 时请求该作用域抛 `ResourceError` |

- `ctx.runtime` 只映射 `run` 作用域的值；`task` / `app` 作用域的值由 `ctx.acquire` / `ctx.resolve` 返回，缓存
  保存在各自作用域内部，不会写入 `ctx.runtime`。
- 同一作用域内同一 `key` 的 `factory` 最多执行一次（按 key 加锁）；`ResourceScope.acquire` 在作用域已关闭或
  构建期间被关闭时抛 `ResourceError`，构建期间关闭会先释放刚创建的值。
- `ctx.on_cleanup(fn)` 始终登记在当前 Run（thread 后端）或子进程作用域，不提供作用域参数；需要绑定到
  `task` / `app` 作用域的清理请用 `ctx.acquire(..., dispose=..., scope=...)`。

> 示例中的 `open_session`、`fetch_cookies`、`open_browser` 等为业务占位函数。

```python
from crawlflow import Context, Stage, job


class Collect(Stage[dict]):
    name = "collect"

    @job(name="fetch")
    def fetch(self, ctx: Context[dict]) -> None:
        session = ctx.acquire(
            "http-session",
            factory=open_session,
            dispose=close_session,
            scope="task",          # 本次 Job 尝试结束即释放
        )
        ctx.state["cookies"] = fetch_cookies(session)


class BrowserPool:
    """业务侧的跨 Run 资源；由 App 作用域统一管理生命周期。"""

    def close(self) -> None: ...


def close_browser_pool(pool: BrowserPool) -> None:
    pool.close()


def use_shared_pool(ctx: Context[dict]) -> BrowserPool:
    return ctx.acquire(
        "browser-pool",
        factory=open_browser_pool,
        dispose=close_browser_pool,   # 顶层函数，process 后端也可还原
        scope="app",
    )
```

### 清理语义

- `dispose` 与 `on_cleanup` 按 **LIFO** 执行且同一项只执行一次；某项清理抛错不会阻止其余项执行。
- 清理失败记录日志并追加 `cleanup_failed` 事件（Run 作用域：`stage=None`、`data={"key", "error"}`；
  Job 任务作用域：`stage=<Stage 名>`、`data={"key", "error", "job"}`；`on_cleanup` 的 `key` 为 `None`）。
  清理失败不覆盖原始错误，也不改变 Run 终态。
- process 后端中 `ctx.runtime` 初始为空，资源在子进程内惰性创建，不读取也不回写父进程 runtime；超时或强杀
  不保证清理回调执行（由操作系统回收进程）。process 定义、`factory` / `dispose` 与 `on_cleanup` 回调必须可按
  模块路径导入还原（见 [Stage 契约：执行后端](stages.md#执行后端thread-与-process)）。
- 子进程异常退出路径也会关闭其 Run 作用域并回传清理失败列表，再由父引擎记录事件。

## 可序列化句柄：ResourceRef 与 resolver

活对象不能进入 `state`。需要把资源引用写入 `state` 并在续跑或另一个进程重建时，使用 `ResourceRef`：

```python
@dataclass(frozen=True)
class ResourceRef:
    kind: str
    id: str
    meta: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None  # 校验 kind/id 非空字符串、meta 为 dict 且可 JSON 序列化
    def to_dict(self) -> dict[str, Any]
    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> ResourceRef  # 拒绝未知键与非字符串 kind/id
```

- 构造期校验失败抛 `ResourceError`；`from_dict` 只接受 `kind` / `id` / `meta` 三个键。
- `crawlflow.resources.coerce_ref(value)` 接受 `ResourceRef` 或映射并返回 `ResourceRef`（非两者抛
  `ResourceError`）。

resolver 按 `kind` 注册到模块级注册表（每个 kind 只能注册一个，重复注册抛 `ResourceError`）：

```python
from crawlflow import ResourceError, ResourceRef, register_resolver, unregister_resolver


def resolve_browser(ref: ResourceRef) -> BrowserSession:
    return connect_browser(host=ref.meta["host"], tab_id=ref.id)


def verify_browser(ref: ResourceRef, browser: BrowserSession) -> bool:
    return browser.tab_id == ref.id


def release_browser(ref: ResourceRef, browser: BrowserSession) -> None:
    browser.close()


register_resolver(
    "browser",
    resolve=resolve_browser,
    verify=verify_browser,
    release=release_browser,
)
try:
    ...
finally:
    unregister_resolver("browser")
```

- `register_resolver(kind, resolve, *, verify=None, release=None)`：`kind` 非空字符串，三个回调必须可调用；
  重复注册抛 `ResourceError`。`unregister_resolver(kind)` 在未注册时抛 `ResourceError`。
- resolver 必须以模块级方式可导入，process 后端子进程同样需要能导入并完成注册。
- `resolve_resource(ref)`（模块级函数）先调用 `resolve(ref)`；注册了 `verify` 时再以 `(ref, value)` 校验身份：
  `verify` 返回假值或抛错都会静默调用 `release`（若有）并抛 `ResourceStaleError`。
- `release_resource(ref, value)` 调用注册的 `release` 回调；未知 kind 抛 `ResourceError`。

### `ctx.resolve`

```python
def resolve(
    self,
    ref: ResourceRef | Mapping[str, Any],
    *,
    scope: ScopeName = "run",
    lease: float | None = None,
) -> Any
```

- 先校验 `scope`（`run` / `task` / `app`），再把 `ref` 规范化为 `ResourceRef`；无引擎时抛 `CrawlflowError`。
- 解析结果按 `resource:<kind>:<id>` 为 key 缓存在所选作用域：同一作用域内重复解析同一个 `ResourceRef` 直接
  返回缓存值（不再调用 `resolve` / `verify`）；不同作用域各自解析。
- 作用域关闭时依次释放簿记的租约（如有）与调用 `release_resource`；释放失败聚合为 `ResourceError` 并进入
  作用域的清理失败记录。
- 解析、身份校验或租约申请失败按普通异常传播（`ResourceError` / `ResourceStaleError` /
  `ResourceLeaseError`），在 Job 内按该 Job 的失败/重试策略处理。

```python
@job(name="grab")
def grab(ctx: Context[dict]) -> None:
    ref = ResourceRef.from_dict(ctx.state["browser_ref"])
    browser = ctx.resolve(ref, scope="run")
    ctx.state["title"] = browser.open_page(ctx.state["url"])
```

## 持久化资源租约

`ctx.resolve(..., lease=seconds)` 在解析资源的同时申请一条持久化租约，用于协调同一存储上的多个运行/进程
对同一外部资源的独占使用：

- `lease` 必须 `> 0`，否则抛 `ValueError`。process 后端子进程中不可用，请求租约抛 `ResourceError`。
- 引擎为每次解析生成唯一 `owner`（含引擎前缀、`run_id` 与随机后缀），通过内部 `LeaseKeeper` 调用存储的
  `claim_resource`；若资源已被其他 owner 以未过期租约占用，则先尽力释放刚解析出的资源，再抛
  `ResourceLeaseError`。
- 占用成功后，`LeaseKeeper` 启动守护线程 `crawlflow-resource-leases`，按每条租约 `max(ttl / 3, 0.01)` 的周期
  调用 `renew_resource` 续租；单条续租异常只记日志并稍后重试，续租返回 `False`（租约已丢失）时记录警告并
  移除本地簿记（不会自动终止 Job）。
- 作用域关闭时释放租约（`release_resource`，owner 匹配才删除）并调用 resolver 的 `release` 释放活对象；
  `Engine.close()` 会停止 `LeaseKeeper` 线程。
- 存储协议方法：`claim_resource(kind=, id=, owner=, lease=)`、`renew_resource(...)`、
  `release_resource(kind=, id=, owner=)`、`resource_lease(kind=, id=)`、`resources(kind=None, limit=50)`；
  参数校验失败抛 `ValueError`。内存与 SQLite 后端语义一致：未过期的他主租约不可抢占；过期租约可被他主接管；
  同一 owner 重新认领保留原 `acquired_at`；`resource_lease` 即使已过期也返回记录；`resources` 按
  `expires_at, kind, id` 排序。字段与表结构见 [状态存储](state-stores.md#资源租约)。

```python
@job(name="grab")
def grab(ctx: Context[dict]) -> None:
    browser = ctx.acquire("browser", factory=open_browser, scope="run")
    ref = ResourceRef(kind="browser", id=browser.tab_id, meta={"host": ctx.state["host"]})
    handle = ctx.resolve(ref, scope="run", lease=60.0)   # 租用 60s，作用域存活期间自动续租
    ctx.state["browser_ref"] = ref.to_dict()
    ctx.state["title"] = handle.open_page(ctx.state["url"])
```

## process 后端与作用域

- 子进程内 `ctx.runtime` 局部且在每次尝试重建；等待挂起退出前先执行清理，恢复时由新子进程重新 `acquire` /
  `resolve`。
- 超时或强杀由操作系统回收进程，不保证清理回调与租约释放执行——依赖持久租约的场景应把 `lease` 设得短于
  可接受的外部资源占用恢复时间，或由宿主清理过期租约。
- 持久资源租约在 process 子进程中被拒绝（`ResourceError`）；需要独占资源的 process 入口 Stage 或 process
  组任务可在父进程先解析并持有句柄后把可序列化参数传给子进程，或把协调放在宿主侧。

## App 生命周期与资源释放

`App` 持有 App 作用域（`app.resources`）、`FlowRegistry`、`Executor`、worker 线程、调度/回收线程与已注册的
维护任务：

```python
class App:
    @property
    def resources(self) -> ResourceScope: ...

    def open(self) -> App: ...
    def close(self, *, timeout: float = 5.0) -> None: ...
    def add_maintenance(
        self,
        name: str,
        fn: Callable[[threading.Event], Any],
        *,
        interval: float,
        run_immediately: bool = False,
    ) -> None: ...
```

- `open()`：启动调度/回收线程、`workers` 个 worker 线程与全部维护任务线程，并在启动前执行一次孤儿运行回收。
  重复 `open()` 抛 `RuntimeError`。若 `App.close()` 已关闭自建执行器与 App 作用域，再次 `open()` 会新建
  `Executor` 与 `ResourceScope` 并重新注册到 `FlowRegistry`（外部传入的 `Executor` 由宿主负责生命周期）。
- `close(timeout=5.0)` 按固定顺序释放，保证资源不会在仍在执行的任务下被销毁：
  1. 置停止事件并取消本进程内仍活跃的 Run（抑制 `ControlError`）；
  2. 等待全部后台线程（调度、worker、维护任务）退出，最多等待 `timeout` 秒；若仍有线程存活，抛
     `RuntimeError` 并**不释放任何资源**，可在线程结束后重试 `close()`；
  3. 若执行器由 `App` 自建，调用 `Executor.shutdown(wait=True)` 排空线程池并回收进程池子进程；
  4. 关闭 `FlowRegistry`（逐个关闭引擎的 Run 作用域与 `LeaseKeeper`）；
  5. 关闭 App 作用域，清理 App 级资源并记录清理失败日志；
  6. 标记为关闭，可在之后重新 `open()`。
- `App` 支持上下文管理器（`with App(...) as app:` 等价于 `open()` / `close()`）。
- 外部传入的 `Executor` 不会被 `App.close()` shutdown；宿主负责在不再使用时自行关闭。

## 单进程维护任务

`App.add_maintenance(...)` 注册随 `App` 运行的单进程周期任务，适合清理过期数据、扫描超时等待、刷新缓存等
轻量维护：

- 只能在 `App` 未打开时注册：已打开时抛 `RuntimeError`；`name` 必须是非空字符串且不重复，`fn` 必须可调用，
  `interval` 必须为 `> 0` 的数值（拒绝 `bool`），否则抛 `ValueError`。
- `open()` 为每个任务启动独立守护线程 `crawlflow-maintenance-<name>`；`fn(stop_event)` 接收 App 的停止事件，
  单线程串行执行、不会重叠：`run_immediately=True` 时先立即执行一次，此后每次任务结束后等待 `interval` 秒
  再执行下一次。
- 任务抛错只记录日志（`logger.exception`），不终止循环也不影响 App 其他线程；`close()` 置停止事件后等待
  当前调用返回与线程退出（受 `timeout` 约束）。
- 维护任务与 worker 共用进程；需要独立进程、多副本互斥或跨主机调度的任务由宿主部署层承担。

```python
import threading
import time

from crawlflow import App, SQLiteStateStore


def sweep_resource_leases(stop: threading.Event) -> None:
    for lease in app.store.resources():
        if stop.is_set():
            return
        if lease.expires_at <= time.time():
            release_stale_lease(lease)   # 业务占位函数


app = App(store=SQLiteStateStore(path="runs.db"), flows=[flow])
app.add_maintenance(
    "sweep-leases",
    sweep_resource_leases,
    interval=30.0,
    run_immediately=True,
)
app.open()
try:
    ...
finally:
    app.close(timeout=5.0)
```

## 与宿主资源服务的边界

框架提供的是**单机、单存储内**的资源生命周期与协调原语：三级作用域与清理顺序、可序列化引用与身份校验、
基于存储 CAS 的持久租约簿记与自动续租。以下职责仍归宿主/部署层：

- 浏览器会话池、数据库连接池、代理池等业务资源本身的创建、配额、健康检查与回收；
- 跨主机或不同存储之间的分布式锁、fencing 与全局限速；
- 多 App 进程之间的租约仲裁（共享同一 SQLite 时 lease 表可协调，但业务决策与强杀仍由宿主负责）；
- 控制面鉴权与多租户隔离（见 [部署与安全](deployment.md)）。
