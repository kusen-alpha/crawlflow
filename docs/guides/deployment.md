# 部署与安全

## 推荐装配

长驻服务用 `App` 把执行器、注册表、worker 池与控制面装配到一起：

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from crawlflow import App, SQLiteStateStore

flow = ...  # 你的 Flow

service = App(store=SQLiteStateStore(path="runs.db"), flows=[flow], workers=4)


@asynccontextmanager
async def lifespan(_: FastAPI):
    service.open()
    try:
        yield
    finally:
        service.close()


api = FastAPI(lifespan=lifespan)
api.include_router(service.router(prefix="/runs"))
```

- `App.open()` 启动 worker 线程与回收线程：worker 轮询指令队列；回收线程持续把**租约已过期**的
  `running` 运行重新入队，仍被其他进程驱动（租约有效）的运行不会重复入队。
- `App.close()` 停止 worker 线程、关闭注册表，并在自建执行器时 `shutdown(wait=True)` 等待在途任务。
- `App.open()` 只能调用一次；重复调用抛 `RuntimeError`。

## 进程模型

一个 `App` 由三层并发组成：

| 层 | 数量 | 作用 |
| --- | --- | --- |
| worker 线程 | `workers` | 轮询指令队列，认领后调 `engine.resume` |
| 执行器线程池 | `Executor.max_workers`（默认 8） | 真正跑 Stage、子 Run；`parallel` 组用 Stage 私有线程 |
| 协调器 | 每执行器一个 | 进程内限速/并发/互斥 |

`POST /runs` 只入队指令并返回 202，直到某个 worker 认领才真正执行。

### 固定大小执行器（重要约束）

执行器是**固定大小**的 `ThreadPoolExecutor`，不会自动扩容。父 Stage 阻塞在 `ctx.join` 期间会占住
一个执行器线程，它的子 Run 只能竞争其余线程。为此执行器内置容量守卫：

- 最多允许 `max_workers - 1` 个并发 `join`，预留最后一个线程给子 Run；
- 达到上限时 `ctx.join` **立即**抛 `SubRunError`（而不是把最后一个线程也挂起）。

这消除了“父等子、子排不上队”的死锁，但容量不足仍会让父 Stage 失败。因此：

> 同时阻塞在 `join` 的父 Stage 数量应小于执行器线程数，并为每个父 Stage 的子 Run 并发度留出余量。

经验规则：执行器线程数要大于“最大并发父 Stage 数 × 每个父 Stage 的子 Run 并发度”再留余量，或让父 Stage
分批 `spawn`/`join`（例如每批不超过执行器线程数的一半）以自我限流。`ctx.join(timeout=...)` 可给等待
设置上限，超时抛 `SubRunError`，由该 Stage 的重试/失败策略处理。

worker 线程数与执行器线程数相互独立：worker 只负责认领并触发一次 `resume`，真正的并行度由执行器决定。

按并发需求显式配置执行器与 worker：

```python
from crawlflow import App, Executor

executor = Executor(max_workers=12)        # 真正跑 Stage / 子 Run 的线程池
service = App(
    store=store,
    flows=[flow],
    workers=4,                             # 指令轮询线程；可小于执行器线程数
    executor=executor,
)
```

## 单机 vs 多进程

- `SQLiteStateStore` 支持**同一主机**多进程：WAL + `BEGIN IMMEDIATE` 事务，指令用 `claim_command`
  原子认领。配合 `command_lease` 可回收崩溃 worker 的指令。
- 运行租约（`run_leases` 表）保证同一 Run 同一时刻只有一个驱动者；冲突的控制面 `resume`/`retry`
  返回 409，直到对方停止或租约到期。
- 跨主机需要自备共享存储实现 `StateStore` 接口；当前不提供。
- 协调器（`Coordinator`）是**进程内**的：限速/并发/互斥只在该进程的执行器内生效。多进程部署时，
  各进程各自计数，不保证全局限速。

同机多进程 worker 的最小装配（每个进程使用唯一 `worker_id`）：

```python
import threading

from crawlflow import SQLiteStateStore
from crawlflow.worker import run_worker

store = SQLiteStateStore(path="runs.db", command_lease=60.0)
engine = flow.build(store=store, run_lease=30.0)
stop = threading.Event()
thread = threading.Thread(
    target=run_worker,
    kwargs={
        "store": store,
        "worker_id": "worker-1",
        "runner": lambda command: engine.resume(run_id=command.run_id),
        "interval": 1.0,
        "stop": stop,
    },
    name="worker-1",
    daemon=True,
)
thread.start()
# 退出前：stop.set(); thread.join()
```

## 崩溃恢复

- 运行中进程崩溃后，`runs` 里的 `running` 记录仍然存在，但其运行租约不再续约。`App` 的回收线程
  在租约过期后把这些运行重新入队；仍被存活进程驱动的运行不会被重复入队。
- `run_lease=None` 关闭租约，此时回收依赖进程内状态，**仅限单进程**部署。
- 已认领但未完成的指令在 `command_lease` 到期后被重新认领；未设租约时需人工重置。
- Stage 中途崩溃不会提交其 `state`：`ctx.acquire` 资源在恢复时按需重建。

崩溃恢复依赖两个租约参数，长任务按实际耗时留足余量：

```python
service = App(
    store=SQLiteStateStore(
        path="runs.db",
        command_lease=60.0,     # 已认领指令的租约；崩溃后到期可被其他 worker 接管
    ),
    flows=[flow],
    workers=4,
    run_lease=30.0,             # 运行租约；到期后回收线程把 running 运行重新入队
)
```

## gevent / 协程兼容

引擎本身用线程与阻塞调用推进，不依赖 asyncio。要点：

- `time.sleep`、SQLite 调用会被 gevent monkey patch 后变成协作式，可以正常共存；在 gevent 环境下
  给 `SQLiteStateStore(busy_timeout=...)` 留出足够等待。
- 不要在 Stage 内启动长时间不返回的阻塞调用而不提供 `ctx.checkpoint()`——取消/暂停只能在这些点生效；
  `parallel` 组内每个 Job 同理。
- `StageTimeoutError` 用于把 Job/Stage 超时转成普通失败；配合可取消实现使用，避免线程泄漏。
- 生命周期钩子同步执行：Flow 钩子占用驱动线程，Stage / Job 钩子占用该 Stage 的任务线程；
  钩子内避免长时间阻塞。钩子异常始终严格：任一监听器抛错即停止该槽位并按该层失败/重试路径传播
  （`on_error` 自身异常除外，只记日志不覆盖原错误）。

在 gevent 进程中需先 monkey patch，再导入/创建 store：

```python
from gevent import monkey

monkey.patch_all()

from crawlflow import SQLiteStateStore

store = SQLiteStateStore(path="runs.db", busy_timeout=10.0)
```

## 安全

控制面不带鉴权，且可以改写运行状态。部署时：

- 只绑定回环地址，或置于反向代理/网关之后做认证与授权。
- `PATCH /runs/{id}/state` 允许写入任意 `state`，等同数据注入权限——按需暴露、审计事件。
- 用 `visible_stages` 关闭不想对外暴露的 Stage（不影响执行）。
- `run_id` 由调用方提供时，应在上层做命名空间隔离，避免跨租户枚举。
- 不要依赖控制面做多租户隔离；在网关层完成租户与路由。

最小回环部署示例：

```python
import uvicorn

# api 来自上文「推荐装配」；仅监听回环，由同机反向代理负责 TLS 与认证
uvicorn.run(api, host="127.0.0.1", port=8000)
```

## 资源与运维

- 事件增长无上限，除非设置 `SQLiteStateStore(max_events_per_run=N)`；长期运行建议设置。
- SQLite 文件随事件与快照增长，配合 WAL 需监控 `-wal`/`-shm` 文件大小。
- `store.runs(limit=...)` 与控制面 `limit` 上限为 1000，避免一次拉取过多。
- 日志走 `logging`，命名空间 `crawlflow.*`（如 `crawlflow.app`、`crawlflow.engine`）。

长期运行时建议限制事件保留量并放宽 SQLite 等待：

```python
from crawlflow import SQLiteStateStore

store = SQLiteStateStore(
    path="runs.db",
    max_events_per_run=100_000,   # 仅保留每个 Run 最近 N 条事件
    busy_timeout=10.0,            # 高频写入时等待锁的超时（秒）
)
```
