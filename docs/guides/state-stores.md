# 状态存储

运行的一切可续跑状态都在 `StateStore` 里：快照（含各 Stage 状态与业务 `state`）、事件时间线、指令队列。引擎只通过这个接口读写，因此同一套执行语义可以跑在内存或 SQLite 上。

## 后端选择

| 后端 | 适用 | 跨进程 | 持久化 |
| --- | --- | --- | --- |
| `InMemoryStateStore` | 测试、单进程临时运行 | 否 | 否 |
| `SQLiteStateStore` | 单机生产、断点续跑、多 worker | 是（同一主机） | 是 |

```python
from crawlflow import InMemoryStateStore, SQLiteStateStore

store = InMemoryStateStore()                       # 进程内
store = SQLiteStateStore(path="runs.db")           # 落盘、WAL、跨进程
```

`SQLiteStateStore` 拒绝 `":memory:"`——需要进程内运行请直接用 `InMemoryStateStore`。

## StateStore 接口

| 方法 | 说明 |
| --- | --- |
| `create_run(snapshot=)` | 新建运行；`run_id` 重复抛 `RunExistsError` |
| `snapshot(run_id=, include_state=True)` | 读取快照，不存在返回 `None`；`include_state=False` 不读 `state` |
| `run_status(run_id=)` | 只读运行状态，不加载整张快照 |
| `save_snapshot(snapshot=, expected_version=)` | CAS 写入；版本不符抛 `SnapshotConflictError`，运行不存在抛 `RunNotFoundError` |
| `append_event(event=)` | 追加事件，返回带递增 `seq` 的事件 |
| `events(run_id=, after_seq=, limit=)` | 按游标拉取事件，`limit` 在存储层截断 |
| `runs(status=, limit=)` | 运行摘要列表，按 `updated_at` 倒序 |
| `children(run_id=)` | 直接子 Run 摘要 |
| `check_state(state=)` | 校验状态可被 codec 编码；不可编码抛 `StateSerializationError` |
| `enqueue_command(run_id=, stage=, kind=)` | 入队指令；同 run/stage/kind 已有待处理指令时返回已有的 |
| `claim_command(worker_id=)` | 认领最早的一条待处理指令，无则返回 `None` |
| `renew_command(command_id=, worker_id=)` | 续租；成功返回 `True` |
| `complete_command(command_id=, result=, worker_id=)` | 标记完成；指令不存在、已非 `claimed` 或归属不符抛 `CommandError` |
| `claim_run(run_id=, owner=, lease=)` | 认领运行租约；已有未过期且非本 owner 时返回 `False` |
| `renew_run(run_id=, owner=, lease=)` | 续租；必须仍是该 owner |
| `release_run(run_id=, owner=)` | 释放运行租约 |
| `run_owner(run_id=)` | 当前有效租约持有者，否则 `None` |

自定义后端需要实现上表的全部方法与 `command_lease` 属性；若只是加日志、指标或审计，可包装现有 store：

```python
from crawlflow import InMemoryStateStore, StateStore


class AuditedStore:
    """把事件追加转发给 inner，并记录审计日志。"""

    def __init__(self, inner: StateStore) -> None:
        self._inner = inner

    def append_event(self, *, event):
        stored = self._inner.append_event(event=event)
        log.info("event %s seq=%s type=%s", stored.run_id, stored.seq, stored.type.value)
        return stored

    def __getattr__(self, name: str):
        return getattr(self._inner, name)


store: StateStore = AuditedStore(InMemoryStateStore())
flow.build(store=store)
```

直接使用 store 读写（已有 `r1` 运行）：

```python
from crawlflow import CommandKind

snapshot = store.snapshot(run_id="r1")
events = store.events(run_id="r1", after_seq=0, limit=100)
command = store.enqueue_command(run_id="r1", kind=CommandKind.START)
claimed = store.claim_command(worker_id="w1")
if claimed is not None:
    store.complete_command(command_id=claimed.id, result="ok", worker_id="w1")
```

## 快照与 CAS

```python
snapshot = store.snapshot(run_id="r1")
snapshot.state["x"] = 1
version = store.save_snapshot(snapshot=snapshot, expected_version=snapshot.version)
```

`save_snapshot` 是**乐观并发**：写入方必须提交读取时的 `version`，存储核对后再写入并返回新版本。
约定单 Run 单写入者，冲突应极少出现；出现时重新读取快照再合并。

## SQLite 表结构

```text
runs         (run_id PK, flow_name, status, version, created_at, updated_at,
              state, error, parent_run_id)
run_stages   (run_id, name, PK(run_id,name), status, attempts, visits,
              started_at, finished_at, error, jobs, partial_state)
events       (run_id, seq, PK(run_id,seq), type, at, stage, data)
commands     (id PK, run_id, stage, status, created_at, claimed_at,
              claimed_by, done_at, result, kind)
run_leases   (run_id PK, owner, expires_at)
```

索引：`idx_commands_status(status, created_at, id)`、`idx_runs_status(status, updated_at)`、
`idx_runs_parent(parent_run_id, created_at)`。

表结构在打开时 `CREATE TABLE IF NOT EXISTS` 创建。**没有从 0.2/0.3 数据库迁移的路径**——旧 `runs.db`
需换用新文件。`jobs` 存每个 Job 的摘要（JSON），`partial_state` 存失败/中断 Stage 的工作副本，
供续跑跳过已成功 Job。0.5 的生命周期钩子是进程内回调，不落盘：快照与事件表结构不变。

## 写入是增量的

`save_snapshot` 不是整行覆盖：

- `state` 序列化后与该行现有的 blob 比较，相同则不写该列（只更新 `status/version/updated_at/error`）；
- `run_stages` 只 upsert 与库中内容不同的行；
- 因此一个只推进状态的 Stage 不会重写大 `state`，减少 WAL 增长。

```python
from crawlflow import RunStatus

snapshot = store.snapshot(run_id="r1")
snapshot.status = RunStatus.PAUSED
# state 未变化：SQLite 只更新 status/version/updated_at/error 列
version = store.save_snapshot(snapshot=snapshot, expected_version=snapshot.version)
```

## 事件游标

事件按 `(run_id, seq)` 单调递增存储，`events(after_seq=...)` 只返回更大的 `seq`，天然支持游标拉取：

```python
cursor = 0
while True:
    batch = store.events(run_id="r1", after_seq=cursor, limit=1000)
    if not batch:
        break
    for event in batch:
        handle(event)
        cursor = event.seq
```

`SQLiteStateStore(max_events_per_run=N)` 只保留每 Run 最近 N 条事件（写入时删除更早的），适合事件量可控的场景；不设置则全量保留。

## 指令租约与跨进程

`SQLiteStateStore` 用 `BEGIN IMMEDIATE` 事务 + `busy_timeout` 支持同机多进程并发认领：

```python
store = SQLiteStateStore(path="runs.db", command_lease=60.0)
```

- `command_lease` 设定后，`claim_command` 会先把超时的 `claimed` 指令退回 `pending`，再认领；
  长任务用 `renew_command` 续租。
- 不设租约则指令一经认领不会自动回收，由 worker 显式 `complete_command`。
- 认领、续租与完成都以 `worker_id` 校验归属：`complete_command` 发现指令已非本 worker 持有
  （租约过期被接管）时抛 `CommandError`，调用方应放弃写入结果。

## 运行租约

引擎在驱动一个 Run 前通过 `claim_run` 取得该 Run 的独占租约，驱动期间用心跳 `renew_run` 续约，
停止时 `release_run`。语义：

- 租约覆盖**单次驱动**，不是永久锁；同一 Run 不允许两个驱动者同时推进（后者抛 `RunLockedError`）。
- `App` 的回收线程只把**租约已过期**的 `running` 运行重新入队；仍持有有效租约（其他进程正在驱动）
  的运行不会被重复入队。
- 租约秒数由 `run_lease` 配置（`Flow.build`/`Engine`/`App` 默认 30，`None` 关闭，仅限单进程）。
- 租约存储在 `run_leases` 表，`owner` 是引擎实例生成的身份，`expires_at` 为绝对到期时间。

## 并发约束

- SQLite 是单写者模型：写事务串行，读可并发（WAL）。高频写会看到 `database is locked`，
  用 `busy_timeout`（默认 5 秒）等待。
- 状态按运行隔离；不要两个引擎同时对同一 `run_id` 调 `save_snapshot`，那会引发 CAS 冲突。
- 事件与快照分表，`append_event` 与 `save_snapshot` 各自独立事务，不保证二者原子。

并发写入同一 Run 时显式处理 CAS 冲突：

```python
from crawlflow import SnapshotConflictError

while True:
    snapshot = store.snapshot(run_id="r1")
    snapshot.state["count"] = snapshot.state.get("count", 0) + 1
    try:
        store.save_snapshot(snapshot=snapshot, expected_version=snapshot.version)
        break
    except SnapshotConflictError:
        continue   # 重新读取最新快照再合并
```

## 其他约束

- `command_lease` 必须 `> 0`；`max_events_per_run` 必须 `>= 1`。
- `InMemoryStateStore` 只在单进程单线程语义内安全；跨线程共享请自行加锁。
- `codec` 可替换，默认 `JsonCodec`（标准库 `json`）。
