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
| `events(run_id=, after_seq=, limit=, before_seq=, tail=False)` | 按游标拉取事件，`limit` 在存储层截断；`tail=True` 返回最新 `limit` 条（升序），`before_seq` 返回该序号之前最新 `limit` 条（升序），均用于从末尾倒序加载事件 |
| `runs(status=, labels=, limit=)` | 运行摘要列表，按 `updated_at` 倒序；`labels` 为 `Mapping[str,str]` 全部精确匹配，摘要含 `labels`/`priority` |
| `query_runs(query=)` | 按 `RunQuery` 做服务端筛选、`q`/`q_field` 搜索、服务端排序与键集游标分页，返回 `RunSummary` 列表 |
| `count_runs(query=)` | 满足 `RunQuery` 过滤（忽略刷新/游标参数）的运行总数 |
| `run_counts(query=)` | 按 Flow 与状态聚合满足 `RunQuery` 过滤的运行数：`{flow_name: {status: count}}` |
| `last_event_position()` | 全局最后一条事件的 `(at, run_id, seq)`，无事件返回 `None`；供全局 SSE `tail=true` 从当前末尾开始 |
| `check_state(state=)` | 校验状态可被 codec 编码；不可编码抛 `StateSerializationError` |
| `enqueue_command(run_id=, stage=, kind=, due_at=, priority=)` | 入队指令；同 run/stage/kind 已有 **pending** 指令时返回已有的；`due_at` 默认当前时间，`priority` 默认 0 |
| `claim_command(worker_id=, now=)` | 认领最早到期（`due_at <= now`）且所属 Run 为 `running` 的 `pending` 指令；同条件按 `priority` 降序、`due_at`/`created_at`/`id` 升序；无则返回 `None` |
| `next_pending_due(run_id=)` | 该 Run 最早的 `pending` 指令 `due_at`，无则 `None` |
| `has_open_command(run_id=)` | 是否存在 `pending`/`claimed` 指令 |
| `try_admit_run(run_id=, active_limit=, label_limits=, now=)` | 原子判断并迁移 `queued -> running`：当前 `running` 数达到 `active_limit` 或匹配 `label_limits` 上限时返回 `False` |
| `add_signal(run_id=, name=, payload=)` | 持久化信号（默认 `pending`）；负载按 codec 校验，不可序列化抛 `StateSerializationError`，Run 不存在抛 `RunNotFoundError` |
| `pending_signals(run_id=, name=)` | 按 `(created_at, id)` 返回待消费信号；`name=None` 返回该 Run 全部待消费信号 |
| `ack_signals(signal_ids=)` | 把指定待消费信号置为 `acked` 并写 `acked_at`；未知或非 pending id 为空操作 |
| `renew_command(command_id=, worker_id=)` | 续租；成功返回 `True` |
| `complete_command(command_id=, result=, worker_id=)` | 标记完成；指令不存在、已非 `claimed` 或归属不符抛 `CommandError` |
| `claim_run(run_id=, owner=, lease=)` | 认领运行租约；已有未过期且非本 owner 时返回 `False` |
| `renew_run(run_id=, owner=, lease=)` | 续租；必须仍是该 owner |
| `release_run(run_id=, owner=)` | 释放运行租约 |
| `run_owner(run_id=)` | 当前有效租约持有者，否则 `None` |
| `claim_resource(kind=, id=, owner=, lease=)` | 申请持久化资源租约；未过期且属于其他 owner 时返回 `False`；同 owner 续期保留 `acquired_at` |
| `renew_resource(kind=, id=, owner=, lease=)` | 续租资源租约；必须仍是该 owner 且记录存在 |
| `release_resource(kind=, id=, owner=)` | 释放资源租约；仅当 owner 匹配时删除 |
| `resource_lease(kind=, id=)` | 读取资源租约记录（即使已过期也返回），不存在返回 `None` |
| `resources(kind=None, limit=50)` | 列出资源租约（可按 kind 过滤），按 `expires_at, kind, id` 排序 |

协议还暴露只读属性 `command_lease`；0.7 的运行模型没有父子运行关系，协议不包含按父子关系查询的方法。
`RunQuery` 字段包括 `statuses`、`flow_name`、`labels`、`created_after/before`、`updated_after/before`、`q`、
`q_field`（`all`/`run_id`/`flow`/`label`，大小写不敏感且多 token 全部匹配）、`sort_by`（`updated_at`/`created_at`/
`priority`）、`descending`、`after`（键集游标 `(sort_value, run_id)`）与 `limit`。
`EventHooks` 包装器转发上述全部协议方法（含 `query_runs`、`run_counts`、`last_event_position` 与
`events(before_seq=, tail=)`）。资源租约语义与 `ctx.resolve(..., lease=...)` 用法见
[资源与生命周期](resources.md#持久化资源租约)。

快照字段：

- `RunSnapshot`：`run_id`、`flow_name`、`status`、`version`、`created_at`、`updated_at`、`stages`、`state`、`error`、`labels`、`priority`、`waits`（`list[WaitRecord]`）；没有父子关系字段。
- `RunSummary`：`run_id`、`flow_name`、`status`、`created_at`、`updated_at`、`error`、`labels`、`priority`。
- `StageSnapshot`：`name`、`status`、`visits`、`started_at`、`finished_at`、`error`、`jobs`、`partial_state`；**没有** Stage 级 `attempts`/`retry_at`/`retry_attempt` 字段。
- `JobSnapshot`：`name`、`status`、`attempts`、`started_at`、`finished_at`、`error`、`retry_at`、`retry_attempt`（Job 级的重试与续跑信息保存在这里）。
- `StageStatus` 只有 `pending`、`running`、`succeeded`、`failed`；失败但按 Job 级 `on_error="skip"` 继续的 Job 仍记在 `JobSnapshot` 中，Stage 可以成功。

`RunEvent` 仍是独立事件表；`snapshot(include_state=False)` 跳过 `state` 读取但包含摘要字段。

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

## 事件类型

`EventType` 覆盖运行生命周期、干预、Stage、Job 与指令：

| 类别 | 事件 |
| --- | --- |
| 运行生命周期 | `run_queued`、`run_started`、`run_resumed`、`run_waiting`、`run_succeeded`、`run_failed`、`run_paused`、`run_cancelled` |
| 等待与干预 | `signal_received`、`wait_timeout`、`state_injected`、`cleanup_failed`、`custom` |
| Stage | `stage_started`、`stage_succeeded`、`stage_failed` |
| Job | `job_started`、`job_finished`、`job_failed`、`job_retry_scheduled` |
| 指令 | `command_enqueued`、`command_claimed`、`command_done` |

事件 `data` 要点：Stage 开始/成功事件带 `{"visit": N}`，`stage_failed` 带 `{"error": ...}`；Job 开始/结束事件带
`{"job", "attempt", "on_error"}`（`job_failed` 另带 `error`，中断时带 `interrupted: true`；
`job_retry_scheduled` 另带 `error`、`backoff`）；`signal_received` 带 `{"name", "signal_id"}`；
`wait_timeout` 带 `{"name"}`；`state_injected` 带 `{"keys"}`；`cleanup_failed` 带 `{"key", "error"}`（Job
任务作用域清理另带 `"job"`）；`custom` 带 `{"name", "payload"}`。0.7 的事件数据不包含父子运行标识。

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
              state, error, labels, priority, waits)
run_stages   (run_id, name, PK(run_id,name), status, visits,
              started_at, finished_at, error, jobs, partial_state)
events       (run_id, seq, PK(run_id,seq), type, at, stage, data)
commands     (id PK, run_id, stage, status, created_at, claimed_at,
              claimed_by, done_at, result, kind, due_at, priority)
run_leases   (run_id PK, owner, expires_at)
run_signals  (id PK, run_id, name, payload, created_at, status, acked_at)
resource_leases (kind, id, PK(kind,id), owner, acquired_at, expires_at)
```

索引：`idx_commands_status(status, created_at, id)`、`idx_runs_status(status, updated_at)`、
`idx_signals_run(run_id, name, status, created_at)`、`idx_resource_leases_expires(expires_at)`。

表结构在打开时 `CREATE TABLE IF NOT EXISTS` 创建，**没有从旧版本数据库迁移的路径**——0.7 移除了父子运行列与
Stage 级尝试/重试列，旧 `runs.db` 需换用新文件重跑；新增的 `resource_leases` 表对已有 0.7 库会在打开时自动
创建。`labels` / `waits` 以 JSON 文本存储；`jobs` 存每个
Job 的摘要（JSON，含 Job 级 `retry_at`/`retry_attempt`），`partial_state` 存失败/中断/等待 Stage 的工作副本，
供续跑跳过已成功 Job；`run_signals.payload` 以 codec（默认 JSON）序列化。生命周期钩子是进程内回调，不落盘；
`wait`/`signal` 与 `labels`/`priority` 落盘持久化。

## 写入是增量的

`save_snapshot` 不是整行覆盖：

- `state` 序列化后与该行现有的 blob 比较，相同则不写该列（只更新 `status/version/updated_at/error` 等元数据）；
- `run_stages` 只 upsert 与库中内容不同的行；
- 因此一个只推进状态的 Stage 不会重写大 `state`，减少 WAL 增长。

```python
from crawlflow import RunStatus

snapshot = store.snapshot(run_id="r1")
snapshot.status = RunStatus.PAUSED
# state 未变化：SQLite 只更新 status/version/updated_at/error 等列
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

需要从最新事件往回加载时使用 `events(run_id=, tail=True, limit=N)` 或
`events(run_id=, before_seq=oldest_seq, limit=N)`：两者都返回升序列表，调用方用返回列表首条的 `seq` 继续
向前翻页；`after_seq`、`before_seq` 与 `tail` 互斥。`last_event_position()` 返回全局最后一条事件的
`(at, run_id, seq)`，无事件时为 `None`，供全局 SSE `tail=true` 从当前末尾开始流式推送。

`SQLiteStateStore(max_events_per_run=N)` 只保留每 Run 最近 N 条事件（写入时删除更早的），适合事件量可控的场景；不设置则全量保留。

## 指令、准入与信号

- **指令**：`enqueue_command` 只对同 `(run_id, stage, kind)` 的 `pending` 指令去重；已 `claimed` 的指令不
  阻止延迟重试再入队。`claim_command(now=...)` 只领取 `due_at <= now` 且所属 Run 为 `running` 的 `pending`
  指令，按 `priority` 降序、`due_at`/`created_at`/`id` 升序；`queued` / `waiting` Run 的到期指令不会被领取。
  `next_pending_due` / `has_open_command` 供 App 调度线程判断延迟与回收时机。
- **准入**：`try_admit_run` 在存储锁（SQLite `BEGIN IMMEDIATE`）内统计 `running` 数量与各标签上限
  （`label_limits` 以 `key:value` 规格解析），通过时原子把 `queued` 迁为 `running` 并递增版本；多进程共享
  同一 SQLite 时仍成立。`runs(labels=)` 在 SQLite 中先查后按标签精确过滤再到 `limit` 截断。
- **信号邮箱**：`add_signal` 校验 payload 可序列化且 Run 存在，写入 `run_signals`；`pending_signals` 按
  `(created_at, id)` 返回待消费条目（可按 `name` 过滤）；`ack_signals` 仅把 `pending` 更新为 `acked` 并写
  `acked_at`，未知或已确认 id 为空操作。等待记录 `RunSnapshot.waits` 随快照 CAS 更新；信号确认不回滚，
  未确认信号可在后续执行中再次交付（至少一次）。
- **快照字段**：`runs` 存 `labels`、`priority` 与 `waits`；Job 级非阻塞退避重试的 `retry_at`/`retry_attempt`
  保存在 `JobSnapshot` 中，Stage 只以 `visits` 记录进入次数。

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

## 资源租约

资源租约用于协调同一存储上多个运行/进程对同一外部资源的独占使用，记录保存在 `resource_leases` 表
（内存后端保存在进程内字典）：

- `ResourceLease` 字段：`kind`、`id`、`owner`、`acquired_at`、`expires_at`（均来自 `crawlflow.state`）。
- `claim_resource(kind=, id=, owner=, lease=)`：若存在未过期且 `owner` 不同的租约返回 `False`；否则写入/更新记录并
  返回 `True`。同一 owner 重新认领会刷新 `expires_at` 并保留原 `acquired_at`；已过期租约可被他主接管。
- `renew_resource(kind=, id=, owner=, lease=)`：记录存在且 owner 匹配时把 `expires_at` 更新为 `now + lease`，
  否则返回 `False`。
- `release_resource(kind=, id=, owner=)`：仅删除 owner 匹配的记录，无记录或 owner 不符静默忽略。
- `resource_lease(kind=, id=)`：返回当前记录（即使已过期）；`resources(kind=None, limit=50)` 按
  `expires_at, kind, id` 升序列出。
- 参数校验：`kind` / `id` / `owner` 必须非空字符串、`lease > 0`，否则抛 `ValueError`。SQLite 后端在
  `BEGIN IMMEDIATE` 事务内完成认领与更新，`claim_resource` 的 upsert 带 `expires_at <= now OR owner = ?`
  条件，因此多进程共享同一数据库时仍保持互斥。
- `ctx.resolve(..., lease=seconds)` 自动经 `LeaseKeeper` 申请、续租（周期约 `ttl / 3`）与释放；`LeaseKeeper`
  线程随 `Engine.close()` 停止。租约过期后的回收动作（重新分配/清理业务资源）仍由宿主决定。详见
  [资源与生命周期](resources.md#持久化资源租约)。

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

- `command_lease` 必须 `> 0`；`max_events_per_run` 必须 `>= 1`；资源租约的 `kind` / `id` / `owner` 必须为非空字符串、
  `lease` 必须 `> 0`。
- `InMemoryStateStore` 只在单进程单线程语义内安全；跨线程共享请自行加锁。
- `codec` 可替换，默认 `JsonCodec`（标准库 `json`）。
