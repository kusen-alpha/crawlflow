# crawlflow 0.4.0 实施计划

把 Stage 从“叶子执行单元”升级为“Job 序列”：一个 Stage 内可以有多个 Job，按声明顺序串行，`parallel(...)`
分组并行。Stage 仍是唯一的持久化单元、状态契约单元与重试边界；Job 只是它内部的结构化并发。

设计基线见 `docs/design/decisions.md` D25。这是破坏性版本：没有别名，不迁移 0.3 的 `runs.db`。

质量门禁不变：ruff（E/F/I/UP/B/SIM，100 列）、mypy strict（`src/crawlflow`）、覆盖率 **100%**（语句 + 分支）。

---

## 语义总表

| 层 | 对象 | 单位 | 状态 | 重试 | 超时 | 持久化 |
|---|---|---|---|---|---|---|
| Flow | Stage | 粗粒度步骤 | `StageSnapshot` | Stage 级 | Stage 级 | 是 |
| Stage | Job | 叶子执行单元 | `JobSnapshot` | Job 级 | Job 级 | 随 Stage 摘要 |

- Job 的属性：`name`、可调用对象、`required`（默认 `True`）、`retry`（默认 1 次）、`timeout`（默认无）。
- Stage 的属性新增：`concurrency`（默认 1，限制同一 parallel 组的并发）、`retry_unfinished`（默认 `True`）。
- `jobs=[...]` 中，`Job` 是串行步骤，`parallel(a, b)` 是一个并行组；`parallel` 不可嵌套。
- `@stage` 等价于“只有一个同名 Job 的 Stage”，外形与 0.3 一致。
- 状态：每个 Job 拿到自己的工作副本；成功后在 Stage 锁内按“变化键”合并。同一 parallel 组内两个 Job
  修改同一键（写入或删除）→ `ContractError`，不消耗任何重试。
- 失败：Job 先按自身 `retry` 重试；仍失败时，`required=False` 记录并继续，`required=True` 让当前组跑完、
  后续组不再派发，Stage 失败，再走 Stage 级重试 / `on_error`。
- 恢复只有一条机制：读 Stage 工作副本，跳过已 `succeeded` 的 Job。Stage 级重试、未完成重试、暂停续跑、
  崩溃续跑共用它；`retry_unfinished=False` 时不落工作副本，任何重跑都是整体重跑；控制面 `mode="all"` 强制整体重跑。
- 可观测：`job_started` / `job_finished` / `job_failed` / `job_retry_scheduled`，payload 带 `required`；
  `StageSnapshot.jobs` 摘要进入控制面载荷。
- 环回：Job 返回字符串即候选分支目标。一次 Stage 尝试中只允许**一个** Job 返回字符串，多于一个抛
  `ContractError`；未知目标同样抛 `ContractError`。单 Job Stage 的行为与 0.3 完全一致。

---

## Batch 1 — 模型与定义（`state.py` / `stage.py` / `flow.py`）

**`src/crawlflow/state.py`**

- 新增 `JobSnapshot(name, status, attempts, started_at, finished_at, error)`，状态复用 `StageStatus`。
- `StageSnapshot` 新增 `jobs: dict[str, JobSnapshot]`（默认空）与 `partial_state: dict[str, Any] | None`。
- `EventType` 新增 `JOB_STARTED` / `JOB_FINISHED` / `JOB_FAILED` / `JOB_RETRY_SCHEDULED`。
- `stage_to_dict` / `stage_from_dict` 携带 `jobs` / `partial_state`。

**`src/crawlflow/stage.py`**

- 新增 `Job`（`fn`、`name`、`required`、`retry`、`timeout`、`is_async`）与 `job(...)` 装饰器。
- 新增 `ParallelGroup` 与 `parallel(*jobs)`（空组 / 非 Job 成员立即抛 `FlowConfigError`）。
- `Stage` 变为 Job 序列容器：`jobs`、`concurrency`、`retry_unfinished`；构造参数覆盖类属性；
  删除 `run`，`is_async` 下移到 `Job`。
- `FunctionStage` 保留为 `@stage` 的返回类型，内部只有一个同名 Job。
- `as_stage` 语义不变（实例 / `Stage` 子类 / 普通可调用对象）。

**`src/crawlflow/flow.py`**

- `_validate_stage` 增加：`jobs` 非空且只含 `Job` / `ParallelGroup`；组非空；Job 名字非空且 Stage 内唯一；
  Job `timeout` 为正；Job `retry` 为 `RetryPolicy`；`required` 为 `bool`；`concurrency` 为正整数；
  `retry_unfinished` 为 `bool`。

## Batch 2 — 存储（`stores/sqlite.py` / `stores/memory.py`）

- `run_stages` 新增 `jobs TEXT NOT NULL DEFAULT '{}'` 与 `partial_state TEXT`；`_STAGE_COLUMNS`、
  `_stage_row`、`create_run`、`save_snapshot` 的变更检测与 upsert、`snapshot()` 读取同步更新。
- `jobs` 以 JSON 对象（键 = Job 名）存储，`partial_state` 以 JSON 存储；两者都参与“仅写变化行”的比较。
- 内存后端只依赖 `StageSnapshot` 深拷贝，结构变化自动生效。

## Batch 3 — 引擎（`engine.py`）

`_execute_stage` 保留“Stage 尝试循环 + 许可 + 契约”的外形，内部替换为 Job 计划执行：

- **尝试开始**：一次提交把 Stage 置 `RUNNING`，并决定 Job 摘要：
  - 有 `partial_state` 且 `retry_unfinished=True`：保留已 `succeeded` 的 Job 摘要，其余重置为 `PENDING`
    （保留 `attempts`），工作副本从 `partial_state` 深拷贝；
  - 否则：清空 `partial_state`，按计划重建全部 `PENDING` Job 摘要，工作副本从 Run `state` 深拷贝。
- **计划执行**（每次 Stage 尝试）：串行 Job 直接执行；`ParallelGroup` 用 Stage 私有线程池（线程数
  `min(concurrency, 待跑 Job 数)`）执行，线程从共享队列领取 Job；`ctx.checkpoint()` / 暂停在 Job 边界与
  Job 内部生效。组内 required 失败不打断同组，组间失败停止派发。
- **Job 尝试**：独立工作副本；成功 → 计算变化键、在锁内合并（并行组做同键冲突检测）、写摘要、发事件；
  失败 → 自身 retry（新副本），耗尽后写 `FAILED` 并标记 required；`RunInterrupted` → 摘要回 `PENDING`、
  持久化工作副本与摘要、停止派发。
- **超时**：每次 Stage 尝试计算一个 monotonic 截止时间；Job 的有效超时 = `min(Job.timeout, 剩余 Stage 时间)`。
  同步 Job 在守护线程中 `join(timeout)`，异步 Job 用 `asyncio.wait_for`；两者都抛 `StageTimeoutError`。
- **持久化**：Job 成功 / 失败 / 调度重试 / 中断时写一次 Stage 行：`jobs` 摘要 +（可恢复时）
  `partial_state = 工作副本`。Stage 成功时把工作副本的差异合并进 Run `state`、清空 `partial_state`；
  Stage 失败（非契约、非 skip）且可恢复时保留 `partial_state`；契约错误与 skip 清空。
- **分支**：计划完成后收集字符串返回值；0 个 → 无环回，1 个 → 校验目标，>1 个 → `ContractError`。
- **Stage 级 retry**：`retry_unfinished=True` 时复用工作副本与 Job 摘要（跳过已成功 Job）；
  `False` 时每次尝试重置工作副本与 Job 摘要。每次尝试重新申请协调许可、重算超时。
- **事件**：`job_started` / `job_finished` / `job_failed`（含 `interrupted` 标记）/ `job_retry_scheduled`，
  payload 至少含 `job`、`attempt`、`required`；失败事件含 `error`。

## Batch 4 — 控制面与导出

**`control/core.py`**

- `StagePayload` 新增 `jobs: dict[str, JobPayload]`；`_stage_payload` 输出 Job 摘要。
- `retry(run_id, stage, mode=None)`：`mode` 只接受 `None` / `"unfinished"` / `"all"`，其它值抛
  `ControlError`；`"all"` 清空 `partial_state` 与 Job 摘要（强制整体重跑）。

**`control/fastapi.py`**

- `POST /{run_id}/stages/{stage}/retry?mode=all`。

**`__init__.py`**

- 导出 `Job`、`JobSnapshot`、`ParallelGroup`、`job`、`parallel`；版本号 `0.4.0`。

## Batch 5 — 测试与文档

**测试矩阵**（新增 `tests/test_jobs.py`，并改少量 0.3 用例）

| 类别 | 覆盖点 |
|---|---|
| 定义/校验 | `Stage(jobs=)`、`@job`、`parallel`、重复 Job 名、空计划、空组、非 Job 成员、非法 `concurrency` / `retry_unfinished` / Job 超时 |
| 串行 | 顺序执行、共享 state、Job 摘要与事件 |
| 并行 | 真正并发（屏障）、`concurrency=1` 仍执行全组、互不相交键合并 |
| 冲突 | 同组同键写入/删除 → `ContractError`，Stage 失败带 `contract`，不发生 Stage 重试 |
| required/optional | optional 失败继续；required 失败组内跑完、后续组停、Stage 失败；Stage retry 跳过已完成 Job |
| 恢复 | 暂停中断 → 仅保留已成功 Job；`retry_unfinished=False` 整体重跑；控制面 `mode="all"` 清空 |
| Job retry/timeout | Job 自身重试与退避；同步/异步超时；Stage 级超时覆盖整个计划 |
| 分支 | 单 Job 环回、多 Job 多字符串 → 契约错误、未知目标 |
| 存储 | SQLite 往返 `jobs` / `partial_state`，变更检测 |
| 控制面 | Stage 载荷含 Job 摘要；`mode` 合法/非法；HTTP 查询参数 |

**文档**

- `docs/guides/stages.md`：新增 Job/parallel/required/concurrency/retry_unfinished 章节，重写“状态提交”
  “重试”“超时”“失败语义”“环回”以 Job 为基本单位。
- `docs/reference/python-api.md`：`Job` / `job` / `parallel` / `JobSnapshot` / 新 `Stage` 构造。
- `docs/design/architecture.md`、`docs/getting-started/quickstart.md`、`docs/index.md`、`README.md`、
  `CHANGELOG.md`、`docs/reference/state-machine.md`：同步示例与事件。
- 删除所有“继承 Stage 实现 run”的示例。

---

## 已接受代价（D25）

- `concurrency` 默认 1：`parallel(a, b)` 不配 `concurrency` 实际按声明的并行组语义执行但仍串行调度；
- Stage 私有线程没有全局背压，线程数约为“活跃 Stage 数 × min(组大小, concurrency)”；
- 每次 Job 完成写一次 Stage 行，大 state 场景写入放大；
- Job retry 与 Stage retry 两层并存；
- Job 超时无法强杀线程，只能标记失败并放弃；
- 0.4 与 0.3 的 `Stage` 用法和 `runs.db` 不兼容。

## 验证

```bash
.venv/Scripts/python -m pytest -q
.venv/Scripts/python -m coverage run -m pytest -q && .venv/Scripts/python -m coverage report
.venv/Scripts/python -m mypy
.venv/Scripts/python -m ruff check src tests
```
