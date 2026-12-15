# 状态机与事件

## 运行状态

```mermaid
stateDiagram-v2
    [*] --> running: engine.create / App.start（入队 START）
    running --> succeeded: 全部 Stage 成功或跳过
    running --> failed: Stage abort 失败 / 分支目标非法 / 依赖不可满足
    running --> paused: 控制面 pause
    paused --> running: 控制面 resume / App.resume
    running --> cancelled: 控制面 cancel
    paused --> cancelled: 控制面 cancel
    cancelled --> running: 控制面 resume / App.resume
    succeeded --> [*]
```

| 值 | 含义 |
| --- | --- |
| `running` | 正在执行；可能刚创建、START 指令尚未被消费 |
| `paused` | 协作式暂停；Stage 在下一个 `checkpoint`/边界停下 |
| `succeeded` | 全部 Stage 为 `succeeded` 或 `skipped` |
| `failed` | 某 Stage 失败、分支目标非法，或存在无法满足依赖的 Stage |
| `cancelled` | 控制面取消；可经 `resume` 重新启动 |

- `pause` / `resume` / `cancel` 会级联到直属子 Run（递归），且只作用于与父 Run 先前状态相同的子 Run。
- `engine.resume` 对 `succeeded`/`failed`/`cancelled` 直接返回；`ControlPlane.resume` 才把 `cancelled`
  重新拉回 `running`。失败的运行要继续，必须先用 `ControlPlane.retry`。
- 驱动前引擎必须取得该 Run 的运行租约；另一驱动者持有有效租约时 `engine.resume` 抛 `RunLockedError`，
  控制面的 `resume`/`retry` 返回 409。`App` 只回收租约已过期的 `running` 运行。

## Stage 状态

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running: 依赖满足，提交 stage_started
    running --> succeeded: 提交 state（含环回）
    running --> failed: 重试耗尽且 abort / 分支目标非法
    running --> skipped: 重试耗尽且 on_error=skip
    running --> running: stage_retry_scheduled
    running --> pending: 暂停/取消中断
    failed --> pending: 控制面 retry
    skipped --> pending: 控制面 retry
```

| 值 | 含义 |
| --- | --- |
| `pending` | 尚未执行；失败 Stage 的下游保持此状态 |
| `running` | 执行中（含重试尝试） |
| `succeeded` | 成功，`state` 已提交 |
| `failed` | 失败，`state` 变更已丢弃 |
| `skipped` | 失败后按 `on_error="skip"` 标记（下游照常推进）；或从 `entry` 不可达的 Stage 在创建时直接落为 `skipped`（`error="unused: not reachable from entry"`，不执行、不发事件） |

- `attempts` 累计实际尝试次数（跨重试与环回）；`visits` 累计进入次数。
- 创建 Run 时，`entry` 不可达的 Stage 直接持久化为 `skipped`（`unused: not reachable from entry`），
  作为已满足节点参与下游判定，但从不提交 `stage_*` 事件；控制面 retry 仍是重新激活它们的逃生口。
- Stage 内任一 Job 返回已声明的 Stage 名表示环回：目标及其传递下游重置为 `pending` 后重跑，中间 Stage
  **不会**被跳过。
- Job 返回多个名字、未知名字或不可用（unused）的目标抛 `ContractError`，运行立即 `failed`。
- 并行分支里 Stage 失败时，同批兄弟分支继续跑完；整批结束后无更多可调度 Stage，运行在 `_finalize` 判 `failed`。

## Job 状态

`StageSnapshot.jobs` 保存每个 Job 的状态（`StageStatus` 同套枚举）：

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running: 轮到该 Job，提交 job_started
    running --> succeeded: 合并工作副本，提交 job_finished
    running --> running: job_retry_scheduled
    running --> failed: 重试耗尽（必需或可选）
    running --> pending: checkpoint 中断 / 暂停取消
    failed --> pending: Stage 重试 / 控制面 retry
```

- 必需 Job 失败：当前并行组跑完、后续组不启动，Stage 进入 Stage 重试/最终失败。
- `required=False` 的失败只记 `failed` 摘要，Stage 继续。
- Job 摘要随快照持久化；`retry_unfinished=True` 时重试/恢复跳过 `succeeded` 的 Job。

## 指令状态

```mermaid
stateDiagram-v2
    [*] --> pending: 入队（默认 kind=start）
    pending --> claimed: worker 认领
    claimed --> pending: 租约过期（下次认领回收）
    claimed --> claimed: renew_command 续约
    claimed --> done: complete_command（校验 worker_id 归属）
    done --> [*]
```

| 种类 | 用途 |
| --- | --- |
| `start` | 默认值；`App.start`、`App.resume`、崩溃回收，以及控制面 `retry`（`stage` 记录被重试的 Stage） |
| `retry` | 调用方自行区分语义时的标记；worker 回调自行解释，执行路径与 `start` 相同 |

去重维度 `(run_id, stage, kind)`：同维度已有 `pending`/`claimed` 指令时 `enqueue_command` 返回已有指令。
`complete_command` 要求指令仍为 `claimed` 且由同一 `worker_id` 持有，否则抛 `CommandError`。

## 事件目录

`seq` 由存储分配，同一 Run 内单调递增；`events(after_seq=...)` 用于游标消费。

| 事件 | `stage` | `data` |
| --- | --- | --- |
| `run_started` | `None` | `{}` |
| `run_resumed` | `None` | `{}` |
| `run_succeeded` | `None` | `{}` |
| `run_failed` | 失败 Stage（或无，依赖不可满足时为首个未完成 Stage） | `{"error": str}` |
| `run_paused` | `None`（级联子 Run 的 `stage` 也为 `None`，`data` 带 `parent_run_id`） | `{}` |
| `run_cancelled` | `None` | `{}` |
| `state_injected` | `None` | `{"keys": [排序后的键]}` |
| `stage_started` | Stage 名 | `{"attempt": int, "visit": int}` |
| `stage_succeeded` | Stage 名 | `{"attempt": int}`；环回时附 `"loop_to": str` |
| `stage_failed` | Stage 名 | `{"error": str}`；分支目标非法附 `"contract": true` |
| `stage_skipped` | Stage 名 | `{"error": str}` |
| `stage_retry_scheduled` | Stage 名 | `{"attempt": int, "error": str, "backoff": float}` |
| `job_started` | Stage 名 | `{"job": str, "attempt": int, "required": bool}` |
| `job_retry_scheduled` | Stage 名 | `{"job": str, "attempt": int, "required": bool, "error": str, "backoff": float}` |
| `job_finished` | Stage 名 | `{"job": str, "attempt": int, "required": bool}` |
| `job_failed` | Stage 名 | `{"job": str, "attempt": int, "required": bool, "error": str}`；契约冲突附 `"contract": true`，checkpoint 中断附 `"interrupted": true` |
| `sub_run_started` | 父 Stage 名 | `{"sub_run_id": str, "flow": str}` |
| `sub_run_finished` | 父 Stage 名 | `{"sub_run_id": str, "status": str}` |
| `command_enqueued` | Stage 名（`start` 为 `None`） | `{"command_id": str}` |
| `command_claimed` | Stage 名（`start` 为 `None`） | `{"command_id": str, "worker_id": str}` |
| `command_done` | Stage 名（`start` 为 `None`） | `{"command_id": str, "result": str}` |

`command_done.result`：`"ok"` 或 `"failed: <异常类型>: <信息>"`。

级联事件（子 Run 的 `run_paused`/`run_resumed`/`run_cancelled`）在 `data` 中带 `parent_run_id`。

## 生命周期钩子时点

0.5 的生命周期钩子**不新增事件**，状态图与事件目录不变。`on_start` / `on_end` 是执行环节，
`on_error` 只在最终失败/中断时触发一次：

| 层 | 钩子 | 相对事件与提交 |
| --- | --- | --- |
| Job | `on_start` | 调用 Job 前；全部通过后发 `job_started`。失败则本次失败（走重试/失败路径），不发 `job_started` |
| Job | `on_end` | 业务成功后、合并/落盘与 `job_finished` 前；失败则本次失败（走重试/失败路径） |
| Job | `on_error` | 最终失败/中断时、失败快照落盘与 `job_failed` 前（重试不触发） |
| Stage | `on_start` | Job 计划开始前；全部通过后发 `stage_started`。失败则本次尝试失败（走重试/失败路径），不发 `stage_started` |
| Stage | `on_end` | 成功后、`stage_succeeded` 落盘与事件前；失败则本次尝试失败（走重试/失败路径） |
| Stage | `on_error` | 最终失败/中断时、失败快照落盘与 `stage_failed` / `stage_skipped` 前；中断时在 Stage 重置为 `pending` 前 |
| Flow | `on_start` | 首次运行开始前（`resume` 不重触发）；失败则 Run 不执行任何 Stage，以钩子错误落盘 `failed` |
| Flow | `on_end` | 仅 `succeeded` 提交与 `run_succeeded` 事件前；失败则改为 `failed` 并走 Flow `on_error` |
| Flow | `on_error` | 仅 `failed` 终态提交与 `run_failed` 事件前，错误参数为 `snapshot.error` 字符串 |

- 统一执行链：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件；`on_start` / `on_end` 监听器共享同一活
  `Context`，写入随成功结果提交；任一监听器抛错即停止该槽位并按该层既有失败/重试路径传播。
- `on_error` 的写入随失败快照提交；自身异常只记日志、不覆盖原始错误、不重试。同一槽位部分监听器失败时，
  该槽位写入整体回滚。
- `paused` / `cancelled` 不触发 Flow 任何钩子（取消不触发 `on_end`），`resume` 不重新触发 Flow `on_start`。
- `RunInterrupted` 最终中断会触发 Job 与 Stage 的 `on_error` 各一次。

## 快照字段

`RunSnapshot` 是存储的权威记录：

| 字段 | 说明 |
| --- | --- |
| `run_id` / `flow_name` | 标识 |
| `status` | `RunStatus` |
| `version` | CAS 版本号；创建后为 1，每次 `save_snapshot` +1 |
| `created_at` / `updated_at` | Unix 时间戳（秒） |
| `stages` | `dict[str, StageSnapshot]`，保持 Flow 定义顺序 |
| `state` | 持久化状态字典 |
| `error` | 失败信息（`"<异常类型>: <信息>"`），成功时为 `None` |
| `parent_run_id` | 子 Run 指向父 Run，顶层为 `None`（无 `cursor` 字段） |

`StageSnapshot`：

| 字段 | 说明 |
| --- | --- |
| `name` | Stage 名 |
| `status` | `StageStatus` |
| `attempts` | 累计尝试次数（含重试与环回） |
| `visits` | 进入次数 |
| `started_at` / `finished_at` | 首次开始与最近完成时间（秒） |
| `error` | 最近一次失败信息 |
| `jobs` | `dict[str, JobSnapshot]`：每个 Job 的状态、尝试次数与错误 |
| `partial_state` | 失败/中断时 Stage 的工作副本（可续跑时保留），用于跳过已成功 Job |

子 Run 关系不存快照：用 `store.children(run_id=...)` 或 `GET /runs/{id}/children` 查询。

## 续跑

续跑不依赖游标，而是依据 Stage 状态：

1. `engine.resume` 读取快照；`succeeded`/`failed`/`cancelled` 直接返回；租约被其他驱动者持有时抛
   `RunLockedError`。
2. `paused` 时把仍为 `running` 的 Stage 重置为 `pending`、运行置 `running`，然后按 DAG 重新调度所有
   `pending` 且依赖已满足的 Stage。Stage 以 `partial_state` 作为工作副本起点，`retry_unfinished=True`
   时跳过已 `succeeded` 的 Job。
3. `ctx.acquire` 的资源在重建的作用域里按需重建，不重放任何 Stage。

要让失败的运行继续：`ControlPlane.retry(stage=...)` 把该 Stage 及其传递下游重置为 `pending`、运行置
`running`、入队 `start`，worker 消费后 `engine.resume` 从这些 `pending` 继续。`mode="all"` 同时清空
该 Stage 的 Job 摘要，整段重跑。
