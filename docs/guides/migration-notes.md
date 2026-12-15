# 迁移备查

四段历史：从 0.2 升级到 0.3、0.3 升级到 0.4、0.4 升级到 0.5，以及未来把 `scf-crawl-server1`
的采集流程迁入。前几段是升级必须处理的变更，最后一段是能力映射备忘。

## 从 0.4 升级到 0.5

0.5 同时带来两项变化：DAG 定义从“向上游声明依赖”改为“向下游声明边”（**破坏性**），以及 Stage 类内带
`self` 的 Job 和 Flow / Stage / Job 三层生命周期钩子（纯新增）。不新增事件、不改快照结构，**0.4 数据库
可直接使用**。

### 破坏性变更：`depends_on` → `next_stages` + `entry`

| 0.4 | 0.5 | 处理 |
| --- | --- | --- |
| `Stage.depends_on` | `Stage.next_stages` | 反向书写：原来的上游改为“它的 `next_stages` 包含本 Stage” |
| `depends_on=None`（前一个 Stage 之后） | 无隐式顺序 | 显式补边：前一个 Stage 写 `next_stages=("本 Stage",)` |
| `depends_on=()`（无上游，可并行） | 由 `Flow(entry=...)` 表达 | 把这些 Stage 列进入口；入口不得有上游 |
| `Flow(name=..., stages=[...])` | `Flow(name=..., entry=(...), stages=[...])` | `entry` 必填 |
| 无人指向、也无人依赖的 Stage 参与调度 | 从 entry 不可达的 Stage 记为 `unused`，不执行 | 要么接入图，要么删除；控制面 `retry` 仍可激活 |

并发控制相应前移：原先靠“多个 Stage 共享上游 + Stage 自身 `policies`”限流，现在可在上游声明
`next_limit=N`，框架自动生成作用于后续组、按 Run 隔离的协调策略。

### 新增能力

| 能力 | 用法 |
| --- | --- |
| 类内 Job | 在 `Stage` 子类体内用 `@job` 定义第一个参数为 `self` 的方法，实例化时绑定 |
| Job 计划简写 | 序列步骤用元组；整段并行组可直接写 `parallel(...)` |
| 生命周期钩子 | `Flow(hooks=)`、`Stage(hooks=)` / 类属性、`Job(hooks=)` / `@job(hooks=)` / `@stage(hooks=)` |
| `Hooks` API | `on_start` / `on_end` / `on_error` 支持多监听器（装饰器叠加或构造传序列）；`remove(kind, fn)` / `clear(kind=None)`；运行期可增删，不冻结 |
| `Context` 字段 | 新增 `ctx.job`（Stage 级钩子为 `None`）与 `ctx.job_attempt`（Stage 级为 `0`） |
| 新导出 | `Hooks` |

### 行为注意

- **构建后冻结范围**：`Flow(...)` 构建时只冻结 Stage 属性；再改 Stage 属性抛 `FlowConfigError`。
  `Hooks` 不冻结，运行期可增删监听器。
- **实例隔离**：每个 Stage 实例获得类体 `Hooks` 与全部 `Job` 的独立副本（含静态/模块级 Job）。
- **统一执行链**：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件；钩子对 `state` 的写入随结果提交；
  钩子失败按该层失败/重试路径处理，不提交成功结果，`on_start` 失败时不发 `*_started`。
- **异常始终严格**：删除 `Hooks(strict=...)`；任一监听器抛错即停止该槽位并传播。`on_error` 自身异常只记
  日志、不覆盖原始错误。
- **`on_error` 终态一次**：只在最终失败/中断时触发，不在中间重试时触发；写入随失败快照提交。
- **Flow 钩子**：`on_start` 只在首次运行触发（`resume` 不重触发）；`on_end` 仅 `succeeded` 提交前触发；
  `on_error` 仅 `failed` 终态前触发，错误参数是 `snapshot.error` 字符串；`paused` / `cancelled` 不触发
  Flow 任何钩子（取消不触发 `on_end`）。
- **绑定范围**：只绑定类体内第一个参数为 `self` 的方法；模块级函数与 `staticmethod` 不绑定，
  `classmethod` 明确拒绝。

### 验证

```bash
./.venv/Scripts/python.exe -m pytest
./.venv/Scripts/python.exe -m ruff check .
./.venv/Scripts/python.exe -m mypy src
```

## 从 0.3 升级到 0.4

0.4 在 Stage 内部引入 **Job 计划**（Stage = 有序 Job 序列，`parallel(...)` 分组并发）。
**0.3 数据库不可原地升级**：`run_stages` 新增 `jobs` 与 `partial_state` 列，换新文件重跑。

### 破坏性变更

| 0.3 | 0.4 | 处理 |
| --- | --- | --- |
| 子类重写 `Stage.run` | 声明类属性 `jobs`（Job 序列） | 把 `run` 的函数体包成 `Job(fn)` 放进 `jobs`；单步骤可直接用 `@stage` |
| Stage 直接返回下一个 Stage 名 | **Job** 返回 Stage 名触发环回 | 返回值语义移到 Job；一次尝试多个名字或未知名抛 `ContractError` |
| Stage 是唯一执行单元 | `Job` 拥有 `required` / `retry` / `timeout` | 需要的失败隔离放到 Job 级 |
| 失败即整段重跑 | 默认 `retry_unfinished=True` 跳过已成功 Job | 要旧行为设 `retry_unfinished=False` 或 `retry(..., mode="all")` |
| 事件只有 Stage 级 | 新增 `job_started` / `job_retry_scheduled` / `job_finished` / `job_failed` | 按 `job` 字段过滤；`data` 含 `required` |
| `StageSnapshot` 无 Job 信息 | 新增 `jobs`、`partial_state` | 控制面详情与 `/stages` 载荷含 `jobs` 列表 |
| 控制面 `retry` 无模式 | `retry?mode=unfinished|all` | 默认 `unfinished`；`all` 整段重跑 |

### 语义要点

- 串行步骤按声明顺序执行；`parallel(...)` 组内并发数 = `min(concurrency, 待运行 Job 数)`，
  `concurrency` 默认 1（组内串行）。
- 同一并行组两个 Job 写同一 `state` 键 → `ContractError`，Stage 失败且不重试；串行步骤之间允许覆盖。
- 必需 Job 失败：当前组跑完、后续组不启动；`required=False` 的失败只记录，Stage 继续。
- `Stage.timeout` 是整次尝试的共享截止时间，实际 Job 超时取 `min(job.timeout, 剩余)`。
- 暂停/取消中断时 Job 记回 `pending`，已完成 Job 的产物留在 `partial_state`，恢复时跳过它们。
- 契约错误（`ContractError`）始终不重试、不应用 `on_error`。

### 验证

```bash
./.venv/Scripts/python.exe -m pytest
./.venv/Scripts/python.exe -m ruff check .
./.venv/Scripts/python.exe -m mypy src
```

## 从 0.2 升级到 0.3

0.3 重写了调度与存储模型，**数据库不可原地升级**。升级步骤：换新 `runs.db`，代码按下列差异调整。

### 破坏性变更

| 0.2 | 0.3 | 处理 |
| --- | --- | --- |
| 线性链 / 隐式顺序 | 显式 DAG（0.5 起为 `next_stages` + `entry`） | 0.3 时补 `depends_on`；升级到 0.5 时再按上一节改写为前向边 |
| `FanOutStage` / `StageItem` / `stage_items` | 子 Run（`ctx.spawn` / `ctx.join`） | 把条目处理改成子 Flow，父 Stage spawn 后 join |
| `run_flow` 内的静态条目 | 运行期动态条目 | 用子 Run 在运行时按数据扇出 |
| `runtime_only` 重放 | `ctx.acquire` 惰性资源 | 把 session/浏览器构建包进 factory |
| 快照 `cursor` / `from_stage` 续跑 | 按 Stage 状态续跑 | 去掉 `from_stage`，用 `ControlPlane.retry` + `engine.resume` |
| 事件/`stage_items` 表 | 四表 `runs/run_stages/events/commands` | 换库重跑，无需数据迁移脚本 |
| 失败下游标记 skipped | 下游保持 `pending` | 依赖 `skipped` 的下游判断的代码需调整 |
| 返回任意 Stage 名跳过执行 | 返回已声明 Stage 名会**环回**重跑 | 梳理返回值意图；未知名抛 `ContractError` |

### 0.3 迭代内的接口变更（加固后）

- `complete_command(command_id=, result=, worker_id=)` 新增 `worker_id`，必须与认领者一致，否则抛
  `CommandError`。
- 自定义 `StateStore` 需实现新增协议方法：`run_status`、`check_state`、`claim_run` / `renew_run` /
  `release_run` / `run_owner`；`snapshot` 增加 `include_state`，`events` 增加 `limit`。
- `Command.kind` 与 `enqueue_command` 默认值为 `CommandKind.START`（控制面 `retry` 也入队 `start`）。
- `EventHooks` 默认隔离监听器异常；需要旧的“异常向外传播”行为请传 `strict=True`。
- 移除 `InvalidResumeError`；运行租约冲突改抛 `RunLockedError`。
- `state` 不可序列化在 `create_run`/`inject`/保存前即抛 `StateSerializationError`。

### 语义要点

- `engine.resume` 对 `succeeded`/`failed`/`cancelled` 直接返回。要让失败的运行继续，必须先用
  `ControlPlane.retry(stage=...)`，它会重置失败 Stage 及其传递下游。
- 失败的 Stage 不会被自动重排，其下游保持 `pending`，其余并行分支继续跑完，运行最终判 `failed`。
- `on_error="skip"` 只把**出错 Stage**标记为 `skipped`，下游照常推进。
- 暂停/取消是协作式的：Stage 在 `ctx.checkpoint()` 或边界响应；半成品 `state` 不提交。
- 每次尝试的 `attempts`、进入次数 `visits` 都累计（跨重试与环回）。

### 验证

```bash
./.venv/Scripts/python.exe -m pytest
./.venv/Scripts/python.exe -m ruff check .
./.venv/Scripts/python.exe -m mypy src
```

## 从 scf-crawl-server1 迁入（备忘）

原 `scf-crawl-server1` 面向税局登录、税务、发票采集，Python 3.8。迁移目标是把这些采集步骤落到 crawlflow 的 Stage / Flow 上。

### 能力映射

| server1 结构 | crawlflow 对应 |
| --- | --- |
| 登录步骤（会话、cookie） | 一个 `login` Stage，`ctx.acquire` 管 session |
| 税务数据抓取 | Stage，读写共享 `state`，先后由 `next_stages` 保证 |
| 发票采集（按票据/期间扇出） | 父 Stage `ctx.spawn` 每个条目一个子 Flow |
| 外部接口限速 | `Policy(min_interval=..., max_concurrency=...)` |
| 失败重试/断点续跑 | `RetryPolicy` + `SQLiteStateStore` 持久化 |
| 人工干预/补数 | 控制面 `inject` / `pause` / `retry` |

### 运行时差异

- **Python 3.8 → 3.10+**：用项目 venv（`.venv/Scripts/python.exe`，3.10.11）；`|` 联合类型、`match`、
  `from __future__ import annotations` 等需按 3.10 语法书写。
- **动态条目用子 Run**：server1 里按列表循环的采集，改为运行时按数据 `ctx.spawn`，不要试图在构建期
  确定条目数。
- **限速是进程内**：`Coordinator` 只在单个执行器进程内计数。多进程部署时，税局侧的真实全局限速要靠
  网关/上游或单进程集中执行来保证。
- **状态是共享普通字典**：引擎不校验键、不裁决写入；并行写同一键按提交顺序合并（last-writer-wins）。
  缺键表现为普通 `KeyError`，按 Job/Stage 的既有失败语义处理。结构用 `TypedDict` 表达，关键字段在测试中覆盖。
- **登录会话不进 `state`**：session/浏览器是活对象，放 `ctx.acquire`；`state` 只放可序列化的 cookie 等。

### 建议落地顺序

1. 先把一个税种的最小链路（登录 → 抓取 → 落库）做成一个 Flow，用 `InMemoryStateStore` 跑通。
2. 换成 `SQLiteStateStore`，验证暂停/注入/续跑。
3. 把发票等按条目采集改成子 Run，配 `Policy` 限速。
4. 接入 `App` + 控制面，用 `POST /runs` 触发、事件游标观测。
