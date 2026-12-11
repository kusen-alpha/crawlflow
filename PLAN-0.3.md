# crawlflow 0.3.0 实施计划

从"线性链 + 单一 cursor"改为"DAG + 子 Run + 干预级控制 + 事件流"。渐进改造：保留存储/上下文/钩子/注册表/控制面骨架，重写 engine 调度核心。

破坏性变更，不留兼容别名。**没有外部使用者**（server1 的接入层一并删除），所以旧 `runs.db` 不做迁移。

---

## Batch 0 — 先删，减少干扰

| 动作 | 路径 |
|---|---|
| 删 | `src/crawlflow/fanout.py`（FanOutStage 砍掉） |
| 删 | `src/crawlflow/control/__pycache__/flask.cpython-310.pyc` 等陈旧 pyc |
| 删 | `tests/test_fanout.py` |
| 删 | `examples/mini_flow/`、`examples/api_spider_flow/`、`examples/ops_console/` |
| 删 | `examples/README.md`（随示例一起重写） |
| 删 | `docs/guides/migration-scf-crawl-server1.md`（描述的是已删除的接入层） |
| 删 | `docs/examples/*`（对应已删示例） |
| 删 | `scf-crawl-server1/application/collectflow/`（server1 侧，含引用 `control.flask` 的 `runtime.py`） |

`runtime_only` 与 SQLite legacy 迁移在 Batch 1/2 随代码一起删（它们嵌在 `stage.py` / `engine.py` / `stores/sqlite.py` 里）。

---

## Batch 1 — 快照与状态模型

**`src/crawlflow/state.py`**
- `RunSnapshot` 去掉 `cursor` 字段
- 新增 `parent_run_id`、`sub_run_ids`
- `RunStatus` 增加 `paused`
- `StageSnapshot` 状态枚举补 `pending` / `skipped`（skipped 用于失败分支的下游）

**`src/crawlflow/stores/sqlite.py`**
- `runs` 表去 `cursor`，加 `parent_run_id`
- 快照写入改增量：只写变化的 stage 行与 state 增量，不再每次重写整个 state + 全部 stages（现 `sqlite.py:208-236`）
- 删除就地 legacy schema 迁移（现 `sqlite.py:480-536`）
- 加 `state_injected` 的版本校验写入路径（复用现有 CAS）

**`src/crawlflow/stores/memory.py`** — 同步上述结构变化。

**行为变更**：0.2 的 `runs.db` 打开即失败（表结构不兼容），不做迁移。

---

## Batch 2 — DAG 调度核心（engine 重写）

**`src/crawlflow/flow.py`**
- `Stage` 声明新增 `depends_on: tuple[str, ...]`
- `Flow.build()` 静态校验，违约抛 `ContractError`：
  1. `depends_on` 引用不存在的 Stage
  2. 拓扑有环
  3. **可能并行的两个 Stage `provides` 同一个键**（写冲突）
  4. `requires` 的键既不在 `initial_state` 也不在上游（`depends_on` 传递闭包）的 `provides` 里

**`src/crawlflow/stage.py`**
- 删 `FanOutStage`
- 删 `runtime_only`
- 加 `depends_on`
- 加协作式检查点：Stage 在长循环里调 `ctx.checkpoint()`，引擎在此处响应暂停/取消

**`src/crawlflow/context.py`**
- 加 `checkpoint()`
- `runtime` 区保留（承载活对象），但框架不再负责重放

**`src/crawlflow/engine.py`** — 单 `while cursor` 循环（现 `engine.py:218-278`）整体替换为拓扑调度：
- 就绪集合 = 未完成 + 依赖全部 succeeded
- 失败语义：**只把失败分支的下游标记 `skipped`，其余并行分支继续跑完**；run 最终判 `failed`，state 保留已完成分支产出
- 重试：失败分支的下游从 `skipped` 重置为 `pending`，只重跑失败分支及其下游
- 暂停：默认在 Stage 边界停；Stage 调 `checkpoint()` 时立即停
- 取消：停止调度新 Stage，等已在跑的跑完，run 判 `cancelled`（终态，不可恢复）
- 暂停与取消都向下传播给子 Run
- 子 Run：父 Stage 启动并等待；子 Run 独立快照/事件/续跑；结果写回父 state；**失败由父 Stage 自己判断要不要抛**（框架只交付结果列表）
- 协调策略在 Stage 执行前后申请/释放

**新增 `src/crawlflow/executor.py`**
- 统一执行器：一个线程池同时跑就绪 Stage 与子 Run
- 与 `App` 的 worker 池**分离**，避免"父 Stage 占着 worker 等子 Run、子 Run 等池"的死锁
- 并发上限由协调策略（`max_concurrency`）控制，不另设参数

**`src/crawlflow/errors.py`** — 补 `PauseError`（如在不可暂停处请求暂停）等新错误类型。

---

## Batch 3 — 协调器

**新增 `src/crawlflow/coordinator.py`**
- **进程内（内存）**，无存储依赖
- 策略：`min_interval`（最小间隔）、`max_concurrency`（并发上限）、`exclusive`（互斥）
- key 由 Stage/Flow 声明的表达式给出（父 run+stage、税局编码等）

**`src/crawlflow/stage.py` / `flow.py`** — 加声明式策略属性。

**已知限制（写进文档）**：协调只在单进程内有效。server1 那种多进程部署将来迁移时仍需宿主自己的 Redis 锁。

---

## Batch 4 — 控制面

**`src/crawlflow/control/core.py`**
- 新增 `pause(run_id)` / `resume(run_id)` / `inject_state(run_id, patch, expected_version)` / `children(run_id)`
- `cancel` 语义更新为"停止调度 + 等在跑的跑完"
- `inject_state`：任意键可改；版本不匹配返回冲突；每次注入追加 `state_injected` 事件
- `resume` 覆盖被取消与被暂停两种 run

**`src/crawlflow/control/fastapi.py`** — 挂对应端点：
- `POST /runs/{id}/pause`（202）
- `POST /runs/{id}/resume`（202）
- `PATCH /runs/{id}/state`（带 `expected_version`，冲突 409）
- `GET /runs/{id}/children`

**`src/crawlflow/app.py`**
- 装配统一执行器
- **修 bug**：`App._execute` 现在忽略 `command.stage`（`app.py:173`），store 层直接下 RETRY 会退化成普通 resume
- `App.resume` 挂到路由（0.2 只有 Python 入口）

**`src/crawlflow/worker.py`** — 指令队列与租约心跳保留（跨进程互斥仍靠它），适配新的调度入口。

**鉴权**：不内置，文档要求放在网关后面，并明确列出哪些端点能改写数据。

---

## Batch 5 — 事件

**`src/crawlflow/hooks.py`**
- 监听器异常不再静默吞掉（现 `hooks.py:70-79`）

**新增事件类型**：`run_paused` / `run_resumed` / `state_injected` / `stage_skipped` / `sub_run_started` / `sub_run_finished`

**逐项事件**：FanOut 已砍，"逐项"由子 Run 承担——每个子 Run 有自己的完整事件时间线，父 run 追加 `sub_run_started` / `sub_run_finished` 指向子 `run_id`，控制面可下钻。

**订阅形态**：游标拉取（`GET /runs/{id}/events?after_seq=`）+ 进程内钩子。**不加 SSE/WebSocket**。

---

## Batch 6 — 测试、文档、版本

**测试（先写新的，再删旧的）**

| 新增 | 覆盖 |
|---|---|
| `tests/test_dag.py` | 拓扑调度、并行、`depends_on` 静态校验四类违约 |
| `tests/test_failure_semantics.py` | 只跳过下游、其余跑完、state 保留、重试只重跑失败分支 |
| `tests/test_sub_runs.py` | 启动与等待、结果回传、父 Stage 自行判定失败、父子取消/暂停传播 |
| `tests/test_pause.py` | Stage 边界暂停、协作式检查点暂停、恢复 |
| `tests/test_inject.py` | 任意键注入、版本冲突 409、`state_injected` 事件 |
| `tests/test_coordinator.py` | min_interval / max_concurrency / exclusive |
| `tests/test_control_intervention.py` | pause / resume / inject / children 端点 |

保留（应原封不动绿）：`test_stores.py`、`test_context.py`、`test_registry.py`、`test_cross_process.py`、`test_gevent_embedding.py`、`test_hooks.py`（补异常传播用例）

重写：`test_engine.py`、`test_branches.py`（跳转/循环保留，语义随 DAG 调整）、`test_commands.py`、`test_app.py`、`test_control_core.py`、`test_control_fastapi.py`

删除：`test_fanout.py`（Batch 0）

**文档**
- `README.md` 按新模型重写；非目标章节更新（DAG/子 Run/协调已入目标，协调器限进程内）
- `docs/design/decisions.md`：D3（线性链，DAG 排除）作废，新增 DAG / 子 Run / 协调 / 暂停 / 注入 / 事件各条
- `docs/design/architecture.md` 按新调度模型重写
- `docs/guides/`：`stages.md`（去 FanOut/runtime_only，加 depends_on/checkpoint）、`control-plane.md`（加干预级端点）、`state-stores.md`（去 cursor、增量写）、`deployment.md`（鉴权靠网关）
- `docs/reference/`：`state-machine.md`、`python-api.md`、`errors.md` 同步
- 新增 `docs/guides/migration-notes.md`：记录迁移前置（server1 需从 Python 3.8 升到 3.10+；动态工作项用子 Run 表达；协调器进程内限制）

**版本**：`pyproject.toml` `0.2.0` → `0.3.0`；新建 `CHANGELOG.md` 列全部破坏性变更。

---

## 验收

一条仿真流程端到端跑通，同时覆盖：DAG 分支并行 + 子 Run 并发 + 限速策略 + 暂停→注入 state→恢复 + 事件游标拉取。假数据，不还原税局特征。

## 风险

1. **快照表结构不兼容**：0.2 的 `runs.db` 直接失效。已确认无外部使用者（server1 接入层随 Batch 0 删除），可接受；写进 CHANGELOG。
2. **静态校验可能拒绝既有 Flow 定义**：仓库内已无生产 Flow 定义（示例全删），影响面为零。
3. **协调器进程内**：多进程部署下限速失效。文档必须写明，不能让人误以为跨进程有效。
4. **执行器与 worker 池分离**：两套线程池，暂停/取消的传播路径要覆盖两条，否则会出现"父 run 已取消但子 Run 还在跑"。
5. **指令租约保留**：它是跨进程互斥的唯一保障，重写调度核心时不要顺手删掉。
