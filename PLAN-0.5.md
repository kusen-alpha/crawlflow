# crawlflow 0.5.0 实施计划

在 Stage 类内支持带 `self` 的 Job，并为 Flow / Stage / Job 三层新增生命周期钩子
`on_start` / `on_end` / `on_error`。版本 0.5.0：新增特性，公开 API 向后兼容。

设计基线见 `docs/design/decisions.md` D26。质量门禁不变：ruff（E/F/I/UP/B/SIM，100 列）、
mypy strict（`src/crawlflow`）、覆盖率 **100%**（语句 + 分支）。

---

## 语义总表

| 层 | 钩子入参 | 触发时点 | 次数 |
|---|---|---|---|
| Job | `Context`（含 `job` / `job_attempt`） | `on_start` 调用前 / `on_end` 业务成功后 / `on_error` 最终失败或中断 | `on_start`/`on_end` 每次调用（含重试）；`on_error` 仅最终一次 |
| Stage | `Context`（`job=None`、`job_attempt=0`） | `on_start` 尝试前 / `on_end` 成功后 / `on_error` 最终失败或中断 | `on_start`/`on_end` 每次尝试；`on_error` 仅最终一次 |
| Flow | `RunSnapshot` | `on_start` 首次运行开始前 / `on_end` 仅成功提交前 / `on_error` 仅失败终态提交前 | 每个 Run 最多一次 |

- **钩子组**：`Hooks`，`on_start(payload)` / `on_end(payload)` / `on_error(payload, error)`；每槽支持多监听器：
  装饰器叠加按注册顺序追加，构造参数传单个可调用对象或序列；同一槽位重复登记同一函数、非可调用、未知
  kind 抛 `FlowConfigError`。提供 `remove(kind, fn)` / `clear(kind=None)`；不冻结，运行期可增删。
- **绑定方式**：`hooks = Hooks()` + `@hooks.on_start` 等注册装饰器；也可 `Hooks(on_start=...)` 构造。
  `Flow(hooks=)`、`Stage(hooks=)` / 类属性 `hooks`、`Job(hooks=)` / `@stage(hooks=)` / `@job(hooks=)`。
  每个 Stage 实例获得类体 `Hooks` 与全部 Job 的独立副本（含静态/模块级 Job）。
- **统一执行链**：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件。`on_start` / `on_end` 监听器共享同一
  活 `Context`，写入随结果提交；任一监听器抛错即中断该槽位并按该层既有失败/重试路径处理，不提交成功结果。
  `*_started` 在 `on_start` 全部通过后发出；终态事件在 `on_end` 通过并提交后发出。
- **`on_error`**：只在最终失败/中断时触发一次（中间重试不触发），在失败快照提交前执行，写入随失败快照提交；
  自身异常只记日志，不覆盖原始错误，不重试也不再触发钩子；同槽位失败时写入回滚。
- **Flow 钩子**：`on_start` 仅首次运行触发（`resume` 不重触发），失败则 Run 不执行任何 Stage 并以钩子错误
  落盘 `failed`；`on_end` 仅 `succeeded` 提交前触发，失败则 Run 改为 `failed`；`on_error` 仅 `failed` 终态
  提交前触发，错误参数是 `snapshot.error` 字符串；`paused` / `cancelled` 不触发 Flow 钩子。
- **入参**：`Context` 新增 `job: str | None`、`job_attempt: int`；Stage 钩子为 `None` / `0`。
- **异常**：删除 `strict` 开关，所有监听器异常严格传播；`async def` 钩子复用既有异步通道，无单独超时。
- **只读配置**：Stage 支持类体内带 `self` 的 Job / 钩子函数，实例化时绑定；`Flow` 构建后只冻结 Stage 属性，
  `Hooks` 不冻结。模块级函数与 `staticmethod` 不绑定；`classmethod` 明确拒绝。

---

## Batch 1 — `Hooks` 与绑定（`stage.py` / `context.py`）

**`stage.py`**

- 新增 `Hooks[P]`：`on_start(fn)` / `on_end(fn)` / `on_error(fn)` 注册装饰器返回原函数，多监听器按注册
  顺序追加；构造参数接受单个可调用对象或序列；重复登记同一监听器/非可调用/未知 kind 抛
  `FlowConfigError`；提供 `remove(kind, fn)` / `clear(kind=None)`；内部锁 + 不可变元组 COW，不冻结；
  `copy()` 供实例绑定。
- `Job` 新增 `hooks`；构造接受 `staticmethod` 并解包；`classmethod` 抛 `FlowConfigError`；
  修复 async `staticmethod` 的 `is_async` 检测。
- `Stage` 新增类属性 `hooks`、构造参数 `hooks`；`__init__` 为每个实例复制并绑定 `jobs` 与 `hooks`
  （含无 `self` 的模块级/静态 Job 也复制为实例专属 Job）。
- `Stage.__setattr__` 在 `_frozen` 后抛 `FlowConfigError`；`freeze()` 仅冻结 Stage 属性，不冻结 `Hooks`。
- `FunctionStage` 与 `@stage` 增加 `hooks` 参数；`@job` 增加 `hooks` 参数。
- 绑定后的 Job 仍是 `Job`；`ParallelGroup` 重建为绑定后的成员。

**`context.py`**

- `Context` 增加 `job: str | None = None`、`job_attempt: int = 0`。

## Batch 2 — 校验与冻结（`flow.py`）

- `Flow` 增加 `hooks` 参数与属性；构建时校验类型与签名，不冻结 `Hooks`。
- `_validate_stage` 增加：`hooks` 必须是 `Hooks`；每个 Job / 钩子可调用对象的签名必须能接受
  `ctx`（`on_error` 还能接受 `error`），否则 `FlowConfigError`；`classmethod` 明确报错。
- 校验通过后 `item.freeze()`：Stage 属性只读；`stage.hooks` / 各 Job 的 `hooks` 保持可变。

## Batch 3 — 引擎钩子（`engine.py`）

- 新增 `_run_hook(hooks, kind, *args)`：按当前监听器元组快照顺序调用；同步调用；返回 awaitable 时走
  异步通道；异常不隔离，立即中断该槽位并向所在层传播。
- **Job**：`on_start` 调用 Job 前（通过后发 `job_started`）；`on_end` 业务成功后、合并/落盘与
  `job_finished` 前；`on_error` 仅最终失败/中断时、失败快照提交与 `job_failed` 前（重试不触发）；
  `Context.job` / `job_attempt` 按次填写；钩子写入随结果/失败快照提交。
- **Stage**：每次尝试构造 Stage 级 `Context`（`job=None`）；`on_start` Job 计划前（通过后发
  `stage_started`）；`on_end` 成功后、`stage_succeeded` 落盘与事件前；`on_error` 仅最终失败/中断时、
  失败快照提交前（skip 的原始失败与中断同样触发一次）。
- **Flow**：`on_start` 仅首次运行触发，失败则不执行 Stage 并以钩子错误落盘 `failed`；`on_end` 仅
  `succeeded` 提交前触发，失败则改为 `failed` 并走 Flow `on_error`；`on_error` 仅 `failed` 终态提交前
  触发，错误参数为 `snapshot.error` 字符串；`paused` / `cancelled` 不触发 Flow 钩子。
- `on_error` 自身异常只记日志，不覆盖原始错误；同一槽位失败时写入回滚。

## Batch 4 — 导出与版本

- `__init__.py` 导出 `Hooks`；`__version__ = "0.5.0"`。
- `docs/reference/index.md`、`install.md` 等版本引用同步。

## Batch 5 — 测试与文档

**测试（新增 `tests/test_hooks.py`）**

| 类别 | 覆盖点 |
|---|---|
| 定义 | `Hooks` 多监听器注册/顺序、重复登记、构造参数（单个/序列）、`remove`/`clear`、运行期增删快照、`classmethod` 拒绝 |
| 绑定 | 类内 `@job` 带 `self`、继承方法绑定、模块级函数不绑定、`staticmethod` 可用且 async 识别正确 |
| Job 钩子 | start/end/error 次数与顺序、重试每次成对、`required=False`、契约错误、`RunInterrupted` |
| Stage 钩子 | 每次尝试、skip 的 on_error、契约错误、暂停中断与恢复 |
| Flow 钩子 | run / resume 会话、成功、失败、取消、暂停不成对、错误为字符串 |
| 入参 | `ctx.job`、`ctx.job_attempt`、Stage 钩子为 None/0；Flow 钩子拿 `RunSnapshot` |
| 活对象 | 钩子拿到同一 `runtime` 对象；钩子改 `state` 不改变业务提交 |
| 异常 | 默认隔离、strict 传播、钩子异常不再触发钩子 |
| 冻结 | Flow 构建后改 Stage 属性抛错；`Hooks` 仍可增删监听器 |
| 校验 | 钩子签名不符、Job 签名不符、`classmethod` 报错 |
| async | `async def` 钩子执行 |

**文档**

- 新增指南章节：Stage 类内 Job 与 `self`、三层 `Hooks`、触发时点与映射表、活对象与只读约定。
- 更新 `stages.md`、`python-api.md`、`state-machine.md`（不新增事件）、`architecture.md`、
  `quickstart.md`、`index.md`、`README.md`、`migration-notes.md`（0.4→0.5）、`CHANGELOG.md`。
- `docs/design/decisions.md` 增加 D26，记录本基线。

---

## 已接受代价

- 钩子写入随结果/失败快照提交，用户需理解失败收尾的写入效应；`on_error` 自身异常被隔离。
- `on_start` / `on_end` 失败会消耗重试或使运行失败。
- Stage 属性构建后冻结：运行期改配置需重建 Stage/Flow；运行期只能热更新 `hooks`。
- 每个 Job 调用最多额外一次钩子分派；钩子卡住会卡住该 Run（无独立超时）。
- 类内绑定按 MRO 函数身份识别，同名但重新赋值的函数不会被绑定。

## 验证

```bash
.venv/Scripts/python -m pytest -q
.venv/Scripts/python -m coverage run -m pytest -q && .venv/Scripts/python -m coverage report
.venv/Scripts/python -m mypy src
.venv/Scripts/python -m ruff check .
.venv/Scripts/python -m mkdocs build --strict
```
