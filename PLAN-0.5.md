# crawlflow 0.5.0 实施计划

在 Stage 类内支持带 `self` 的 Job，并为 Flow / Stage / Job 三层新增生命周期钩子
`on_start` / `on_end` / `on_error`。版本 0.5.0：新增特性，公开 API 向后兼容。

设计基线见 `docs/design/decisions.md` D26。质量门禁不变：ruff（E/F/I/UP/B/SIM，100 列）、
mypy strict（`src/crawlflow`）、覆盖率 **100%**（语句 + 分支）。

---

## 语义总表

| 层 | 钩子入参 | 触发时点 | 次数 |
|---|---|---|---|
| Job | `Context`（含 `job` / `job_attempt`） | 每次调用前 / 成功后 / 失败后 | 每次调用（含重试） |
| Stage | `Context`（`job=None`、`job_attempt=0`） | 每次尝试开始 / 成功 / 失败 | 每次 Stage 尝试 |
| Flow | `RunSnapshot` | 每次驱动会话开始 / 终态 | 每次 `run` / `resume` |

- **钩子组**：`Hooks`，字段 `on_start(payload)` / `on_end(payload)` / `on_error(payload, error)`，
  每个钩子位只允许一个函数；重复登记立即 `FlowConfigError`。
- **绑定方式**：`hooks = Hooks()` + `@hooks.on_start` 等注册装饰器；也可 `Hooks(on_start=...)` 构造。
  `Flow(hooks=)`、`Stage(hooks=)` / 类属性 `hooks`、`Job(hooks=)` / `@stage(hooks=)` / `@job(hooks=)`。
- **对称规则**：每次开始有且仅有一个 `on_end` 或 `on_error`。暂停不结束 Flow 会话，恢复时重新 `on_start`。
- **特殊终态**：`RunInterrupted` 走 `on_error`；`on_error="skip"` 的原始失败走 `on_error`；
  Flow 取消走 `on_end`（用 `snapshot.status` 区分）；Flow `failed` 的错误是 `snapshot.error` 字符串。
- **入参**：`Context` 新增 `job: str | None`、`job_attempt: int`；Stage 钩子为 `None` / `0`。
- **活对象**：钩子拿同一个活 `Context`（`state`/`runtime`/`services` 不拷贝）；引擎不合并钩子写入。
- **异常**：默认隔离并记日志；`Hooks(strict=True)` 按该层正常失败/重试路径传播；钩子异常不再触发钩子。
- **sync/async**：钩子复用既有异步执行通道，无单独超时。
- **顺序**：落盘 → 事件 → 钩子；`on_start` 在 `*_started` 事件之后、真正调用之前。
- **只读配置**：Stage 支持类体内带 `self` 的 Job / 钩子函数，实例化时绑定；`Flow` 构建后 Stage 冻结
  （`self` 只读）。模块级函数与 `staticmethod` 不绑定；`classmethod` 明确拒绝。

---

## Batch 1 — `Hooks` 与绑定（`stage.py` / `context.py`）

**`stage.py`**

- 新增 `Hooks[P]`：`on_start(fn)` / `on_end(fn)` / `on_error(fn)` 注册装饰器返回原函数；
  构造参数同名字段、`strict`；`freeze()` 后登记抛 `FlowConfigError`；`copy()` 供实例绑定。
- `Job` 新增 `hooks`；构造接受 `staticmethod` 并解包；`classmethod` 抛 `FlowConfigError`；
  修复 async `staticmethod` 的 `is_async` 检测。
- `Stage` 新增类属性 `hooks`、构造参数 `hooks`；`__init__` 为每个实例复制并绑定
  `jobs` 与 `hooks` 中属于本类的方法（按 MRO 查找同名函数）。
- `Stage.__setattr__` 在 `_frozen` 后抛 `FlowConfigError`；`freeze()` 冻结 Stage 与 `hooks`。
- `FunctionStage` 与 `@stage` 增加 `hooks` 参数；`@job` 增加 `hooks` 参数。
- 绑定后的 Job 仍是 `Job`；`ParallelGroup` 重建为绑定后的成员。

**`context.py`**

- `Context` 增加 `job: str | None = None`、`job_attempt: int = 0`。

## Batch 2 — 校验与冻结（`flow.py`）

- `Flow` 增加 `hooks` 参数与属性；构建时校验类型并冻结 `Hooks`。
- `_validate_stage` 增加：`hooks` 必须是 `Hooks`；每个 Job / 钩子可调用对象的签名必须能接受
  `ctx`（`on_error` 还能接受 `error`），否则 `FlowConfigError`；`classmethod` 明确报错。
- 校验通过后 `item.freeze()`：Stage 属性只读，`stage.hooks` / 各 Job 的 `hooks` 冻结。
- Flow 级 `hooks` 在构造结束时冻结。

## Batch 3 — 引擎钩子（`engine.py`）

- 新增 `_run_hook(hooks, kind, *args)`：无钩子直接返回；同步调用；返回 awaitable 时走异步通道；
  异常默认 `logger.exception` 隔离，`strict=True` 重抛。
- **Job**：`on_start` 在 `job_started` 之后、调用前；`on_end` 在合并、落盘、`job_finished` 之后；
  `on_error` 在 `job_retry_scheduled` / `job_failed`（含中断与契约）之后。`Context.job` /
  `job_attempt` 按次填写。`on_start` 的 strict 失败走该 Job 正常失败路径，但该次不再触发 `on_error` 钩子。
- **Stage**：每次尝试构造 Stage 级 `Context`（`job=None`）；`on_start` 在 `stage_started` 之后、
  Job 计划之前；`on_end` 在 `stage_succeeded` 之后；`on_error` 在 `stage_failed` / `stage_skipped`
  （skip 的原始失败）与中断持久化之后。
- **Flow**：`run` / `resume` 会话开始后触发 `on_start(RunSnapshot)`；`_finalize` 落盘与事件后，
  `succeeded` / `cancelled` → `on_end`，`failed` → `on_error(snapshot, snapshot.error)`；
  `paused` 不触发终止钩子。
- 钩子异常不进入钩子调用；`strict=True` 的重抛按所在层既有路径处理。

## Batch 4 — 导出与版本

- `__init__.py` 导出 `Hooks`；`__version__ = "0.5.0"`。
- `docs/reference/index.md`、`install.md` 等版本引用同步。

## Batch 5 — 测试与文档

**测试（新增 `tests/test_hooks.py`）**

| 类别 | 覆盖点 |
|---|---|
| 定义 | `Hooks` 注册装饰器、重复登记、构造参数、`strict`、freeze 后登记、`classmethod` 拒绝 |
| 绑定 | 类内 `@job` 带 `self`、继承方法绑定、模块级函数不绑定、`staticmethod` 可用且 async 识别正确 |
| Job 钩子 | start/end/error 次数与顺序、重试每次成对、`required=False`、契约错误、`RunInterrupted` |
| Stage 钩子 | 每次尝试、skip 的 on_error、契约错误、暂停中断与恢复 |
| Flow 钩子 | run / resume 会话、成功、失败、取消、暂停不成对、错误为字符串 |
| 入参 | `ctx.job`、`ctx.job_attempt`、Stage 钩子为 None/0；Flow 钩子拿 `RunSnapshot` |
| 活对象 | 钩子拿到同一 `runtime` 对象；钩子改 `state` 不改变业务提交 |
| 异常 | 默认隔离、strict 传播、钩子异常不再触发钩子 |
| 冻结 | Flow 构建后改 Stage / 登记钩子抛错 |
| 校验 | 钩子签名不符、Job 签名不符、`classmethod` 报错 |
| async | `async def` 钩子执行 |

**文档**

- 新增指南章节：Stage 类内 Job 与 `self`、三层 `Hooks`、触发时点与映射表、活对象与只读约定。
- 更新 `stages.md`、`python-api.md`、`state-machine.md`（不新增事件）、`architecture.md`、
  `quickstart.md`、`index.md`、`README.md`、`migration-notes.md`（0.4→0.5）、`CHANGELOG.md`。
- `docs/design/decisions.md` 增加 D26，记录本基线。

---

## 已接受代价

- 钩子是生命周期回调，不是状态写入通道；写 `state` 的时点效应由用户负责。
- Stage 构建后冻结：运行期改配置需重新构建 Flow。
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
