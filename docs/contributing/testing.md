# 测试与工程规范

## 测试布局

| 文件 | 覆盖范围 |
| --- | --- |
| `tests/conftest.py` | `store` 参数化夹具（内存/SQLite）与三 Stage `failing_flow` 夹具 |
| `tests/helpers.py` | `chain()` 串行 Flow 构造（`next_stages` 元组）、`make_snapshot()`、`wait_until()` 轮询等共用工具 |
| `tests/scripts/cross_process_worker.py` | 跨进程测试使用的子进程脚本（`run`/`worker` 两种模式操作同一 SQLite） |
| `tests/test_flow.py` | Flow 定义校验、`next_stages` 值计划解析、`describe()`、Stage 冻结、Job/Stage 定义期校验与 Flow 复核、`OnError`/`Backend` 归一化、`RetryPolicy` 校验、`as_stage` 仅接受 Stage 实例/子类 |
| `tests/test_stage_plan.py` | Stage 计划执行：`parallel(...)` 后继重叠与 join 后继续、`max_workers=1` 串行化、失败分支等待在飞兄弟并跳过后续、嵌套并行组深度优先展开、`describe()` 输出 `parallel[n]` |
| `tests/test_engine.py` | 串行成功与事件序列、Job 重试退避、abort/skip、Job 超时、同步异步混排、续跑时 runtime 惰性重建、resume 已完成/缺失运行、重复 run_id、取消与已取消运行恢复 |
| `tests/test_jobs.py` | Job 计划：串行顺序、`parallel` 组并发与 `max_workers` 上限、last-writer-wins、并行组失败收尾、`on_error=skip`、Job 重试/失败/超时、Job 级续跑、控制面 retry 模式、异步 Job、快照往返 |
| `tests/test_failure_semantics.py` | 失败后保留已完成 state、后续 Stage 保持 `pending`、Run 失败、`ControlPlane.retry` 只重跑失败 Stage |
| `tests/test_lifecycle_hooks.py` | 类体内 `self` 绑定、每实例独立副本、`Hooks` 多监听器/运行期增删、Flow/Stage/Job 执行链与事件顺序、`on_error` 终态一次与状态提交、Flow 钩子语义、异步钩子 |
| `tests/test_context.py` | 双区 Context、`require_state`/`require_runtime`、无 services 的拒绝、委托给引擎服务 |
| `tests/test_cleanup.py` | `acquire(dispose=)`/`on_cleanup` LIFO、清理失败不覆盖原错误、暂停/取消与终态作用域、`close_run_scope` |
| `tests/test_resources.py` | 资源租约双后端（认领/续租/释放/过期接管/校验）、`ResourceRef` 往返与校验、resolver 注册/身份校验/释放、`run`/`task`/`app` 作用域与清理失败事件、`ctx.resolve` 与租约续租/冲突/丢失、`App.close` 顺序/超时/重开、维护任务运行器、`EventHooks` 资源方法转发 |
| `tests/test_signals.py` | `ctx.wait`/`signal` 端到端、早到缓存、FIFO 与 reservation、至少一次重投、并行 Job 等待不同信号、超时、等待中取消、无槽位排队、本地信号源 |
| `tests/test_pause.py` | Stage 边界暂停/恢复、协作式 `checkpoint` 暂停与恢复 |
| `tests/test_inject.py` | 状态注入合并、`expected_version` 冲突、已成功拒绝、空/不可序列化拒绝、未知运行 |
| `tests/test_coordinator.py` | 最小间隔、并发上限、互斥、`abort` 提前返回、Flow/Stage 同 key 取更紧容量、取消释放许可、`wake_all` |
| `tests/test_scheduling.py` | 准入与优先级、labels 查询与 delay、非阻塞 Job 退避不占 worker、并行组延迟重试、单并发组延迟停止、标签上限、App 参数校验、`log_context` 安装、调度线程错误路径 |
| `tests/test_process_backend.py` | process 入口 Stage 与 process Job 组真实子进程执行、事件/清理/wait/信号、钩子与日志上下文、超时强杀、取消宽限、pause/resume、Job 重试与崩溃替换 worker、`max_tasks_per_child`、构建期校验、`_ChildFlow`/`_execute_request`/`ProcessPool` 路径（含子进程异常退出时 Run 作用域清理） |
| `tests/test_cross_process.py` | 两个子进程共享 SQLite：失败 → 指令 → 续跑成功，校验事件 `seq` 连续、指令结果与最终状态 |
| `tests/test_stores.py` | 两后端的快照、CAS、事件、指令生命周期、租约回收、保留策略、跨实例一致性、序列化校验、快速路径 |
| `tests/test_state_store_06.py` | 元数据/waits 往返、labels 过滤、指令 `due_at`/priority/去重、`try_admit_run`、信号邮箱、`EventHooks` 转发 |
| `tests/test_commands.py` | worker 续跑、失败结果回写、`run_worker` 单次/停止、续约、租约丢失丢弃结果、续约失败容错 |
| `tests/test_run_lease.py` | 运行租约认领/到期/续约/释放、正数校验、引擎拒绝重复驱动、控制面 409、`App` 只回收无主运行 |
| `tests/test_app.py` | `App` 装配与上下文管理、worker、`start`/`resume`、崩溃恢复重排、租约续约、事件监听 |
| `tests/test_registry.py` | 多 Flow 注册、引擎缓存、未知 Flow、关闭与借来的执行器 |
| `tests/test_control_core.py` | 控制面载荷、`retry` 仅失败 Stage、错误映射、参数边界、取消载荷 |
| `tests/test_control_intervention.py` | pause/resume/inject 状态转移与事件、非法暂停、CAS 冲突重试与放弃 |
| `tests/test_control_06.py` | labels/priority/waits 载荷、`retry` 调用 admit、signal 校验与唤醒、`expire_wait` 分支与时钟边界、快照冲突重试、取消清理作用域、REST 查询与启动字段 |
| `tests/test_rest_api.py` | 标准 REST API 契约与 OpenAPI、错误信封、筛选分页、ETag/`If-Match`、信号幂等、SSE、可选鉴权与控制台挂载 |
| `tests/test_rest_store.py` | REST 查询/游标/信号/删除的存储层分支、双后端语义一致性与竞态映射 |
| `tests/test_control_ui_browser.py` | 内置控制台（调用 `/api/v1`）的浏览器交互、视觉状态与响应式布局 |
| `tests/test_engine_06_paths.py` | 引擎/流程后端的边界路径：waiting 状态并发变化、process 入口 Stage 许可拒绝/中断/失败、Job 延迟退避保留最早 due、自建执行器关闭 |
| `tests/test_group_pools.py` | 组池与执行环境：`parallel` executor 默认/校验与直接构造组归一化、嵌套 process 拒绝、process 定义 pickle 校验、Job/Stage 组线程池与进程池容量、入口 process Stage、process 内线程组、`Engine.close()` 关闭缓存组池与组 worker 异常传播 |
| `tests/test_engine_coverage.py` | 覆盖率补充分支：构造校验、租约心跳结果、任务崩溃恢复、协调许可、过期 token/作用域替换、超时与异步拒绝、Job 删除 state 键等 |
| `tests/test_hooks.py` | `EventHooks` 监听器、默认隔离、`strict=True` 传播、委托全部 Store 操作 |
| `tests/test_observability.py` | `Context` 无/有 services 校验、自定义事件与订阅、序列化错误、`log_context` 线程传播、`LogContextFilter` 幂等安装 |
| `tests/test_acceptance.py` | 端到端模拟：0.7 Stage 计划 pipeline（含并行 Job 组、共享限速、暂停/注入/恢复、事件游标）与 0.6 能力链路（准入、wait/signal、process、清理、custom） |

已删除的旧测试文件（对应能力已移除）：`test_dag.py`、`test_sub_runs.py`、`test_branches.py`、
`test_gevent_embedding.py`、`test_control_fastapi.py`。

## 夹具约定

`store` 夹具按 `["memory", "sqlite"]` 参数化，SQLite 使用 `tmp_path` 下的独立文件：

```python
@pytest.fixture(params=["memory", "sqlite"])
def store(request, tmp_path):
    if request.param == "memory":
        return InMemoryStateStore()
    return SQLiteStateStore(str(tmp_path / "runs.db"))
```

新增存储行为时，优先写参数化测试，确保两个后端语义一致。

## 端到端验收

`tests/test_acceptance.py` 是 0.7 的验收标准，构造一条 Stage 计划 pipeline：

- `wait_gate`（可暂停的协作 Stage）→ `prepare`（`parallel(a, b)` + `max_workers=2` 并行 Job 组）→
  `grab_0` / `grab_1` / `grab_2`（共享 `Policy(key="grab", min_interval=...)` 限速的 Stage）→ `finish`。

测试用 `threading.Event` 作为闸门，在确定的时点暂停、注入工作列表、再恢复，断言：

- Stage 按 `next_stages` 计划顺序执行，两个并行 Job 确实重叠执行；
- 三个 `grab_*` 调用间隔不小于 `min_interval`（留 10% 余量）；
- 事件序列包含 `run_paused`、`state_injected`、`run_resumed`、`run_succeeded`；
- 事件游标（`after_seq`）只返回更大的 `seq`，存储与控制面结果一致。

同一文件还包含 `test_060_capabilities_end_to_end`：`wait` Stage + process Stage 组，覆盖
`max_active_runs`/`label_limits` 准入、`labels`/`priority`/`delay`、`ctx.wait` 与 signal 唤醒、process
清理回调、`ctx.emit` 自定义事件与 labels 查询。改动调度 / Job 计划 / 暂停 / 信号 / 协调 / process
语义时先跑它。

## 子进程测试

- **process 后端**：`tests/test_process_backend.py` 使用真实 spawn 子进程验证 process 入口 Stage 与 process Job 组的超时、
  取消宽限、崩溃、worker 回收与信号确认；同时直接调用 `_execute_request` 覆盖子进程侧执行函数。
- **跨进程**：`tests/test_cross_process.py` 以 `run`/`worker` 两种模式启动独立解释器操作同一 SQLite 文件，
  校验事件 `seq` 连续、指令结果与最终状态。

子进程使用 `sys.executable` 启动，失败时输出 stderr 便于定位。

## 覆盖率

门禁为 100%（语句与分支），CI 与本地都带 `--cov-fail-under=100`：

```bash
./.venv/Scripts/python.exe -m pytest -q --cov=crawlflow --cov-report=term --cov-fail-under=100
```

100% 是硬门槛：新增代码必须自带测试，不允许靠 `# pragma: no cover` 绕过（唯一的例外是 mypy
需要的不可达 `return` 路径）。确实不可达的分支应当删除代码，而不是补测试。

## 已知环境差异

- Windows 控制台默认代码页会把测试脚本的中文输出显示为乱码，不影响断言；测试内部不依赖终端编码。
- SQLite 文件位于 pytest 的 `tmp_path`，不留下跨运行状态。
- 不要在同一个 SQLite 文件上并发运行两个 pytest 进程；测试内的跨进程用例由脚本自身串行编排。
- `test_acceptance.py` 用真实时间间隔验证限速，机器负载极高时可能偶发；间隔断言已留 10% 余量。
- process 后端测试依赖 spawn 与可导入的顶层函数；测试辅助函数位于模块顶层以支持 pickle。

## 质量门禁

CI 在 Python 3.10 与 3.12 上执行：

1. `ruff check src tests`
2. `mypy src`（strict）
3. `pytest -q --cov=crawlflow --cov-report=term --cov-fail-under=100`
4. `mkdocs build --strict`（独立 docs job）
