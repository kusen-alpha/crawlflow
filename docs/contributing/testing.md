# 测试与工程规范

## 测试布局

| 文件 | 覆盖范围 |
| --- | --- |
| `tests/conftest.py` | `store` 参数化夹具（内存/SQLite） |
| `tests/helpers.py` | 流程构造、轮询等共用工具 |
| `tests/test_engine.py` | 顺序执行、重试退避、abort/skip、超时、同步异步混排、续跑 |
| `tests/test_flow.py` | Flow/Stage 定义校验、`next_stages` 前向边解析、`entry`/unused、`next_limit` 合成的组策略 |
| `tests/test_dag.py` | 并行分支、环检测、并行 Stage 共享 state、环回重置、`next_limit` 并发上限、unused 不执行 |
| `tests/test_failure_semantics.py` | 失败下游保持 `pending`、兄弟分支跑完、`on_error=skip` |
| `tests/test_branches.py` | 返回 Stage 名的环回与未知目标 `ContractError` |
| `tests/test_context.py` | 双区 Context、`acquire` 单次构建、必需键错误 |
| `tests/test_stores.py` | 两后端的快照、CAS、事件、指令、保留策略、跨实例一致性 |
| `tests/test_commands.py` | worker 续跑、失败结果回写、租约续约、轮询与停止 |
| `tests/test_sub_runs.py` | `spawn`/`join`、子 Run 失败是数据、父暂停级联、join 超时与执行器容量守卫 |
| `tests/test_run_lease.py` | 运行租约认领/到期/续约/释放、引擎拒绝重复驱动、控制面 409、`App` 只回收无主运行 |
| `tests/test_coordinator.py` | 最小间隔、并发上限、互斥、`abort` 提前返回 |
| `tests/test_pause.py` | 暂停/恢复、`checkpoint` 中断、Stage 回 `pending` |
| `tests/test_inject.py` | 状态注入、`expected_version` 冲突、已成功拒绝 |
| `tests/test_control_core.py` | 控制面载荷、retry 校验、可见性过滤、参数边界 |
| `tests/test_control_intervention.py` | pause/resume/cancel/retry 状态转移与事件 |
| `tests/test_control_fastapi.py` | FastAPI 适配器的端点与状态码 |
| `tests/test_app.py` | `App` 装配、worker、`start`/`resume`、崩溃恢复重排 |
| `tests/test_registry.py` | 多 Flow 注册、引擎缓存、未知 Flow |
| `tests/test_hooks.py` | `EventHooks` 监听器、默认隔离与 `strict=True` 传播 |
| `tests/test_lifecycle_hooks.py` | 类体内 `self` 绑定、每个实例独立副本、`Hooks` 多监听器/运行期增删、Flow/Stage/Job 执行链与事件顺序、`on_error` 终态一次与状态提交、Flow 钩子语义、异步钩子 |
| `tests/test_acceptance.py` | 端到端模拟：DAG 并行 + 子 Run + 限速 + 暂停/注入/恢复 + 游标 |
| `tests/test_gevent_embedding.py` | 子进程 monkey-patch gevent 后运行混合流程 |
| `tests/test_cross_process.py` | 两个子进程共享 SQLite：失败 → 指令 → 续跑成功 |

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

`tests/test_acceptance.py` 构造两条 Flow：一条限速采集的 leaf flow，一条含并行分支、扇出、合流的
pipeline flow。测试用 `threading.Event` 作为闸门，在确定的时点暂停、注入条目、再恢复，断言：

- 两条并行分支确实重叠执行；
- 每个条目对应一个子 Run，且全部 `succeeded`；
- 采集调用间隔不小于 `min_interval`；
- 事件序列包含暂停、注入、恢复、子 Run 开始/完成、运行成功；
- 事件游标只返回更大的 `seq`。

这条测试是 0.3 的验收标准，改动调度/暂停/子 Run/协调语义时先跑它。

## 子进程测试

两类行为必须在独立解释器中验证：

- **gevent**：`tests/test_gevent_embedding.py` 在子进程里于导入 crawlflow 前执行 `gevent.monkey.patch_all()`，验证流程输出 `GEVENT-OK`；
- **跨进程**：`tests/test_cross_process.py` 以 `run`/`worker` 两种模式操作同一 SQLite 文件，校验事件 `seq` 连续、指令结果与最终状态。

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

## 质量门禁

CI 在 Python 3.10 与 3.12 上执行：

1. `ruff check .`
2. `mypy src`
3. `pytest -q --cov=crawlflow --cov-report=term --cov-fail-under=100`
4. `mkdocs build --strict`（独立 docs job）
