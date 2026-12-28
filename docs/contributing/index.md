# 贡献

crawlflow 的目标是保持小的核心与清晰的边界。提交改动前，请先确认它属于框架能力，而不是某个具体业务的实现。

## 开发环境

```bash
cd crawlflow
python -m venv .venv
./.venv/Scripts/python.exe -m pip install -e ".[dev,docs]"
```

要求 Python >= 3.10。核心包不引入第三方运行时依赖；`dev` extra 包含 pytest、pytest-cov、httpx、
fastapi、mypy 与 ruff；`docs` extra 包含 mkdocs-material。

## 常用命令

```bash
./.venv/Scripts/python.exe -m pytest -q
./.venv/Scripts/python.exe -m pytest tests/test_flow.py -q
./.venv/Scripts/python.exe -m pytest tests/test_acceptance.py -q
./.venv/Scripts/python.exe -m ruff check src tests
./.venv/Scripts/python.exe -m mypy src
./.venv/Scripts/python.exe -m pytest -q --cov=crawlflow --cov-report=term --cov-fail-under=100
./.venv/Scripts/python.exe -m mkdocs serve -a 127.0.0.1:8001
```

## 代码约定

- 目标 Python 3.10，行宽 100；ruff 规则 `E/F/I/UP/B/SIM`，mypy 对 `src` 开启 strict；
- 内核不新增第三方依赖；框架适配器只在函数内延迟导入；
- 公开 API 从 `crawlflow/__init__.py` 导出，并同步 `docs/reference/`；
- Stage 内不直接操作存储，所有状态变更通过快照与事件契约；
- 失败与重试边界在 Job：Stage 只表达有序 Job 计划，不要把 `retry`/`timeout`/`on_error` 重新加回 Stage；
- Flow 是由入口 + `next_stages` 值计划组成的 Stage 树（元组串行、`parallel(...)` 组并行），不引入 DAG、
  条件分支、环回或子 Run 等新调度概念；
- 新增错误类型继承 `CrawlflowError`；控制面语义错误继承 `ControlError` 并携带 `status_code`；
- 存储实现必须返回深拷贝或新对象，测试同时覆盖内存与 SQLite 后端；
- 资源作用域清理顺序、关闭语义与租约协议变更必须同步 `docs/guides/resources.md`、`docs/guides/state-stores.md` 与 `docs/reference/`；
  `App.close` 的释放顺序与 `add_maintenance` 行为变更需同步指南与参考页。

## 改动范围

| 改动 | 需要同步 |
| --- | --- |
| 新公开类/函数 | `crawlflow/__init__.py`、`docs/reference/` |
| 新事件类型 | `EventType`、事件目录、引擎测试 |
| Job 计划/失败语义变化 | `tests/test_flow.py`、`test_jobs.py`、`test_failure_semantics.py`、`docs/design/` |
| 新存储后端 | `StateStore` 协议（含资源租约方法）、跨后端参数化测试（`test_stores.py`、`test_state_store_06.py`、`test_resources.py`） |
| 资源作用域 / `ResourceRef` / resolver / 租约 | `resources.py`、`tests/test_resources.py`、`tests/test_cleanup.py`、`docs/guides/resources.md`、`docs/reference/` |
| `App` 生命周期 / 维护任务 | `tests/test_app.py`、`tests/test_resources.py`、`docs/guides/resources.md`、`docs/guides/deployment.md`、`docs/reference/python-api.md` |
| 协调策略变化 | `tests/test_coordinator.py`、`docs/guides/concurrency.md` |
| 进程后端语义 | `tests/test_process_backend.py`、`test_cross_process.py`、`docs/design/architecture.md` |
| 控制面行为 | `ControlPlane`、标准 REST API 测试（`test_rest_api.py` / `test_rest_store.py`）、错误映射表、控制台测试 |
| 引擎执行语义 | 引擎测试（Stage 计划调度/Job 重试/超时/续跑/暂停/wait/进程）、`docs/design/` |
| 文档行为描述 | 对应指南页与 `docs/reference/` |

## 文档

文档使用 MkDocs Material，结构仿照 purser 与 pcrawl：

```bash
./.venv/Scripts/python.exe -m pip install -e ".[docs]"
./.venv/Scripts/python.exe -m mkdocs build --strict
```

- 内部链接使用相对路径（`../guides/...`）；
- 示例必须对应现有 API，不展示不存在的参数；
- 新增指南页需同步 `mkdocs.yml` 导航、`docs/guides/index.md` 与首页文档地图；
- 事件与状态字段以 `docs/reference/state-machine.md` 为准；
- 设计决策变化时更新 `docs/design/decisions.md`，而不是只改指南。

## 提交前检查

- [ ] `pytest` 通过（覆盖率门禁 100% 语句与分支）；
- [ ] `ruff check src tests` 通过；
- [ ] `mypy src` 通过；
- [ ] `mkdocs build --strict` 通过；
- [ ] 新增行为有测试，或明确说明未验证部分。
