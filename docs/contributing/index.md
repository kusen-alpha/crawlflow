# 贡献概览

crawlflow 的目标是保持小的核心与清晰的边界。提交改动前，请先确认它属于框架能力，而不是某个具体业务的实现。

## 开发环境

```bash
cd crawlflow
python -m venv .venv
./.venv/Scripts/python.exe -m pip install -e ".[dev]"
```

要求 Python >= 3.10。核心包不引入第三方运行时依赖；`dev` extra 包含 pytest、pytest-cov、httpx、fastapi、gevent、ruff 与 mypy。

## 常用命令

```bash
./.venv/Scripts/python.exe -m pytest -q
./.venv/Scripts/python.exe -m pytest tests/test_engine.py -q
./.venv/Scripts/python.exe -m ruff check .
./.venv/Scripts/python.exe -m mypy src
./.venv/Scripts/python.exe -m pytest -q --cov=crawlflow --cov-report=term
./.venv/Scripts/python.exe -m mkdocs serve -a 127.0.0.1:8001
```

## 代码约定

- 目标 Python 3.10，行宽 100；ruff 规则 `E/F/I/UP/B/SIM`，mypy 对 `src` 开启 strict；
- 内核不新增第三方依赖；框架适配器只在函数内延迟导入；
- 公开 API 从 `crawlflow/__init__.py` 导出，并同步 `docs/reference/`；
- Stage 内不直接操作存储，所有状态变更通过快照与事件契约；
- 新增错误类型继承 `CrawlflowError`；控制面语义错误继承 `ControlError` 并携带 `status_code`；
- 存储实现必须返回深拷贝或新对象，测试同时覆盖内存与 SQLite 后端。

## 改动范围

| 改动 | 需要同步 |
| --- | --- |
| 新公开类/函数 | `crawlflow/__init__.py`、`docs/reference/` |
| 新事件类型 | `EventType`、事件目录、引擎测试 |
| 新存储后端 | `StateStore` 协议、跨后端参数化测试 |
| 协调策略变化 | `tests/test_coordinator.py`、`docs/guides/stages.md` |
| 子 Run 语义 | `tests/test_sub_runs.py`、`docs/design/architecture.md` |
| 控制面行为 | `ControlPlane`、FastAPI 适配器测试、错误映射表 |
| 引擎执行语义 | 引擎测试（DAG/重试/超时/续跑/暂停）、`docs/design/` |
| 文档行为描述 | 对应指南页与 `docs/reference/` |

## 文档

文档使用 MkDocs Material，结构仿照 purser 与 pcrawl：

```bash
./.venv/Scripts/python.exe -m pip install -e ".[docs]"
./.venv/Scripts/python.exe -m mkdocs build --strict
```

- 内部链接使用相对路径（`../guides/...`）；
- 示例必须对应现有 API，不展示不存在的参数；
- 事件与状态字段以 `docs/reference/state-machine.md` 为准；
- 设计决策变化时更新 `docs/design/decisions.md`，而不是只改指南。

## 提交前检查

- [ ] `pytest` 通过；
- [ ] `ruff check .` 通过；
- [ ] `mypy src` 通过；
- [ ] `mkdocs build --strict` 通过；
- [ ] 新增行为有测试，或明确说明未验证部分。
