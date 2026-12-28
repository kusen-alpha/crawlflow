# 安装

## 环境要求

- Python >= 3.10。
- 核心包仅依赖标准库；HTTP 控制面与内置控制台按需安装 FastAPI 适配器（`crawlflow[fastapi]`）。
- 断点续跑与跨进程使用需要可写的本地文件路径（SQLite 后端）。
- 进程执行后端使用 spawn 子进程（Windows 兼容），Stage / Job / 钩子等定义需是可导入的顶层定义。
- 不提供 gevent 自动适配：同步与 `async def` 可以混排，async 在调用线程的私有 asyncio 事件循环中执行。

## 安装

```bash
pip install -e ".[fastapi]"   # HTTP 控制面与内置控制台
pip install -e ".[dev]"       # 开发：pytest / ruff / mypy
```

需要自带 HTTP 服务器（例如 uvicorn）时自行安装，包内不声明运行时示例依赖。

未安装 FastAPI 时核心功能不受影响，只有控制面适配器在构建路由时会抛出带安装提示的
`RuntimeError`。

## 验证安装

```bash
python -c "import crawlflow; print(crawlflow.__version__)"   # 0.7.0
```

```python
from crawlflow import Flow, InMemoryStateStore, Stage, job


class Hello(Stage[dict]):
    name = "hello"

    @job(name="hello")
    def hello(self, ctx):
        ctx.state["message"] = "ok"

    jobs = (hello,)


flow = Flow(name="smoke", entry=Hello)
snapshot = flow.build(store=InMemoryStateStore()).run(run_id="smoke-1")
print(snapshot.status.value)   # succeeded
```

## 文档站

```bash
pip install -e ".[docs]"
mkdocs serve -a 127.0.0.1:8001
mkdocs build --strict
```

## 下一步

- [第一个流程](quickstart.md)
- 生产部署约束：[部署与安全](../guides/deployment.md)
