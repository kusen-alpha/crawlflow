"""crawlflow 内置控制台示例。

先在项目根目录安装依赖：

    pip install -e ".[fastapi]" uvicorn

启动服务：

    python examples/console_demo.py
    python examples/console_demo.py --port 8010   # 端口被占用时换端口

然后浏览器打开 http://127.0.0.1:8000/ui 操作。

示例包含三个 Flow：

- demo：入口 collect（fetch + 并行 parse_a / parse_b）→ 并行 normalize / enrich → summary；
  state 可传 {"delay": 秒数} 调整每步耗时（默认 1 秒，传 0.2 可快速跑完，传 3 便于观察暂停/取消）。
- approval：render → review（ctx.wait("approve") 挂起等待信号）→ publish；
  在运行详情等待信号区发送信号名 approve 即可继续。
- flaky：draft → verify（缺少 state["fix"] 时失败）→ archive；
  在运行详情“注入 state”填入 {"fix": true}，再在失败 Stage 点击重试即可成功。
"""

from __future__ import annotations

import argparse
import time
from typing import Any

import uvicorn
from fastapi import FastAPI

from crawlflow import App, Context, Flow, InMemoryStateStore, Stage, job, parallel

State = dict[str, Any]


def _sleep(ctx: Context[State], default: float = 1.0) -> None:
    raw = ctx.state.get("delay", default)
    seconds = float(raw) if isinstance(raw, (int, float)) else default
    time.sleep(max(0.0, seconds))
    ctx.checkpoint()


# --------------------------------------------------------------------- demo


class Normalize(Stage[State]):
    """并行分支之一：规范化采集结果。"""

    name = "normalize"

    @job(name="normalize")
    def normalize(self, ctx: Context[State]) -> None:
        """标记 state['normalized']。"""
        _sleep(ctx, 1.2)
        ctx.state["normalized"] = True

    jobs = (normalize,)


class Enrich(Stage[State]):
    """并行分支之一：补全业务字段。"""

    name = "enrich"

    @job(name="enrich")
    def enrich(self, ctx: Context[State]) -> None:
        """标记 state['enriched']。"""
        _sleep(ctx, 1.2)
        ctx.state["enriched"] = True

    jobs = (enrich,)


class Summary(Stage[State]):
    """汇总前序 Stage 的产出。"""

    name = "summary"

    @job(name="summary")
    def summary(self, ctx: Context[State]) -> None:
        """标记 state['done']。"""
        _sleep(ctx, 0.8)
        ctx.state["done"] = True

    jobs = (summary,)


class Collect(Stage[State]):
    """入口 Stage：抓取原始数据，并并行解析两个分片。"""

    name = "collect"
    next_stages = (parallel(Normalize, Enrich, max_workers=2), Summary)

    @job(name="fetch")
    def fetch(self, ctx: Context[State]) -> None:
        """抓取初始数据，并发出自定义进度事件。"""
        _sleep(ctx)
        ctx.state["fetched"] = True
        ctx.emit("demo.progress", {"stage": "collect", "step": "fetch"})

    @job(name="parse_a")
    def parse_a(self, ctx: Context[State]) -> None:
        """解析第一个分片。"""
        _sleep(ctx, 0.8)
        ctx.state["parsed_a"] = True

    @job(name="parse_b")
    def parse_b(self, ctx: Context[State]) -> None:
        """解析第二个分片。"""
        _sleep(ctx, 0.8)
        ctx.state["parsed_b"] = True

    jobs = (fetch, parallel(parse_a, parse_b, max_workers=2))


demo_flow = Flow(name="demo", entry=Collect)


# ----------------------------------------------------------------- approval


class Publish(Stage[State]):
    """发布审批结果。"""

    name = "publish"

    @job(name="publish")
    def publish(self, ctx: Context[State]) -> None:
        """标记 state['published']。"""
        _sleep(ctx, 0.5)
        ctx.state["published"] = True

    jobs = (publish,)


class Review(Stage[State]):
    """等待人工审批信号后再继续。"""

    name = "review"
    next_stages = (Publish,)

    @job(name="wait_approval")
    def wait_approval(self, ctx: Context[State]) -> None:
        """等待 approve 信号并写入 state['approval']。"""
        payload = ctx.wait("approve", timeout=600)
        ctx.state["approval"] = payload

    jobs = (wait_approval,)


class Prepare(Stage[State]):
    """渲染待审批内容。"""

    name = "prepare"
    next_stages = (Review,)

    @job(name="render")
    def render(self, ctx: Context[State]) -> None:
        """标记 state['rendered']。"""
        _sleep(ctx, 0.5)
        ctx.state["rendered"] = True

    jobs = (render,)


approval_flow = Flow(name="approval", entry=Prepare)


# -------------------------------------------------------------------- flaky


class Archive(Stage[State]):
    """归档已校验的结果。"""

    name = "archive"

    @job(name="finish")
    def finish(self, ctx: Context[State]) -> None:
        """标记 state['finished']。"""
        _sleep(ctx, 0.5)
        ctx.state["finished"] = True

    jobs = (finish,)


class Verify(Stage[State]):
    """校验结果；缺少 fix 标记时失败。"""

    name = "verify"
    next_stages = (Archive,)

    @job(name="validate")
    def validate(self, ctx: Context[State]) -> None:
        """校验 state['fix']，通过后标记 validated。"""
        _sleep(ctx, 0.5)
        if not ctx.state.get("fix"):
            raise RuntimeError('缺少 fix 标记：请先在 state 注入 {"fix": true} 再重试')
        ctx.state["validated"] = True

    jobs = (validate,)


class Draft(Stage[State]):
    """生成草稿。"""

    name = "draft"
    next_stages = (Verify,)

    @job(name="work")
    def work(self, ctx: Context[State]) -> None:
        """标记 state['worked']。"""
        _sleep(ctx, 0.5)
        ctx.state["worked"] = True

    jobs = (work,)


flaky_flow = Flow(name="flaky", entry=Draft)


def build_app() -> App:
    return App(
        store=InMemoryStateStore(),
        flows=[demo_flow, approval_flow, flaky_flow],
        workers=4,
        poll_interval=0.05,
        ui=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="crawlflow 内置控制台示例")
    parser.add_argument("--host", default="127.0.0.1", help="监听地址（默认 127.0.0.1）")
    parser.add_argument("--port", type=int, default=8000, help="监听端口（默认 8000）")
    args = parser.parse_args()

    crawl = build_app()
    crawl.open()
    api = FastAPI(title="crawlflow 控制台示例")
    api.include_router(crawl.api_router(prefix="/api/v1", ui=True))
    print(f"crawlflow 控制台: http://{args.host}:{args.port}/ui")
    print(f"标准 REST API: http://{args.host}:{args.port}/api/v1")
    print("可用 Flow: demo / approval / flaky")
    try:
        uvicorn.run(api, host=args.host, port=args.port, log_level="warning")
    finally:
        crawl.close()


if __name__ == "__main__":
    main()
