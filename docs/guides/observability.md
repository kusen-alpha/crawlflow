# 可观测性

本页说明如何观察 crawlflow 的执行过程：自定义事件与 `EventHooks` 订阅、日志上下文传播，以及控制面与内置
控制台的观测入口。事件的完整目录与字段见 [状态机与事件](../reference/state-machine.md)，HTTP 端点与交互见
[控制面与重试](control-plane.md)。

> 示例中的 `invoice_id`、`billing` logger 等为业务占位示例。

## 自定义事件与日志上下文

```python
import logging

@job(name="upload")
def upload(ctx):
    ctx.emit("invoice.uploaded", {"invoice_id": ctx.state["id"]})
    logging.getLogger("billing").info("uploaded")     # 挂 LogContextFilter 后带 crawlflow_* 字段
```

- `ctx.emit(name, data=None)`：`name` 匹配 `[A-Za-z0-9_.-]+`，`data` 必须是映射且可被 state codec 序列化，
  否则分别抛 `ValueError` / `TypeError` / `StateSerializationError`；追加 `custom` 事件，
  `data={"name": name, "payload": dict(data or {})}`。
- `EventHooks.subscribe(name, listener)` / `unsubscribe` 同时匹配内置事件类型名（如 `"job_failed"`）与自定义
  事件名；`strict` 语义不变（默认隔离监听器异常，`strict=True` 时传播首个监听器失败）。`App(..., on_event=...)`
  可挂全局事件监听器。
- 事件数据约定：Job 事件的 `data` 带 `job`、`attempt` 与 `on_error`（`"abort"` / `"skip"`）；
  `stage_started` / `stage_succeeded` 带 `{"visit": visit}`；`stage_failed` 的 `data` 只有
  `{"error": str}`。完整事件目录见[状态机与事件](../reference/state-machine.md)。
- `crawlflow.log_context` 用 `ContextVar` 保存 `run_id`、`stage`、`job`、`attempt`，在线程池、并行组线程、Job、async
  async 任务与 process 子进程入口显式复制：

```python
from crawlflow.log_context import LogContextFilter, current_log_context

handler = logging.StreamHandler()
handler.setFormatter(logging.Formatter("%(crawlflow_run_id)s %(crawlflow_stage)s %(message)s"))
handler.addFilter(LogContextFilter())
logging.getLogger().addHandler(handler)

# 或：App(..., log_context=True) 为 root logger 所有 handler 安装一次 Filter
assert current_log_context()["run_id"] == "r1"
```

`LogContextFilter` 为每条日志写入 `crawlflow_run_id` / `crawlflow_stage` / `crawlflow_job` /
`crawlflow_attempt`（不在上下文中时为 `None`）。


## 控制面与可观测性

所有 Stage 都出现在快照与控制面中，没有可见性过滤。控制面把查询与干预抽象为 `ControlPlane`，并通过
`App.api_router` 暴露 FastAPI 标准 REST API，真正的推进仍由引擎与 worker 完成：

- `ControlPlane` 方法：`runs_page(...)`、`run(run_id=)`、`stages(run_id=)`、`events_page(...)`、
  `events_feed(...)`、`commands_page(...)`、`delete(...)`、`retry(run_id=, stage=, mode=)`、`pause(run_id=)`、
  `resume(run_id=)`、`cancel(run_id=)`、`signal_receipt(run_id=, name=, payload=)`、
  `inject(run_id=, state=, expected_version=)`、`expire_wait`。
- `App.api_router(prefix="/api/v1", auth=None, ui=None, ui_prefix="/ui")` 暴露版本化 REST API（`/health`、
  `/flows`、`/flows/{flow}`、`/runs` 及其 stages/events/commands/signals/流式子路径、`/events`）与可选单文件
  控制台 `GET /ui`（需 `App(ui=True)` 或 `api_router(ui=True)` 显式开启；`ui_prefix=None` 可关闭）。控制台提供
  运行/流程/运行图三页签、启动表单、状态注入、Stage/Job 两级 SVG 运行图与可选轮询周期，详见
  [控制面与重试](control-plane.md#内置控制台ui)。
- `retry` 只接受 `failed` 的 Stage 且只重置该 Stage 自身；`mode` 为 `unfinished`（默认）或 `all`；
  详见[Job 级续跑](stages.md#job-级续跑)与[控制面与重试](control-plane.md#重试规则)。
- 事件按游标拉取（`after_seq` + `limit`），`EventHooks` 支持进程内订阅与 `strict`，`ctx.emit` 追加自定义
  事件，`log_context` 把上下文字段传播到线程、async 与子进程。
- 控制面不带鉴权，可以改写运行状态与注入任意 `state`；部署时置于反向代理/网关鉴权之后并只绑定回环地址，
  详见[部署与安全](deployment.md)。
- FastAPI 适配器是可选 extra（`pip install crawlflow[fastapi]`），核心执行零运行时依赖；未安装时
  `App.api_router()` 会抛带安装提示的 `RuntimeError`。

字段级签名见[Python API](../reference/python-api.md)，错误类型见[错误处理](../reference/errors.md)，事件与
状态枚举见[状态机与事件](../reference/state-machine.md)。
