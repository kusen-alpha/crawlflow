# 控制面与重试

控制面把运行的查询与干预抽象为框架无关的 `ControlPlane`，并附一个 FastAPI Router 薄适配。它只读快照、写快照或指令，不直接执行流程；真正的推进由引擎与宿主 worker 完成。

`ControlPlane(store=, clock=, admit=, on_terminal=)` 不再接受按 Stage 过滤暴露范围的参数：0.7 中所有 Stage 都可见。

## HTTP 端点

以默认前缀 `/runs` 为例：

| 方法 | 路径 | 说明 | 提供者 |
| --- | --- | --- | --- |
| GET | `/runs` | 运行摘要列表；参数 `status`、可重复 `label=key:value`（全部精确匹配；格式非法 400）、`limit`（1-1000） | 控制面路由 |
| GET | `/runs/{run_id}` | 运行详情：摘要 + `state` + 各 Stage 快照（含每个 Job 摘要）+ `version` + `labels` + `priority` + `waits` | 控制面路由 |
| GET | `/runs/{run_id}/stages` | Stage 列表（含每个 Job 摘要） | 控制面路由 |
| GET | `/runs/{run_id}/events` | 事件时间线；参数 `after_seq`、`limit`（默认 500） | 控制面路由 |
| POST | `/runs/{run_id}/stages/{stage}/retry?mode=` | 重置失败 Stage 本身并重新入队（202）；只有 `failed` Stage 可重试；`mode=unfinished`（默认）保留已成功 Job 与 `partial_state`，`mode=all` 清空二者整段重跑 | 控制面路由 |
| POST | `/runs/{run_id}/pause` | 暂停运行中的 Run（202） | 控制面路由 |
| POST | `/runs/{run_id}/resume` | 恢复暂停/取消的 Run（202） | 控制面路由 |
| POST | `/runs/{run_id}/cancel` | 取消排队/运行/等待/暂停的 Run（202） | 控制面路由 |
| PATCH | `/runs/{run_id}/state` | 注入 `state`，可带 `expected_version`（200） | 控制面路由 |
| GET | `/flows` | 已注册 Flow 列表 | `App.router()` |
| POST | `/runs` | 创建并排队运行（body `{flow, run_id?, state?, labels?, priority?, delay?}`，202） | `App.router()` |
| POST | `/runs/{run_id}/signals/{name}` | 投递信号（body `{"payload": ...}`，202；终态 409；负载不可序列化 400） | `App.router()` |
| GET | `/ui` | 内置控制台（`ui_prefix` 可改路径，`None` 关闭） | `App.router()` |

`build_router(...)` 只包含“控制面路由”一列；`App.router()` 在其上增加 `GET /flows`、`POST /runs`、`POST /runs/{run_id}/signals/{name}` 与 `GET /ui`。
`RunSummaryPayload` 含 `run_id`/`flow_name`/`status`/`created_at`/`updated_at`/`error`/`labels`/`priority`；`RunDetailPayload` 还含 `state`/`version`/`stages`/`waits`；`retry` 返回 `CommandPayload`，`inject` 返回运行详情，其余干预返回运行摘要。

错误映射：

| 状态码 | 场景 |
| --- | --- |
| 400 | 参数非法（未知状态、`limit` 越界、未知 `mode`、空的注入对象、注入 `state`／signal 负载不可序列化、非法 `label` 格式、`priority`/`delay` 非法） |
| 404 | 运行不存在；Stage 不存在；Flow 未注册（`POST /runs`） |
| 409 | 当前状态不允许该操作；对终态 Run 发 signal；`expected_version` 不符；`run_id` 重复；注入到已成功运行；该 Run 仍被其他驱动者持有（租约有效）；`App` 未启动（`POST /runs`） |

异常类型与触发条件见[错误处理](../reference/errors.md)。

完整调用示例（假设 `App.router(prefix="/runs")` 已挂载在 `127.0.0.1:8000`）：

```bash
BASE=http://127.0.0.1:8000/runs

# 提交运行（App.router 额外提供 POST /runs 与 GET /flows）
curl -sS -X POST "$BASE" -H 'content-type: application/json' -d '{"flow": "demo", "run_id": "task-1", "state": {"url": "https://example.com"}, "labels": {"tenant": "tax"}, "priority": 5}'

# 按标签查询与延迟启动
curl -sS "$BASE?label=tenant:tax&label=kind:invoice"
curl -sS -X POST "$BASE" -H 'content-type: application/json' -d '{"flow": "demo", "run_id": "task-2", "delay": 30}'

# 查询快照与增量拉取事件
curl -sS "$BASE/task-1"
curl -sS "$BASE/task-1/events?after_seq=0&limit=100"

# 确认等待中的任务（signal 由 App.router 提供，可早到缓存）
curl -sS -X POST "$BASE/task-1/signals/approve" -H 'content-type: application/json' -d '{"payload": {"by": "ops"}}'

# 暂停 -> 注入 -> 恢复 -> 重试失败 Stage（只重置该 Stage 本身）
curl -sS -X POST "$BASE/task-1/pause"
curl -sS -X PATCH "$BASE/task-1/state" -H 'content-type: application/json' -d '{"state": {"cookies": {"sid": "abc"}}, "expected_version": 3}'
curl -sS -X POST "$BASE/task-1/resume"
curl -sS -X POST "$BASE/task-1/stages/collect/retry?mode=unfinished"
```

## 状态转移一览

Run 状态：`queued` / `running` / `waiting` / `paused` / `succeeded` / `failed` / `cancelled`。
Stage 状态：`pending` / `running` / `succeeded` / `failed`（`on_error="skip"` 的 Job 失败记录在 Job 摘要中，Stage 仍可成功）。

| 操作 | 允许的当前状态 | 结果 |
| --- | --- | --- |
| `pause` | `running` | `paused`（仅 Run 本身，无父子级联） |
| `resume` | `paused` / `cancelled`，且租约空闲 | `running` + 入队 START（仅 Run 本身），`run_resumed` 带 `reason="manual"`；租约被其他驱动者持有时 409 |
| `cancel` | `queued` / `running` / `waiting` / `paused` | `cancelled`（终态，仅 Run 本身；清理 Run 作用域） |
| `signal` | `queued` / `running` / `waiting` / `paused` | 写入邮箱并追加 `signal_received`；若 `waiting` 且存在同名等待则唤醒为 `running`（有准入槽位）或 `queued`（无槽位），`run_resumed` 带 `reason="signal"`；终态 409 |
| `retry` | Stage 为 `failed`，且租约空闲 | 只把该 Stage 重置为 `pending`；Run 置为 `queued`（有 `admit` 回调，例如 `App`）或 `running`（裸 `ControlPlane`）；入队 START；`mode="all"` 清空该 Stage 的 Job 摘要与 `partial_state`；租约被其他驱动者持有时 409 |
| `inject` | 任意非 `succeeded` | 合并 `state`，追加 `state_injected` 事件；空对象或不可序列化 400；`expected_version` 不符 409 |

`queued` 由 App 调度线程管理：按 `priority` 降序、`created_at` 升序准入；延迟启动、延迟退避重试与等待唤醒
共用该路径。`waiting` 释放 worker 与准入槽位；等待超时由调度线程调用 `expire_wait` 唤醒（`run_resumed` 的
`reason="timeout"`，追加 `wait_timeout`）。暂停/取消是**协作式**的：运行状态一经写入，引擎在下一个
Stage/Job 边界或 `ctx.checkpoint()` 处停止；已在途、未调用 `checkpoint()` 的 thread Job/Stage 会跑完其当前尝试；
process 后端通过 IPC 协作标志响应，取消超过 `cancel_grace` 后强杀。

## 暂停与恢复

```python
control.pause(run_id="r1")     # running -> paused
# 注入需要的数据、修复外部条件
control.inject(run_id="r1", state={"items": [1, 2, 3]})
control.resume(run_id="r1")    # paused -> running，入队一条 START
```

- `resume` 只改运行状态并入队；worker 认领后调用的 `engine.resume` 会把仍为 `running` 的 Stage 记录重置为
  `pending`（暂停时被中断的 Stage），再继续按 Flow 的 `next_stages` 计划调度后续 Stage。
- 中断的 Stage 从 `partial_state` 续跑：已成功 Job 不重跑，中断点（`ctx.checkpoint()`）之前写入的键保留。
- 恢复后 thread 后端的 Run 作用域（`ctx.acquire` 资源与清理回调）**保留**，不重建；只有进程崩溃后的新
  引擎才会按需重新 `acquire`。
- `App.resume(run_id=...)` 会先等待本进程内该 Run 的执行停止，再调用控制面 `resume`；对已成功的 Run 返回 409。
- 暂停、恢复、取消都只作用于目标 Run，不存在父子级联；所有 Stage 对控制面可见。

## 取消

```bash
curl -sS -X POST http://127.0.0.1:8000/runs/task-1/cancel
```

```python
control.cancel(run_id="task-1")   # -> cancelled，追加 run_cancelled
```

- `cancel` 把运行 CAS 写为 `cancelled` 并追加 `run_cancelled`；这是终态，但可经 `resume` 重新启动。
- 在途 Stage 回到 `pending` 并保留 `partial_state` 与既有 Job 摘要；`resume` 时未完成 Job 继续执行，已成功
  Job 不重跑（Job 级续跑默认行为）。
- 取消是终态：Run 作用域（thread `dispose` / `on_cleanup` 回调）在此时 LIFO 清理；清理失败只追加
  `cleanup_failed` 事件，不改变 `cancelled` 状态。
- 等待协调许可时，`abort` 谓词会感知取消并尽快返回。

## 标签、优先级与延迟

```python
control.runs(status="queued", labels={"tenant": "tax", "kind": "invoice"})
app.start(flow="demo", run_id="t1", labels={"tenant": "tax"}, priority=10, delay=30)
```

- `labels` 是创建后不可修改的扁平 `str -> str`；`runs(labels=...)` 全部精确匹配；非法类型抛 `ControlError`
  （HTTP 400）。`run_id` 仍兼作幂等键，重复创建维持 409，不新增独立幂等键。
- `priority` 越高越先准入；同优先级按 `created_at` 升序 FIFO。`delay > 0` 时 Run 初始为 `queued`，到期后
  由调度线程准入。`App(max_active_runs=..., label_limits={"tenant:tax": 2})` 只约束 `running` Run。
- 所有 Run 共用同一准入路径；需要并发吞吐时提交多个 Run，由 App worker 与执行器决定实际并发度。
- 空槽位出现（完成/失败/取消/进入 `waiting`）时调度线程按优先级提升 `queued` Run；准入判定与状态迁移由
  存储层原子完成，多 App 共享同一 SQLite 也成立。

## wait / signal

```python
# 运行在 waiting 时唤醒（无空闲准入槽位则转 queued）
control.signal(run_id="t1", name="approve", payload={"by": "ops"})
```

- `signal` 校验名称非空；终态 Run 抛 `ConflictError`（409）；负载不可序列化抛 `ControlError`（400）；
  Run 或邮箱存储错误映射为 404。
- 信号可早到缓存（`queued`/`running`/`paused` 也接受），进入持久化邮箱，同名 FIFO；等待超时由 App 调度线程
  调用 `expire_wait`；若存在同 `name` 待消费信号，信号优先于超时。
- 等待确认采用至少一次语义：Job 成功后才确认信号；失败或中断时未确认信号留在邮箱，下次执行可再次取得。

## 事件数据要点

- **Stage 事件**：`stage_started` 与 `stage_succeeded` 的 `data` 为 `{"visit": N}`；`stage_failed` 为
  `{"error": ...}`。
- **Job 事件**：`job_started` / `job_finished` 的 `data` 为 `{"job", "attempt", "on_error"}`；`job_failed`
  另带 `error`（中断时另带 `interrupted: true`）；`job_retry_scheduled` 另带 `error` 与 `backoff`。
  `on_error` 取值为 `"abort"` 或 `"skip"`。
- **Run 与干预事件**：`run_resumed` 的 `reason` 为 `manual` / `signal` / `timeout`；`signal_received` 带
  `name`/`signal_id`；`wait_timeout` 带 `name`；`state_injected` 带 `keys`；`cleanup_failed` 带
  `key`/`error`；`custom` 带 `name`/`payload`；`run_failed` 带 `error`。
- 事件数据不包含父子运行标识；事件按 `seq` 单调递增存储，可按 `after_seq` 游标增量拉取。

## 重试规则

`retry` 的校验顺序：

1. Run 与 Stage 存在且该 Stage 属于该 Run（否则 404；所有 Stage 都可见，没有可见范围过滤）；
2. 该 Run 没有被其他驱动者持有有效租约（否则 409）；
3. Stage 状态为 `failed`（`pending`/`running`/`succeeded` 返回 409）。

通过后：

- 只重置被重试的 Stage 本身为 `pending`，清掉它的 `error`/`finished_at`；此前已成功的 Stage 保持不变，
  后续 Stage 维持各自状态，不会被传递重置；
- `mode="unfinished"`（默认）保留该 Stage 已成功 Job 的摘要与 `partial_state`，未成功 Job 摘要重置为
  `pending`；再次执行时跳过已成功 Job，从 `partial_state` 续跑；
- `mode="all"` 清空**被重试 Stage** 的 Job 摘要与 `partial_state`，强制整段重跑；
- 把运行置为 `queued`（存在 `admit` 回调，例如 `App`）或 `running`（裸 `ControlPlane`），清空运行 `error`；
- 入队一条 `kind=start` 的指令（`stage` 记录为被重试的 Stage，`priority` 取该 Run 的 `priority`）并追加
  `command_enqueued` 事件；若配置了 `admit` 回调，随后调用它。

重试会重新触发该 Stage / Job 生命周期钩子；钩子回调不落盘，也不改变 `mode` 的续跑语义（已成功 Job 是否重跑
仍由 `mode` 与 Job 摘要决定）。

指令本身不触发执行——执行由宿主 worker 完成（`App` 自带 worker）。0.7 没有下游/子孙追踪：`retry` 只重置
被重试的失败 Stage 本身，随后由引擎按 Flow 的 `next_stages` 计划继续执行后续 Stage。

```mermaid
flowchart LR
    A[POST retry] --> B{Run 与 Stage 存在?}
    B -- 否 --> C[404]
    B -- 是 --> O{租约空闲?}
    O -- 否 --> X[409]
    O -- 是 --> D{Stage 状态为 failed?}
    D -- 否 --> E[409]
    D -- 是 --> F[重置该 Stage 为 pending + 置 queued/running]
    F --> G[command_enqueued]
    G --> H[worker claim]
    H --> I[engine.resume]
```

## 状态注入

```python
control.inject(run_id="r1", state={"cookies": {...}}, expected_version=7)
```

- `state` 必须是非空对象；值为 JSON（或所选 codec）可序列化的内容，不可序列化返回 400。
- `expected_version` 与当前快照版本不符时抛 `ConflictError`（HTTP 409）。
- 运行已 `succeeded` 时拒绝注入（409）。
- 每次注入追加一条 `state_injected` 事件，`data.keys` 为被写入键的排序列表。
- 注入写入的是**存储中的快照**；正在运行的 Stage 用的是本次执行的工作副本，看不到中途注入。
  要让 Stage 读到新值，应 `pause` → `inject` → `resume`：恢复时 Stage 从最新快照重建工作副本并叠加
  `partial_state`（已写入 `partial_state` 的键以续跑副本为准，其余键取注入后的快照）。

## worker

`crawlflow.worker` 提供三种用法：

```python
from crawlflow.worker import claim_and_run, execute_pending_command, run_worker

# 1. 认领一条指令，由回调决定如何执行
claim_and_run(store=store, worker_id="w1", runner=my_runner)

# 2. 认领一条指令并直接用引擎续跑（engine.resume(run_id=...)）
command = execute_pending_command(engine=engine, store=store, worker_id="w1")

# 3. 常驻轮询，until stop Event 生效或 once=True
run_worker(store=store, worker_id="w1", runner=my_runner, interval=1.0, stop=stop_event)
```

回调成功与否都会写回 `command_done` 事件，`result` 为 `"ok"` 或 `"failed: <异常类型>: <信息>"`；回调抛出的异常不会中断 worker。
`claim_command` 只认领 `due_at <= now` 且所属 Run 状态为 `running` 的 `pending` 指令；`queued` / `waiting`
Run 的指令不会被领取。`App` 的调度线程负责延迟启动、到期重试、等待超时与准入；指令去重只针对 `pending`
指令，因此延迟退避重试在当前指令 `claimed` 时仍能入队下一次执行。

## 对话控制台与可见范围

0.7 中所有 Stage 都出现在 `stages`/`run` 详情中，`retry` 只校验 Stage 是否存在与是否为 `failed`；控制面
没有按 Stage 过滤可见性的参数。需要限制对外暴露的查询/干预入口时，请在 HTTP 层裁减路由或置于网关鉴权
之后（见[部署与安全](deployment.md)）。

## 内置控制台（/ui）

`App.router()` 默认同时挂载一个单文件控制台页面：`GET /ui`。页面不依赖构建工具或外部资源，只调用
控制面 HTTP 接口：

- **运行列表**：按状态过滤，显示 flow、运行 ID、状态与错误摘要，2 秒自动刷新（可关闭）；
- **运行详情**：Stage/Job 状态、Stage 的 `visits` 元数据（“执行 N 次”）、Job 尝试次数、耗时与错误信息，
  `state` JSON 与最近 200 条事件时间线（新→旧）；
- **人工干预**：仅失败 Stage 显示重试按钮（可选 `unfinished` / `all`，默认 `unfinished`）、暂停/恢复/取消，
  以及等待中发送 signal；不显示已移除的运行层级概念。

```python
from fastapi import FastAPI

from crawlflow import App

service = App(store=store, flows=[flow])
api = FastAPI()
api.include_router(service.router(prefix="/runs"))   # 控制面 /runs + 控制台 /ui
```

- 页面按自身路径推导 API 根：去掉路径末尾的 `/ui` 再拼接 API 前缀。默认 `/ui` 因此请求 `/runs`；
  `service.router(prefix="/api/jobs")` 的控制台会请求 `/api/jobs`，宿主再挂一层路径前缀也无需改配置。
- `App.router(ui_prefix="/console")` 可改控制台路径；自定义路径时保持路径以 `/ui` 结尾可沿用上述推导，
  否则需按实际挂载路径确认 API 前缀。`ui_prefix=None` 关闭内置页面。
- 裸 `build_router` 用法可单独挂载控制台（注意裸 `build_router` 不含 `POST /runs`、signal、`/flows` 与 `/ui`）：

```python
from crawlflow.control.fastapi import build_router, build_ui_router

app.include_router(build_router(control=ControlPlane(store=store), prefix="/runs"))
app.include_router(build_ui_router(prefix="/ui", api_prefix="/runs"))
```

- 控制台只调用 HTTP API，规则与状态转移仍在 `ControlPlane`；它**不带鉴权**，安全边界与控制面相同。

## FastAPI 适配器

```python
from fastapi import FastAPI

from crawlflow import ControlPlane
from crawlflow.control.fastapi import build_router

app = FastAPI()
app.include_router(
    build_router(control=ControlPlane(store=store), prefix="/runs", tags=["crawlflow"])
)
```

适配器是薄封装：参数校验与业务规则都在 `ControlPlane` 中，它只负责协议转换。未安装 FastAPI 时，
`build_router`、`build_ui_router` 与 `App.router()` 抛出带安装提示的 `RuntimeError`。
`POST /runs/{id}/signals/{name}` 由 `App.router()`（`build_app_router`）提供，裸 `build_router` 只包含
查询与 pause/resume/cancel/retry/inject 路由。

## 安全提示

控制面**不带鉴权**，且 `PATCH /state`、`pause`、`cancel`、`retry` 都能改写运行状态，内置控制台
`/ui` 暴露同样的干预入口。0.7 中所有 Stage 都对控制面可见，没有按 Stage 收窄暴露范围的参数；部署时必须
置于网关/内网鉴权之后、只绑定回环地址，并通过裁减路由或 `ui_prefix=None` 关闭不需要暴露的入口。
详见[部署与安全](deployment.md)。

```python
import os

from fastapi import Depends, FastAPI, Header, HTTPException


def require_admin(token: str = Header(default="")) -> None:
    if token != os.environ["CRAWLFLOW_ADMIN_TOKEN"]:
        raise HTTPException(status_code=401, detail="unauthorized")


api = FastAPI(dependencies=[Depends(require_admin)])
api.include_router(service.router(prefix="/runs"))   # 所有 /runs 路由都先鉴权
```
