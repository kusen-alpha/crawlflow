# 控制面与重试

控制面把运行的查询与干预抽象为框架无关的 `ControlPlane`，并附一个 FastAPI Router 薄适配。它只读快照、写快照或指令，不直接执行流程；真正的推进由引擎与宿主 worker 完成。

## HTTP 端点

以默认前缀 `/runs` 为例：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/runs` | 运行摘要列表；参数 `status`、`limit`（1-1000） |
| GET | `/runs/{run_id}` | 运行详情：摘要 + `state` + 各 Stage 快照（含每个 Job 摘要）+ `version` |
| GET | `/runs/{run_id}/stages` | Stage 列表（含每个 Job 摘要） |
| GET | `/runs/{run_id}/children` | 直接子 Run 摘要 |
| GET | `/runs/{run_id}/events` | 事件时间线；参数 `after_seq`、`limit`（默认 500） |
| POST | `/runs/{run_id}/stages/{stage}/retry?mode=` | 重置失败/跳过 Stage 及其下游并重新入队（202）；`mode=unfinished`（默认）跳过已成功 Job，`mode=all` 整段重跑 |
| POST | `/runs/{run_id}/pause` | 暂停运行中的 Run（202） |
| POST | `/runs/{run_id}/resume` | 恢复暂停/取消的 Run（202） |
| POST | `/runs/{run_id}/cancel` | 取消运行（202） |
| PATCH | `/runs/{run_id}/state` | 注入 `state`，可带 `expected_version` |

`App.router()` 额外提供 `GET /flows` 与 `POST /runs`（`{flow, run_id?, state?}`，202）。

错误映射：

| 状态码 | 场景 |
| --- | --- |
| 400 | 参数非法（未知状态、`limit` 越界、未知 `mode`、空的注入对象、注入 `state` 不可序列化） |
| 404 | 运行不存在；Stage 不存在；Stage 未暴露；Flow 未注册（`POST /runs`） |
| 409 | 当前状态不允许该操作；`expected_version` 不符；`run_id` 重复；注入到已成功运行；该 Run 仍被其他驱动者持有（租约有效） |

异常类型与触发条件见[错误处理](../reference/errors.md)。

完整调用示例（假设 `App.router(prefix="/runs")` 已挂载在 `127.0.0.1:8000`）：

```bash
BASE=http://127.0.0.1:8000/runs

# 提交运行（App.router 额外提供 POST /runs 与 GET /flows）
curl -sS -X POST "$BASE" -H 'content-type: application/json' -d '{"flow": "demo", "run_id": "task-1", "state": {"url": "https://example.com"}}'

# 查询快照与增量拉取事件
curl -sS "$BASE/task-1"
curl -sS "$BASE/task-1/events?after_seq=0&limit=100"

# 暂停 -> 注入 -> 恢复 -> 重试失败 Stage
curl -sS -X POST "$BASE/task-1/pause"
curl -sS -X PATCH "$BASE/task-1/state" -H 'content-type: application/json' -d '{"state": {"cookies": {"sid": "abc"}}, "expected_version": 3}'
curl -sS -X POST "$BASE/task-1/resume"
curl -sS -X POST "$BASE/task-1/stages/collect/retry?mode=unfinished"
```

## 状态转移一览

| 操作 | 允许的当前状态 | 结果 |
| --- | --- | --- |
| `pause` | `running` | `paused`（向子 Run 级联） |
| `resume` | `paused` / `cancelled`，且租约空闲 | `running` + 入队 START（向子 Run 级联）；租约被其他驱动者持有时 409 |
| `cancel` | `running` / `paused` | `cancelled`（终态，向子 Run 级联） |
| `retry` | Stage 为 `failed`/`skipped`，且租约空闲 | 重置该 Stage 及下游为 `pending`，运行置 `running`，入队 START；`mode="all"` 清空 Job 摘要；租约被其他驱动者持有时 409 |
| `inject` | 任意非 `succeeded` | 合并 `state`，追加 `state_injected` 事件；不可序列化 400 |

暂停/取消是**协作式**的：运行状态一经写入，引擎在下一个 Stage 边界或 `ctx.checkpoint()` 处停止；已在途、
未调用 `checkpoint()` 的 Stage 会跑完其当前尝试。

## 暂停与恢复

```python
control.pause(run_id="r1")     # running -> paused
# 注入需要的数据、修复外部条件
control.inject(run_id="r1", state={"items": [1, 2, 3]})
control.resume(run_id="r1")    # paused -> running，入队一条 START
```

- `resume` 只改运行状态并入队；worker 认领后调用的 `engine.resume` 会把仍为 `running` 的 Stage 记录重置为
  `pending`（暂停时被中断的 Stage），再继续调度。
- 中断的 Stage 从 `partial_state` 续跑：已成功 Job 不重跑，中断点（`ctx.checkpoint()`）之前写入的键保留。
- 恢复后引擎重建运行作用域，`ctx.acquire` 的资源在首次使用时重建。
- `pause` / `resume` / `cancel` 会级联到直属子 Run（递归），只作用于状态相同的子 Run。

## 取消

```bash
curl -sS -X POST http://127.0.0.1:8000/runs/task-1/cancel
```

```python
control.cancel(run_id="task-1")   # -> cancelled，追加 run_cancelled
```

- `cancel` 把运行 CAS 写为 `cancelled` 并追加 `run_cancelled`；这是终态，但可经 `resume` 重新启动。
- 在途 Stage 的半成品被丢弃，`resume` 时该 Stage 重新执行。
- 等待协调许可或 `ctx.join` 时，`abort` 谓词会感知取消并尽快返回。

## 重试规则

`retry` 的校验顺序：

1. Stage 在 `visible_stages` 内且属于该 Run；
2. 该 Run 没有被其他驱动者持有有效租约（否则 409）；
3. Stage 状态为 `failed` 或 `skipped`（`running`/`pending`/`succeeded` 返回 409）。

通过后：

- 重置该 Stage 及其**传递下游**为 `pending`，清掉各自的 `error`/`finished_at`；已成功 Job 的摘要与
  `partial_state` 保留，再次执行时跳过这些 Job；
- `mode="all"` 清空**被重试 Stage** 的 Job 摘要与工作副本，强制整段重跑；下游保留自己的续跑信息；
- 把运行置回 `running`、清空 `error`；
- 入队一条 `kind=start` 的指令（`stage` 记录为被重试的 Stage）并追加 `command_enqueued` 事件。

重试会重新触发 Stage / Job 生命周期钩子；钩子回调不落盘，也不改变 `mode` 的续跑语义（已成功 Job 是否跳过仍由
`mode` 与 Job 摘要决定）。

指令本身不触发执行——执行由宿主 worker 完成（`App` 自带 worker）。允许重置哪些下游由控制面的
`descendants` 回调决定：`App` 接入了注册表，能解析 Flow 的执行下游；裸 `ControlPlane` 未提供时只重置该
Stage 本身。

```mermaid
flowchart LR
    A[POST retry] --> B{可见且属于该 Run?}
    B -- 否 --> C[404]
    B -- 是 --> O{租约空闲?}
    O -- 否 --> X[409]
    O -- 是 --> D{Stage 失败或被跳过?}
    D -- 否 --> E[409]
    D -- 是 --> F[重置 Stage 及下游 + 置 running]
    F --> G[command_enqueued]
    G --> H[worker claim]
    H --> I[engine.resume]
```

## 状态注入

```python
control.inject(run_id="r1", state={"cookies": {...}}, expected_version=7)
```

- 可写任意键；值为 JSON（或所选 codec）可序列化的内容，不可序列化返回 400。
- `expected_version` 与当前快照版本不符时抛 `ConflictError`（HTTP 409）。
- 运行已 `succeeded` 时拒绝注入（409）。
- 每次注入追加一条 `state_injected` 事件，`data.keys` 为被写入键的排序列表。
- 注入写入的是**存储中的快照**；正在运行的 Stage 用的是它开始时的深拷贝，看不到中途注入。
  要让 Stage 读到新值，应注入后 `pause` → 注入 → `resume`（恢复时 Stage 以新快照重新开始）。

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

## 按 Stage 过滤暴露范围

`visible_stages` 只影响控制面可见性，不影响执行：

```python
control = ControlPlane(store=store, visible_stages={"collect", "upload"})
```

不在集合内的 Stage 不会出现在 `stages`/`run` 详情中，针对它的 `retry` 返回 404。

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

适配器是薄封装：参数校验与业务规则都在 `ControlPlane` 中，它只负责协议转换。未安装 FastAPI 时，`build_router` 抛出带安装提示的 `RuntimeError`。

## 安全提示

控制面**不带鉴权**，且 `PATCH /state`、`pause`、`cancel`、`retry` 都能改写运行状态。部署时必须
置于网关/内网鉴权之后、只绑定回环地址，并用 `visible_stages` 关闭不需要暴露的 Stage。详见[部署与安全](deployment.md)。

```python
import os

from fastapi import Depends, FastAPI, Header, HTTPException


def require_admin(token: str = Header(default="")) -> None:
    if token != os.environ["CRAWLFLOW_ADMIN_TOKEN"]:
        raise HTTPException(status_code=401, detail="unauthorized")


api = FastAPI(dependencies=[Depends(require_admin)])
api.include_router(service.router(prefix="/runs"))   # 所有 /runs 路由都先鉴权
```
