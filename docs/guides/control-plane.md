# 控制面与重试

控制面把运行的查询与干预抽象为框架无关的 `ControlPlane`，并通过 `App.api_router` 暴露 FastAPI 标准 REST 适配。它只读快照、写快照或指令，不直接执行流程；真正的推进由引擎与宿主 worker 完成。

`ControlPlane(store=, clock=, admit=, on_terminal=)` 不再接受按 Stage 过滤暴露范围的参数：0.7 中所有 Stage 都可见。

## HTTP 端点

所有 HTTP 访问统一由 `App.api_router(prefix="/api/v1", auth=..., ui=...)` 提供的标准 REST API 承载；端点、
筛选分页、ETag/`If-Match`、信号幂等、SSE 与错误契约见下文[标准 REST API](#标准-rest-api)。

Python 侧可直接调用 `ControlPlane`：查询返回可 JSON 化的 `dict`/`list` 载荷（`RunSummaryPayload`、
`RunDetailPayload`、`RunPagePayload`、`EventPagePayload` 等），干预方法返回最新运行详情、`CommandPayload`
或信号收据。

## 状态转移一览

Run 状态：`queued` / `running` / `waiting` / `paused` / `succeeded` / `failed` / `cancelled`。
Stage 状态：`pending` / `running` / `succeeded` / `failed`（`on_error="skip"` 的 Job 失败记录在 Job 摘要中，Stage 仍可成功）。

| 操作 | 允许的当前状态 | 结果 |
| --- | --- | --- |
| `pause` | `running` | `paused`（仅 Run 本身，无父子级联） |
| `resume` | `paused` / `cancelled`，且租约空闲 | `running` + 入队 START（仅 Run 本身），`run_resumed` 带 `reason="manual"`；租约被其他驱动者持有时 409 |
| `cancel` | `queued` / `running` / `waiting` / `paused` | `cancelled`（终态，仅 Run 本身；清理 Run 作用域） |
| `signal` | `queued` / `running` / `waiting` / `paused` | 写入邮箱并追加 `signal_received`；若 `waiting` 且存在同名等待则唤醒为 `running`（有准入槽位）或 `queued`（无槽位），`run_resumed` 带 `reason="signal"`；终态 409 |
| `retry` | Stage 为 `failed`，且租约空闲 | 只把该 Stage 重置为 `pending`；Run 置为 `queued`（有 `admit` 回调，例如 `App`）或 `running`（裸 `ControlPlane`）；入队 START；`mode="all"` 清空该 Stage 的 Job 摘要与 `partial_state`；传 `job=...` 时只重置该失败 Job，其它失败 Job 保持原状；租约被其他驱动者持有时 409 |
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
curl -sS -X POST http://127.0.0.1:8000/api/v1/runs/task-1/cancel
```

```python
control.cancel(run_id="task-1")   # -> cancelled，追加 run_cancelled
```

- `cancel` 把运行 CAS 写为 `cancelled` 并追加 `run_cancelled`；这是终态，但可经 `resume` 重新启动。
- 在途 Stage 回到 `pending` 并保留 `partial_state` 与既有 Job 摘要；`resume` 时未完成 Job 继续执行，已成功
  Job 不重跑（Job 级续跑默认行为）。
- 取消是终态：Run 作用域（thread `dispose` / `on_cleanup` 回调）在此时 LIFO 清理；Job 尝试的 `task` 作用域随各
  次尝试结束已清理，App 作用域在 `App.close()` 排空执行器后清理（见 [资源与生命周期](resources.md)）；清理
  失败只追加 `cleanup_failed` 事件，不改变 `cancelled` 状态。
- 等待协调许可时，`abort` 谓词会感知取消并尽快返回。

## 标签、优先级与延迟

```python
control.runs_page(statuses=["queued"], labels={"tenant": "tax", "kind": "invoice"})["items"]
app.start(flow="demo", run_id="t1", labels={"tenant": "tax"}, priority=10, delay=30)
```

- `labels` 是创建后不可修改的扁平 `str -> str`；`runs_page(labels=...)` 全部精确匹配；非法类型抛
  `ControlError`（HTTP 400）。`run_id` 仍兼作幂等键，重复创建维持 409，不新增独立幂等键。
- `priority` 越高越先准入；同优先级按 `created_at` 升序 FIFO。`delay > 0` 时 Run 初始为 `queued`，到期后
  由调度线程准入。`App(max_active_runs=..., label_limits={"tenant:tax": 2})` 只约束 `running` Run。
- 所有 Run 共用同一准入路径；需要并发吞吐时提交多个 Run，由 App worker 与执行器决定实际并发度。
- 空槽位出现（完成/失败/取消/进入 `waiting`）时调度线程按优先级提升 `queued` Run；准入判定与状态迁移由
  存储层原子完成，多 App 共享同一 SQLite 也成立。

## wait / signal

```python
# 运行在 waiting 时唤醒（无空闲准入槽位则转 queued）
control.signal_receipt(run_id="t1", name="approve", payload={"by": "ops"})
```

- `signal_receipt` 校验名称非空；终态 Run 抛 `ConflictError`（409）；负载不可序列化抛 `ControlError`（400）；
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

1. `mode` 与 `job` 不能同时传入；`job` 为空时 `mode` 只能是 `unfinished` 或 `all`（否则 400 `invalid_retry_mode`）；
2. Run 与 Stage 存在且该 Stage 属于该 Run（否则 404；所有 Stage 都可见，没有可见范围过滤）；
3. 该 Run 没有被其他驱动者持有有效租约（否则 409）；
4. Stage 状态为 `failed`（`pending`/`running`/`succeeded` 返回 409 `stage_not_failed`）；
5. 传入 `job` 时，Job 必须存在（否则 404 `job_not_found`）且状态为 `failed`（否则 409 `job_not_failed`）。

通过后：

- 只重置被重试的 Stage 本身为 `pending`，清掉它的 `error`/`finished_at`；此前已成功的 Stage 保持不变，
  后续 Stage 维持各自状态，不会被传递重置；
- `mode="unfinished"`（默认）保留该 Stage 已成功 Job 的摘要与 `partial_state`，未成功 Job 摘要重置为
  `pending`；再次执行时跳过已成功 Job，从 `partial_state` 续跑；
- `mode="all"` 清空**被重试 Stage** 的 Job 摘要与 `partial_state`，强制整段重跑；
- `job="<name>"` 只把该失败 Job 的摘要重置为 `pending`（清空其 `error`/`finished_at`/`retry_at`/
  `retry_attempt`），**其它失败 Job 保持 `failed`**，Stage 的 `partial_state` 保留；再次执行时已成功 Job 与
  仍为 `failed` 的 Job 都被跳过，只重跑目标 Job。若目标 Job 成功后仍有其它失败 Job，且其中有
  `on_error="abort"` 的 Job，Stage 仍判定为 `failed`；若剩余失败 Job 全是 `on_error="skip"`，Stage 可成功；
- 把运行置为 `queued`（存在 `admit` 回调，例如 `App`）或 `running`（裸 `ControlPlane`），清空运行 `error`；
- 入队一条 `kind=start` 的指令（`stage` 记录为被重试的 Stage，`priority` 取该 Run 的 `priority`）并追加
  `command_enqueued` 事件；若配置了 `admit` 回调，随后调用它。

重试会重新触发该 Stage / Job 生命周期钩子；钩子回调不落盘，也不改变 `mode` / `job` 的续跑语义（已成功 Job
是否重跑仍由 `mode` 与 Job 摘要决定）。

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

内置控制台默认**关闭**。通过 `App.api_router(..., ui=True)` 在 `ui_prefix` 挂载一个单文件控制台页面；页面
不依赖构建工具或外部资源，只调用标准 REST API：

- **启用开关**：`App(..., ui=True)` 或 `App.api_router(ui=True)` 显式开启；`ui=None` 继承 App 构造参数
  （默认 `False`），显式 `ui=False` 覆盖；`ui_prefix=None` 同样关闭；`ui` 非布尔值在构造 `App` 时抛
  `ValueError`。
- **API 调用**：页面请求 `{prefix}/runs`（服务端筛选、`q`/`q_field` 搜索、游标分页与 `cursor` 加载更多）、
  `{prefix}/runs/stats`（聚合统计）、`{prefix}/runs/{id}`、`{prefix}/runs/{id}/commands`、事件接口与
  `{prefix}/flows`；计划详情走 `GET {prefix}/flows/{flow}`，并把 v1 的 ISO 时间戳、`flow` 字段与
  `{items, ...}` 分页包装归一为界面结构；`auth` 存在时 `/ui` 与控制台 API 同受该依赖保护。
- **顶部页签与运行列表**：`运行` / `流程` / `运行图` 三个页签；运行列表支持状态、Flow 与服务端
  关键字搜索（`q` 与搜索字段 `q_field`，筛选条件同步到地址栏，刷新/分享后保留）、服务端游标分页与
  “加载更多”，显示已加载数量与总数；上方 5 张统计卡来自 `/runs/stats`（`全部`/`运行中`/`等待信号`/`失败`/
  `成功`，随 Flow 与搜索条件变化但不被状态筛选本身收窄），点击卡片可切换状态筛选；终态运行可勾选后批量删除
  （逐个调用 `DELETE`，部分失败会在提示中列出），删除前统一确认。
- **运行详情**：Stage/Job 状态、`visits`、Job 尝试次数、耗时与错误、`state` JSON（含折叠的“注入 state”表单与
  可选 `expected_version`）、指令历史（`GET .../commands`）与事件时间线（初始拉取最新 200 条，可“加载更早”，
  也可复制事件 JSON）；支持复制完整运行快照 JSON、复制 `run_id`、删除终态运行、暂停/恢复/取消、等待中发送
  signal；失败 Stage 可按 `unfinished` / `all` 重试，失败 Job 可独立“重试 Job”（严格单 Job 重试）。
- **流程页**：Flow 卡片支持按名称、入口或 Stage 搜索，统计来自 `/runs/stats` 的 `by_flow`；Flow 卡片 → 详情页
  复用拓扑图组件静态展示 Stage 计划（含 `parallel(...)` 分组与 `max_workers`），列出每个 Stage 的 Job 计划
  （串行步骤与并行组）与最近运行；拓扑节点与运行图一样可点击（支持键盘 Enter/Space），右侧详情栏展示选中
  Stage 的位置、入口标记、后续 Stage、Job 列表（可点击切换 Job）与 docstring 说明，或选中 Job 的所属 Stage、
  串行/并行执行方式、executor、超时、重试策略、失败处理、sync/async 与函数 docstring；页面还提供启动表单
  （Flow 必选、初始 `state` JSON、折叠高级项 `run_id` / `labels` / `priority` / `delay`），从 Flow 详情启动时
  Flow 固定为当前 Flow，提交后跳转到新 Run 的运行图。
- **运行图页**：选中 Run 后按 `GET {prefix}/flows/{flow}` 返回的计划绘制 SVG 节点图，顶部可在 **Stage 视图**
  （`next_stages` 拓扑、串行边与 `parallel` 区域）与 **Job 视图**（按 Stage 分组展示 Job 串行/并行关系）
  之间全局切换；节点实时显示状态，点击节点在侧栏查看详情、Job 状态、错误、失败 Stage / 单 Job 重试与只读
  辅助（复制 `run_id`、查看状态的侧栏/详情）；页面顶部同时提供暂停/恢复/取消。
- **说明捕获**：Flow 计划载荷中 Stage 的 `description` 来自 Stage 子类 docstring（沿 MRO 到 `Stage` 为止），
  Job 的 `description` 来自 Job 函数/方法的 docstring（`inspect.getdoc` 规范化）；直接构造的 `Stage(...)` 实例
  不读取框架基类 docstring，无说明时为 `null`。控制台在流程拓扑侧栏与运行图侧栏中显示这些说明。
- **实时刷新**：运行列表/流程页使用全局 SSE（`GET {prefix}/events/stream?tail=true`，从当前末尾开始、不回放
  历史）驱动刷新；运行详情使用单 Run SSE（`.../runs/{id}/events/stream?after_seq=...`）增量追加事件并刷新
  详情。连接失败自动重连，连续失败后降级为轮询，SSE 恢复后自动退出轮询；顶部间隔选项（1s / 2s / 5s）作为
  降级轮询周期，“暂停刷新”同时停止 SSE 与轮询，也可手动刷新。浏览器不支持 `EventSource` 时直接走轮询。
- **标题栏提醒**：页面标题前缀显示当前进行中（排队 + 运行中）与失败数量，便于后台标签页快速察觉异常。
- **历史 Flow 降级**：若某个 Run 的 Flow 已不在当前 App 注册表中（计划接口 404），运行图退回按快照中
  Stage 顺序平铺展示（无并行边）并显示“该 Flow 定义不可用”提示，仍可查看状态与控制。
- **不新增引擎语义**：Stage 级控制仍只有 `failed` 重试；不提供 Stage 级暂停/跳过/取消，也不支持在线编辑标签或
  优先级。

```python
from fastapi import FastAPI

from crawlflow import App

service = App(store=store, flows=[flow], ui=True)
api = FastAPI()
api.include_router(service.api_router(prefix="/api/v1", ui=True))   # REST API + 控制台 /ui
```

- 页面按自身部署路径与 `ui_prefix` 推导根路径再拼接 API 前缀：默认 `/ui` 请求 `/api/v1/runs` 与
  `/api/v1/flows`；`service.api_router(prefix="/api/jobs", ui=True, ui_prefix="/console")` 的控制台请求
  `/api/jobs/runs`、`/api/jobs/flows` 并挂载在 `/console`（页面模板内写入 `ui_prefix` 值用于剥离路径）。
- 控制台只调用 HTTP API，规则与状态转移仍在 `ControlPlane`；默认关闭，需要显式开启；未传 `auth` 时无鉴权，
  需置于网关鉴权之后。

## 标准 REST API

`App.api_router(prefix="/api/v1", auth=None, ui=None, ui_prefix="/ui")` 是唯一的 HTTP 控制面入口，自带响应模型
与 OpenAPI 契约、统一错误信封、服务端筛选/游标分页、ETag/`If-Match` 并发控制、信号幂等与 SSE 事件流。
它只需要 `crawlflow[fastapi]` extra，未安装时抛带安装提示的 `RuntimeError`。

```python
from fastapi import FastAPI, Header, HTTPException

from crawlflow.control.rest import install_error_handlers


def require_token(x_token: str | None = Header(default=None)) -> None:
    if x_token != "secret":
        raise HTTPException(status_code=401, detail="unauthorized")


api = FastAPI()
api.include_router(service.api_router(prefix="/api/v1", auth=require_token, ui=True))
install_error_handlers(api)
```

- `auth` 是 FastAPI 依赖，应用于除 `GET /health` 外的全部 `/api/v1` 路由；若同时启用 `ui`，控制台 `/ui`
  也受该依赖保护。未传时不加鉴权。
- `ui=None` 继承 `App(ui=...)`，显式 `True/False` 覆盖；`ui_prefix=None` 关闭控制台。开启时控制台调用
  `/api/v1`（见[内置控制台](#内置控制台ui)）。
- `install_error_handlers(app)` 把宿主的 404/405、`RequestValidationError` 与 500 也归一为同一错误信封；
  不安装时 `/api/v1` 路由内部错误仍是同一信封，只有未匹配路由等宿主级错误保持 FastAPI 默认格式。
- OpenAPI 由宿主 FastAPI 生成（`/openapi.json`、`/docs`），每个端点都带响应模型、错误响应与分组 tag。

### 端点一览

| 方法 | 路径 | 说明与响应 |
| --- | --- | --- |
| GET | `/health` | 200 `HealthResponse{status,version,app_open}`；App 未打开或 store 读取失败返回 503，`status="unavailable"` |
| GET | `/flows` | 200 `FlowList{items,total}`，每项 `FlowSummary{name,entry,entry_executor,stage_count}` |
| GET | `/flows/{flow}` | 200 `FlowDetail{name,entry,entry_executor,stages,plan}`；Stage 含 `description` 与 Job 计划（`name`、`description`、`timeout`、`on_error`、`is_async`、`retry{max_attempts,backoff}`、并行组 `max_workers`/`executor`），`plan` 树 Stage 节点含 `description`；未注册 404 `flow_not_found` |
| POST | `/runs` | 202 `RunDetail`；body `StartRunRequest{flow,run_id?,state?,labels?,priority?,delay?}`；带 `Location` 与 `ETag` |
| GET | `/runs` | 200 `RunPage{items,limit,has_more,next_cursor,total}`；支持 `status`(可重复)、`flow`、`label=key:value`(可重复)、`created_after/before`、`updated_after/before`、`q`、`q_field=all|run_id|flow|label`、`sort=updated_at|created_at|priority`、`order=asc|desc`、`cursor`、`limit`(1-1000，默认 50) |
| GET | `/runs/stats` | 200 `RunStats{total,by_status,by_flow}`；支持 `flow`、`label`、`created_after/before`、`updated_after/before`、`q`、`q_field`（与 `/runs` 相同，不含 `status`） |
| GET | `/runs/{run_id}` | 200 `RunDetail`（摘要 + `state` + `version` + `stages` + `waits`），带 `ETag` |
| GET | `/runs/{run_id}/stages` | 200 `StageList{items,total}` |
| DELETE | `/runs/{run_id}` | 204；仅终态且无未完成命令的运行可删；支持 `If-Match` |
| POST | `/runs/{run_id}/pause` | 202 `RunDetail` + 新 `ETag`；支持 `If-Match` |
| POST | `/runs/{run_id}/resume` | 202 `RunDetail` + 新 `ETag`；支持 `If-Match` |
| POST | `/runs/{run_id}/cancel` | 202 `RunDetail` + 新 `ETag`；支持 `If-Match` |
| POST | `/runs/{run_id}/stages/{stage}/retry?mode=` | 202 `RetryAccepted{command,run}` + 新 `ETag`；`mode=unfinished|all`；或 `job=<job>`（与 `mode` 互斥）严格单 Job 重试；支持 `If-Match` |
| PATCH | `/runs/{run_id}/state` | body `{state, expected_version?}`，200 `RunDetail` + 新 `ETag`；支持 `If-Match` |
| GET | `/runs/{run_id}/commands` | 200 `CommandPage{items,limit,has_more}`；查询 `limit`(默认 100) |
| POST | `/runs/{run_id}/signals/{name}` | 202 `SignalReceipt{run_id,name,signal_id,created,run}`；body 可选 `{payload?,signal_id?}`，或用 `Idempotency-Key` 头 |
| GET | `/runs/{run_id}/events` | 200 `EventPage{items,limit,has_more,next_after_seq}`；参数 `after_seq`（向后增量）、`before_seq`（加载更早）、`tail`（最新 limit 条）、`limit`(默认 50)；三者互斥 |
| GET | `/runs/{run_id}/events/stream` | SSE；参数 `after_seq`、`timeout` |
| GET | `/events` | 200 `EventFeed{items,limit,has_more,next_cursor}`；参数 `run_id`、`type`(可重复)、`cursor`、`limit` |
| GET | `/events/stream` | SSE；参数 `run_id`、`type`(可重复)、`after`(来自 `/events` 的游标)、`tail`(从当前末尾开始，与 `after` 互斥)、`timeout` |

### 语义细节

- **时间格式**：所有响应中的 `created_at`、`updated_at`、`at`、`started_at`、`finished_at`、`deadline`、
  `claimed_at`、`done_at`、`due_at` 为 UTC RFC 3339 字符串（如 `2026-12-17T06:08:26.746003Z`）。列表查询的
  时间过滤接受 epoch 秒或 ISO-8601（`Z` 或带偏移；无时区按 UTC）。
- **运行游标**：`GET /runs` 的游标不透明，绑定 `sort` 与 `order`；同一排序下把上一页 `next_cursor` 原样传回即可翻页，
  其它筛选参数保持不变。`total` 是满足筛选条件的总数（不受 `cursor`/`limit` 影响）。排序稳定：主键后以
  `run_id` 升序决胜。非法游标 400 `invalid_cursor`。
- **服务端搜索**：`GET /runs` 与 `GET /runs/stats` 接受 `q` 与 `q_field`。`q` 按空白切分为多个 token，全部命中才算
  匹配（大小写不敏感）；`q_field` 取 `all`（默认：`run_id`、Flow、状态、错误与标签）、`run_id`、`flow`、`label`
  （标签的 key、value、`key=value` 与 `key:value`）。`q` 仅空白时视为未搜索；非法 `q_field` 返回 400
  `invalid_search_field`。搜索与其它筛选参数按 AND 组合。
- **聚合统计**：`GET /runs/stats` 的筛选参数与 `/runs` 一致但**不接收 `status`**；返回 `total`、`by_status`
  （固定包含全部 7 个 Run 状态，缺失为 0）与 `by_flow`（按实际命中的 Flow 分组，每组同样补齐 7 个状态）。
  典型用法是让状态卡片只随 Flow/搜索/时间等条件变化，点击状态卡片时再单独切换列表的 `status` 筛选。
- **单事件分页**：`GET /runs/{run_id}/events` 默认从 `after_seq` 向后增量（升序，`next_after_seq` 为本页最后一条
  的 `seq`）；`before_seq` 返回该序号之前最新的 `limit` 条（仍为升序），`tail=true` 返回最新 `limit` 条（升序），
  两者通过 `has_more` 表示是否还有更早事件。`after_seq`、`before_seq`、`tail` 三者互斥（400 `invalid_query`）；
  `after_seq < 0` 或 `before_seq < 1` 也返回 400 `invalid_query`。
- **严格单 Job 重试**：`POST /runs/{run_id}/stages/{stage}/retry?job=<job>` 要求 Stage 与目标 Job 都为 `failed`，
  与 `mode` 互斥（同时传入 400 `invalid_retry_mode`）；只重置目标 Job，其它失败 Job 与 `partial_state` 保持；
  引擎恢复时跳过已成功与仍失败的 Job，若剩余失败 Job 中存在 `on_error="abort"`，Stage 仍失败。
- **运行创建与幂等**：`run_id` 可选，规则为 `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`；省略时自动生成。
  重复 `run_id` 返回 409 `run_exists`，`details` 包含 `run_id` 与 `location`。调用方可将 `run_id` 作为幂等键：
  收到 409 后 `GET /runs/{run_id}` 即可确认或读取已有运行。`Location` 指向新运行路径；`App` 未打开返回 503 `app_unavailable`。
- **ETag 与 `If-Match`**：`GET /runs/{run_id}` 返回强 ETag `"<version>"`。`PATCH state`、`pause`、`resume`、
  `cancel`、`retry`、`DELETE` 支持 `If-Match`（带引号或不带均可，`*` 表示任意存在的运行）；不匹配返回
  412 `precondition_failed`（`code="version_conflict"`），格式非法或版本号小于 1 返回 400 `invalid_precondition`。
  `PATCH state` 未带 `If-Match` 时使用 body 中的 `expected_version`（同样 412）。`If-Match` 优先于 body 字段。
- **删除**：`DELETE /runs/{run_id}` 仅允许终态（`succeeded`/`failed`/`cancelled`）且没有 `pending`/`claimed`
  命令的运行；否则 409 `run_not_terminal` 或 `run_busy`。成功 204 并删除该运行的快照、事件、命令与信号记录。
- **信号幂等**：`Idempotency-Key` 头或 body `signal_id` 作为幂等键（body 优先）。同键同运行同名称同负载的重复提交
  返回 202 且 `created=false`（即使运行已进入终态），不会重复写事件或重复唤醒；同键不同请求返回 409 `signal_conflict`。
  无幂等键的新信号发往终态运行返回 409 `run_terminal`。
- **SSE**：`text/event-stream`，每帧为 `id: <seq>`、`event: <type>`、`data: <EventOut JSON>`。`timeout` 默认 30、
  范围 0-300 秒；`0` 表示发送当前可用事件后立即结束。单运行流在追上且运行已终态时提前结束；全局流按
  `(at, run_id, seq)` 顺序推送，`after` 传 `/events` 返回的 `next_cursor`；`tail=true` 忽略历史并从存储当前
  最后事件位置开始（与 `after` 互斥，同时传入 400 `invalid_query`），供控制台做列表实时刷新而不回放旧事件。
  事件积压超过单批 100 条时自动续拉。
- **分页上限**：所有 `limit` 同上限 1000；越界返回 400 `invalid_limit`；`label` 必须为 `key:value`，否则 400 `invalid_labels`。

### 错误契约

错误响应统一为：

```json
{"error": {"code": "run_not_found", "message": "run 'x' not found", "details": null}}
```

`details` 仅在存在时出现（校验错误为字段错误列表；`run_exists` 为 `{"run_id", "location"}`）。
请求体/查询参数校验失败统一为 400 `invalid_request`（不再使用 FastAPI 默认 422）；`PATCH state` 等已存在接口的
`version_conflict` 在 REST 层映射为 412。常见错误码：`invalid_request`、`invalid_query`、`invalid_labels`、
`invalid_status`、`invalid_sort`、`invalid_order`、`invalid_search_field`、`invalid_limit`、`invalid_cursor`、
`invalid_signal`、`invalid_precondition`、`invalid_state`、`state_not_serializable`、`invalid_retry_mode`、
`invalid_transition`、`run_not_found`、`run_exists`、`flow_not_found`、`stage_not_found`、`job_not_found`、
`job_not_failed`、`run_locked`、`run_terminal`、`run_not_terminal`、`run_busy`、`run_succeeded`、
`stage_not_failed`、`signal_conflict`、`version_conflict`、`app_unavailable`、`unauthorized`、`forbidden`、
`internal_error`。

```bash
BASE=http://127.0.0.1:8000/api/v1

# 提交运行并拿到 Location / ETag
curl -i -X POST "$BASE/runs" -H 'content-type: application/json' \
  -d '{"flow":"demo","run_id":"task-1","state":{"url":"https://example.com"},"labels":{"tenant":"tax"}}'

# 游标分页 + 服务端筛选
curl -sS "$BASE/runs?flow=demo&status=failed&label=tenant:tax&limit=20"
curl -sS "$BASE/runs?limit=20&cursor=<next_cursor>"

# 服务端搜索与聚合统计（统计不受 status 影响）
curl -sS "$BASE/runs?q=tenant%3Dtax&q_field=label"
curl -sS "$BASE/runs/stats?flow=demo&q=task"

# 严格单 Job 重试
curl -sS -X POST "$BASE/runs/task-1/stages/parse/retry?job=fetch"

# 读取最新与更早事件
curl -sS "$BASE/runs/task-1/events?tail=true&limit=50"
curl -sS "$BASE/runs/task-1/events?before_seq=120&limit=50"

# 带版本前置条件的注入与暂停
curl -sS -X PATCH "$BASE/runs/task-1/state" -H 'If-Match: "3"' \
  -H 'content-type: application/json' -d '{"state":{"cookies":{"sid":"abc"}}}'
curl -sS -X POST "$BASE/runs/task-1/pause" -H 'If-Match: "4"'

# 幂等信号（网络重试安全）
curl -sS -X POST "$BASE/runs/task-1/signals/approve" -H 'Idempotency-Key: sig-001' \
  -H 'content-type: application/json' -d '{"payload":{"by":"ops"}}'

# SSE 跟随事件（timeout=0 立即排空当前事件）
curl -N "$BASE/runs/task-1/events/stream?after_seq=0&timeout=0"

# 全局实时流：从当前末尾开始，不回放历史
curl -N "$BASE/events/stream?tail=true&timeout=0"
```

## 安全提示

HTTP 控制面默认**不带鉴权**，且 `PATCH /state`、`pause`、`cancel`、`retry` 都能改写运行状态；标准 REST 入口
通过 `App.api_router(auth=..., ui=...)` 接受 FastAPI 依赖做鉴权（`/health` 除外；启用 `ui` 时 `/ui` 同受保护），
同样建议置于网关之后并只绑定回环地址。0.7 中所有 Stage 都对控制面可见，没有按 Stage 收窄暴露范围的参数；
部署时必须置于网关/内网鉴权之后、只绑定回环地址，并通过裁减路由或 `ui_prefix=None` 关闭不需要暴露的入口。
详见[部署与安全](deployment.md)。

```python
import os

from fastapi import Depends, FastAPI, Header, HTTPException


def require_admin(token: str = Header(default="")) -> None:
    if token != os.environ["CRAWLFLOW_ADMIN_TOKEN"]:
        raise HTTPException(status_code=401, detail="unauthorized")


api = FastAPI(dependencies=[Depends(require_admin)])
api.include_router(service.api_router(prefix="/api/v1", ui=True))   # 全部路由与 /ui 都先鉴权
```
