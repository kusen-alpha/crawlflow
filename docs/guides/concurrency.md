# 并发与等待

本页汇总跨 Stage / Run 的并发与等待原语：调度准入、`Policy` 协调（限速、限并发、互斥）、协作者暂停/取消
（`ctx.checkpoint`）以及持久化 `ctx.wait` / `control.signal`。Stage 与 Job 自身的有序/并行计划见
[Stage 契约](stages.md)，控制面端点见 [控制面与重试](control-plane.md)。

> 示例中的 `call`、`step`、`done` 等为业务占位函数。

## 并发与调度准入

0.7 没有子 Run 机制，并发通过以下方式表达：

- **Stage 间**：`next_stages = parallel(...)` 组拥有自己的线程池或进程池（池类型由组 `executor` 决定，默认
  `thread`，容量由组的 `max_workers` 决定），在池内同时推进多条后继分支；组内分支各自拥有独立的后续计划，
  全部完成后计划才继续。
- **Stage 内**：`parallel(...)` 组同样拥有自己的池，`max_workers` 即池容量；Stage 任务本身占用执行器
  一个线程，thread 组使用组内线程池，process 组使用组内进程池（`max_workers=1` 时单进程串行）。
- **Run 间**：`App` 的 worker 池与执行器并发运行多个 Run；`App(store=, flows=, workers=4,
  poll_interval=0.2, on_event=(), executor=None, run_lease=30.0, strict_events=False,
  max_active_runs=None, label_limits=None, log_context=False)` 统一装配这些组件。
- **准入调度**：`App.start(flow=, run_id=None, state=None, labels=None, priority=0, delay=0.0)`；
  `labels` 为创建后不可修改的扁平 `str -> str`，`priority` 越高越先准入，`delay > 0` 时 Run 初始为
  `queued` 并由 `App` 调度线程在到期后准入。配置了 `max_active_runs` 或 `label_limits={"tenant:tax": 2}`
  时只统计 `running` 的 Run；空槽位出现（完成/失败/取消/进入 `waiting`）时按优先级、创建时间提升
  `queued` Run。
- **非阻塞退避**：`RetryPolicy.backoff > 0` 在 App 驱动下同样转为 `queued` + 到期 `START` 指令，不阻塞
  worker；`waiting` 与 `queued` 不占准入槽位。
- **跨 Run 限速限并**：Flow / Stage 上的 `Policy` 在进程内对所有 Stage 生效，适合限制对同一主机或租户的
  访问速率与并发。
- **Run 租约与孤儿回收**：`Engine.run` / `resume` 认领运行租约（`run_lease` 默认 30 秒，心跳续租），
  第二个驱动者会得到 `RunLockedError`；`App` 调度线程把租约已过期且无待处理指令的 `running` Run 重新
  入队，并回收过期指令租约。详见[部署与安全](deployment.md)与[状态存储](state-stores.md)。

## 协调（限速 / 限并发 / 互斥）

`Policy` 挂在 `Flow.policies` 或 `Stage.policies` 上，围绕 Stage 的每次执行申请/释放许可：

```python
from crawlflow import Context, Flow, Policy, Stage, job


class Hit(Stage[dict[str, Any]]):
    name = "hit"
    policies = (Policy(key="host:{host}", min_interval=0.5, max_concurrency=2),)

    @job(name="hit")
    def hit(self, ctx: Context[dict[str, Any]]) -> None:
        call(ctx.state["host"])

    jobs = (hit,)


flow = Flow(
    name="demo",
    entry=Hit,
    policies=[Policy(key="tenant:{tenant}", max_concurrency=8)],   # 整个 Flow 再叠一层
)
```

| 字段 | 作用 |
| --- | --- |
| `min_interval` | 同一 key 两次进入之间的最小间隔（秒，`>= 0`） |
| `max_concurrency` | 同一 key 同时持有许可的上限（`>= 1`） |
| `exclusive` | 等价于 `max_concurrency=1` |
| `key` | 模板，可用 `{run_id}` / `{stage}` / `{flow}` 与任意 `state` 键 |

- 许可在 Stage 每次执行前申请、执行结束后释放；Flow 与 Stage 的策略合并申请，同一 key 取更小容量，所有
  许可按 key 全局排序申请以避免多策略互相等待成死锁；任一许可未获取时不开始执行，等待期间可被暂停/取消
  打断。
- 协调器是**进程内**的（挂在 `Executor.coordinator` 上），对同一 `App` / 执行器下的所有 Stage 与 Run 生效；
- Job `parallel` 组与 `next_stages` 的 `parallel` 组各自拥有池，容量就是该组的 `max_workers`；
  process 组不受 `Executor.process_workers`（默认 1）限制，组内并发由组池容量决定。只有
  `Flow(entry_executor="process")` 的入口 Stage 使用执行器全局进程池；
- 禁止嵌套进程：process 环境（`entry_executor="process"` 或外层 process 组）内再声明 process 组在构建期
  被拒绝；process 环境内的 thread/默认并行组在子进程内使用线程池；
- **多进程部署时进程内协调失效**，需要宿主侧分布式锁（如 Redis）。

## 暂停与取消（checkpoint）

引擎在 **Stage 与 Job 边界**检查运行状态：`paused` / `cancelled` 时不再调度新的 Stage 或 Job。
已在运行的 Job 只有主动调用 `ctx.checkpoint()` 才会被更快地打断：

```python
@job(name="loop")
def loop(ctx):
    while True:
        ctx.checkpoint()          # paused/cancelled 时抛 RunInterrupted
        step(ctx)
        if done(ctx):
            break
```

- `checkpoint()` 检测到 `paused` / `cancelled` 抛 `RunInterrupted`；引擎把该 Job 记回 `pending`、
  未开始的 Job 不启动，Stage 重置为 `pending`，已完成的 Job 结果与工作副本保留在 `partial_state` 与
  `jobs` 快照中。
- 暂停可在后续 `resume` 继续（跳过已完成 Job）；取消是终态，恢复需先经控制面 `resume` 把状态写回
  `running`。控制面 `pause` 只允许 `running`；`cancel` 允许 `queued` / `running` / `waiting` / `paused`。
- 等待协调许可、等待信号期间也会被暂停/取消打断（`abort` 谓词与等待状态迁移）。
- 已提交但尚未获取执行线程的 Stage 在运行已暂停/取消时不会启动。
- process 后端通过 IPC 协作标志感知 `ctx.checkpoint()` 与 Job/Stage 边界；`cancel` 超过 `cancel_grace`
  后被强杀并转成 `RunInterrupted`，`pause` 不设宽限强杀。thread 作用域在暂停/等待后保留，不重建资源。

## 等待外部信号：`ctx.wait` 与 `control.signal`

`ctx.wait(name, *, timeout=None)` 是通用持久化等待原语，不包含任何业务协议：

```python
@job(name="gate")
def gate(ctx):
    approval = ctx.wait("approve", timeout=3600)      # 挂起期间不占 worker / 准入槽位
    ctx.state["approval"] = approval


# 另一进程或 HTTP 请求：
# service.control.signal_receipt(run_id="r1", name="approve", payload={"by": "ops"})
```

规则：

1. `name` 必须是非空字符串；`timeout` 为 `None` 或 `> 0`，非法抛 `ValueError`。
2. Run 邮箱已有同 `name` 待消费信号时立即占用最旧一条并返回 `payload`，不切换状态。
3. 否则持久化 `WaitRecord`（`deadline = now + timeout`），当前 Job 记回 `pending`、Stage 回到 `pending`
   并保留 `partial_state`；在途任务收敛后 Run 进入 `waiting`（`run_waiting` 事件）并释放 worker 与准入。
4. `control.signal_receipt(run_id=, name=, payload=None)` 将信号写入持久化邮箱并追加 `signal_received`；信号可
   早到缓存。若 Run 正在 `waiting` 且存在同名等待，唤醒时按准入结果转 `running` 或 `queued`，追加带
   `reason="signal"` 的 `run_resumed`。
5. 占用随 Job（或 Stage 执行）成功结果提交；Job 失败/中断时未确认占用释放，同一 payload 可再次获得
   （**至少一次**交付，业务回调需幂等）。终态 Run 的 `signal` 返回冲突（HTTP 409）。
6. 等待超时由 `App` 调度线程扫描：过期且无同 `name` 待消费信号时唤醒（`run_resumed` 的
   `reason="timeout"`，追加 `wait_timeout`）；Stage 重跑时 `ctx.wait` 抛 `WaitTimeoutError`，按普通
   Job / Stage 失败与重试路径处理。信号优先于同刻超时。
7. `wait` 可在 Job、Stage 钩子（`ctx.job=None`、`ctx.job_attempt=0`）与 thread/process 后端使用；process
   挂起时子进程先执行清理再退出，恢复时由新子进程重建 runtime。`waiting` 不计入 `max_active_runs`；
   `cancel` 允许 `queued` / `running` / `waiting` / `paused`。
8. 同名信号按 FIFO 交付；并行 Job 各自 `wait` 时会跳过已被其它 Job 预留的信号，避免同一 payload 被重复消费。
