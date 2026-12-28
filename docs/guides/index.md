# 指南

指南按“任务”组织，而不是按模块组织。先建立调度模型的心智模型，再按需要跳到具体做法。

## 先读这两页

| 页面 | 解决什么问题 |
| --- | --- |
| [Stage 契约](stages.md) | Stage 计划怎么排、Stage 内 Job 计划与并行组怎么算、失败/续跑/重试/超时如何生效？ |
| [状态存储](state-stores.md) | 运行状态存在哪、怎么续跑、并发如何约束？ |

## 按任务查找

| 任务 | 页面 |
| --- | --- |
| 写同步或异步 Stage / Job、定义串行步骤与 `parallel` 组 | [Stage 契约：执行模型](stages.md#执行模型) |
| 定义 Flow / Stage / Job 生命周期钩子、多监听器与异常传播 | [生命周期钩子](hooks.md) |
| 管理 session / 浏览器等活对象、使用 `ResourceRef` 与租约、App 关闭顺序与维护任务 | [资源与生命周期](resources.md) |
| 配置 Job 的 `on_error` / `retry` / `timeout` | [Stage 契约：Job 失败语义](stages.md#job-失败语义) |
| 失败后续跑、跳过已成功 Job、控制面重试 | [Stage 契约：Job 级续跑](stages.md#job-级续跑) |
| 调度准入、`Policy` 限速/限并发、暂停/取消、`wait`/`signal` | [并发与等待](concurrency.md) |
| 自定义事件、`EventHooks` 订阅、日志上下文、控制台观测 | [可观测性](observability.md) |
| 选择内存/SQLite 后端、控制事件增长 | [状态存储](state-stores.md) |
| 控制面端点、Flow 计划接口、重试规则与内置控制台（运行/流程/运行图） | [控制面与重试](control-plane.md) |
| 单进程/多进程部署、process 后端契约、安全边界 | [部署与安全](deployment.md) |
| 从旧版本或 server1 迁移 | [迁移备查](migration-notes.md) |

## 概念顺序

建议按以下顺序建立心智模型：

1. **Flow 是一棵由 `next_stages` 声明的 Stage 计划**：`Flow(name=..., entry=...)` 从入口 Stage 出发；元组后继按声明顺序串行，`parallel(...)` 后继组在组自己的线程池或进程池中并行（`parallel(a, b, max_workers=2, executor=...)`；`max_workers` 即组池容量，缺省 `None` 时等于待运行条目数，`1` 退化为声明顺序；`executor` 默认 `thread`）；`Flow(entry_executor="process")` 可让入口 Stage 整次在子进程执行（只作用于入口 Stage）。每个 Stage 的后续计划继续展开。同一 Flow 内 Stage 唯一、不能成环或重复引用。某个 Stage 失败后不再启动新 Stage，在飞兄弟跑完后运行判 `failed`。
2. **Stage 是一份有序 Job 计划**：串行 Job 按声明顺序执行，`parallel(...)` 组内并发（同一 `max_workers` 池容量语义，组拥有自己的线程池或进程池）。Job 才是真正的执行逻辑，`retry` / `timeout` / `on_error` 都挂在 Job 上。
3. **Context 分两区、资源分三级作用域**：`state` 可序列化并进入快照；`runtime` 与 `run` / `task` / `app` 作用域保存进程内活对象，续跑后由 `ctx.acquire` / `ctx.resolve` 惰性重建，`dispose` / `on_cleanup` 按 LIFO 清理；需要落盘引用时用 `ResourceRef`、resolver 与可选租约。
4. **状态提交按副本**：Stage 成功才合并 `state`，失败丢弃；失败或中断的 Stage 把工作副本保存为 `partial_state` 并保留 Job 摘要，续跑/重试默认跳过已成功 Job。
5. **干预走控制面**：暂停/恢复/取消/重试/注入/信号都写快照、邮箱或指令，真正的推进由引擎/worker 完成；控制面重试只接受 `failed` 的 Stage，并且只重置该 Stage 自身。
6. **并发在 Flow 内与 Run 间表达**：Stage 间用 `next_stages` 并行组，Stage 内用 `parallel` Job 组，Run 之间用 `App` 的 worker / 准入调度，跨 Run 限速限并用 `Policy`；没有子 Run 机制。
7. **单 Run 单写入者**：一次 `resume` 调用整体推进一个 Run，运行租约、指令租约与 CAS 版本号共同约束并发冲突。

需要字段级契约时查[参考](../reference/index.md)；需要“为什么这样设计”时查[设计与内部](../design/index.md)。
