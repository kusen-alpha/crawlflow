# 设计与内部

这一部分解释 crawlflow 为什么这样拆分，以及哪些边界是刻意保留的。0.7 采用四层模型：
**App → Flow → Stage → Job**。

## 阅读顺序

1. [整体架构](architecture.md)：引擎、执行器、存储、控制面与 worker 如何协作；
2. [关键决策](decisions.md)：四层模型、Stage/Job、进程后端、wait/signal、hooks、协调、
   暂停/注入、准入调度、精简重构、资源作用域与 App 生命周期等取舍记录；
3. 指南中的 [Stage 契约](../guides/stages.md)、[资源与生命周期](../guides/resources.md) 与
   [状态存储](../guides/state-stores.md)：使用层面的约束。

## 设计目标

| 目标 | 体现 |
| --- | --- |
| 模型简单 | 四层：`App` 装配，`Flow` 从入口沿 `next_stages` 执行 `Stage`，`Stage` 是 Job 计划，`Job` 是真实执行 |
| 顺序明确 | Flow 从入口沿 `next_stages` 展开计划：元组后继串行，`parallel(...)` 组在组自己的线程池或进程池中并发，`max_workers` 即池容量（`None` 时等于待运行条目数） |
| 阶段内并发 | `Stage.jobs` 有序步骤 + `parallel(...)` 组，组拥有自己的线程池或进程池（`executor` 默认 `thread`），`max_workers` 控制池容量 |
| 状态可续跑 | 快照持久化 Stage/Job 摘要与 `partial_state`，恢复/重试跳过已成功 Job |
| 失败边界清晰 | 只有 Job 有 `retry` / `timeout` / `on_error=abort\|skip`；Stage 失败即停止 Run |
| 观察与执行分离 | 控制面只读写存储；worker 认领后调 `engine.resume` |
| 活对象不落盘 | 双区 Context：`state` 持久化，`runtime` 由 `ctx.acquire` 惰性重建；`ResourceRef` + resolver 支持跨进程重建 |
| 资源生命周期一致 | `run` / `task` / `app` 三级作用域：Job 尝试结束强制清理任务资源，App 关闭在排空执行器后释放共享资源 |
| 资源独占可协调 | 同存储内的持久化资源租约（CAS + `LeaseKeeper` 续租），无需外部依赖 |
| 可干预 | 暂停、恢复、取消、注入、按失败 Stage 重试、发送 signal、超时唤醒 |
| 可隔离可限速 | thread/process 双执行后端；进程内限速、并发上限与互斥 |
| 核心零依赖 | 内核仅标准库；FastAPI 是控制面的可选 extra |
| 宿主可控 | 库不拥有进程与鉴权；worker 形态由宿主决定，`App.close` 超时时拒绝释放资源 |

## 刻意不做

- **不内置调度中心**：何时创建 Run 由宿主决定；
- **不在 Flow 内做图编排**：没有 DAG、条件分支或环回；多条后继用 `parallel(...)` 组表达，需要多流程
  协作由宿主编排多个独立 Run（0.7 已移除子 Run）；
- **不提供完整前端工程与鉴权**：控制面是 HTTP API，另附默认关闭的单文件控制台 `GET /ui`（运行/流程/运行图、
  启动与基本干预，显式 `ui=True` 开启）；复杂 UI 与访问控制交给宿主；
- **不做分布式执行与 Redis 后端**：约束为单机；多进程共享 SQLite，协调器是进程内的；
- **不做结果持久化**：上传/落库是 Stage 的职责；
- **不与 pcrawl 耦合**：任务队列与业务阶段抽象不同，保持平行独立；
- **不做自动扩容的执行器**：固定线程池，资源上限可预测；
- **不自动适配 gevent**：异步 Job/钩子在调用线程内新建 asyncio 事件循环，不做 monkey-patch 检测；
- **不做业务资源池与跨主机锁**：框架只提供单机存储内的作用域生命周期、句柄解析与租约簿记；浏览器池、
  数据库连接池、健康检查与跨主机分布式锁仍由宿主/部署层负责。

## 核心不变量

1. Stage 的 `state` 修改在工作副本上进行，成功才提交差异；失败/中断保留 `partial_state` 供续跑但**不**
   合并进已提交的 `run.state`（`on_error` 钩子写入除外）；
2. `runtime` 从不序列化；续跑时 `ctx.acquire` 按需重建；
3. 控制面不执行流程，只写快照状态与指令；
4. 只有 `failed` 的 Stage 可被 `retry`，并且只重置该 Stage 自身（未启动的 Stage 仍为 `pending`）；
5. 事件的 `seq` 由存储分配且单调，保留策略只删最旧事件；
6. 同一 Run 同一时刻只有一个推进者，运行租约、指令租约与 CAS 版本号共同约束并发写入；
7. 同一 Stage 不重复提交；运行态注册表用身份校验防止新旧作用域双调度；
8. 内核不引入第三方运行时依赖；
9. 四层模型之外不新增执行层：Stage 进入记录在 `visits`，Job 调用记录在 `attempts`，没有 Stage 级 Run
   或父子 Run；Job 失败/重试只影响所在分支，不改变其他分支的推进；
10. `runtime` 与作用域资源从不序列化；每个 Job 尝试的 `task` 作用域在尝试结束时强制清理，`app` 作用域
    仅在 `App.close()` 排空执行器后清理，`state` 中只允许出现可序列化的 `ResourceRef.to_dict()`；
11. 同一 `(kind, id)` 的资源租约在未过期时只属于一个 owner，续租/释放校验 owner；租约只提供同存储内簿记；
12. `App.close()` 在后台线程超时未退出时拒绝释放任何资源并抛错，可在工作结束后重试。

## 取舍

| 取舍 | 原因 | 代价 |
| --- | --- | --- |
| Stage 计划树（入口 + `next_stages`） | 串行与并行后继都写在 Stage 定义旁，调度、失败、续跑语义可预测 | 没有条件跳转或环回；并行组之外的 Stage 严格按计划串行 |
| Job 级重试 / 超时 / `on_error` | 失败与重试边界唯一，Stage 配置精简 | Job 内需自行处理幂等与部分失败 |
| 双区 Context | 持久化边界清晰 | 用户必须区分可序列化值 |
| 指令轮询而非 HTTP 内执行 | 执行与观察解耦，可跨进程 | 宿主必须运行 worker |
| 固定大小执行器 | 避免无界线程、行为可预测 | 并发上限由宿主配置与文档约束 |
| 进程内协调器 | 零外部依赖，单机语义简单 | 多进程不全局限速 |
| 快照 + 全量事件 | 可回放、可增量消费 | 事件表是主要增长项 |
| 要求 Python 3.10 | 现代类型与 `X \| Y` | server1 需升级 |
| 三级资源作用域 + `ResourceRef`/resolver | 生命周期与资源归属一致，句柄可落盘并跨进程重建 | resolver 与 process 回调必须可导入；每 kind 唯一 resolver |
| 同存储持久资源租约 | 单机多进程独占协调无需外部依赖 | 不提供跨主机 fencing 与外部资源回收；子进程不可申请 |
| `App.close` 超时拒绝释放 | 避免悬挂线程访问已销毁资源 | 线程卡住时关闭失败需重试；维护任务与 worker 同进程 |

## 扩展点

| 需求 | 扩展位置 |
| --- | --- |
| 新存储后端 | 实现 `StateStore` 协议（含资源租约方法） |
| 自定义序列化 | 实现 `Codec`（`dumps`/`loads`） |
| 外部资源解析/重建 | `register_resolver(kind, resolve, verify=, release=)` + `ctx.resolve` / `ResourceRef` |
| 资源独占协调 | `ctx.resolve(..., lease=)` 或直接使用存储的资源租约方法 |
| 周期维护任务 | `App.add_maintenance(name, fn, interval=...)`（单进程） |
| 其他 Web 框架 | 仿照 `control/rest.py` 写薄适配，规则留在 `ControlPlane` |
| 其他执行形态 | worker 的 `runner` 回调；或独立进程共享 SQLite |
| 跨进程限速 | 宿主提供外部协调（如 Redis 锁），在 Stage/Job 内实现 |
| 多流程/条目扇出 | 宿主创建多个独立 Run 并自行协调；或 Job 内显式循环 |
| 调度/复杂 UI/鉴权 | 宿主应用；crawlflow 只提供状态、指令与显式开启的单文件控制台 |
