# 关键决策

本页记录设计决策及其代价。当前有效决策对应当前 `0.7` 四层模型；已被取代或删除的历史决策在文末
单独列出并明确标记，避免把已移除的接口当作现状。

## 当前决策

### D1. 独立产品，与 pcrawl 平行

**背景**：评估把流程编排并入 pcrawl，或单独成库。

**决策**：crawlflow 独立发布，pcrawl 保持不变；未来可按需适配，不共享内核。

**理由**：pcrawl 是“任务队列 + 请求队列 + 执行模式”，面向抓取调度；crawlflow 是“粗粒度业务阶段 +
共享状态 + 续跑”，面向单任务内部步骤。抽象层级与生命周期不同，合并会让两边语义都变模糊。

**代价**：两库各自维护；组合由使用方在 Stage 内完成。

### D2. 嵌入式库，控制面可选

**背景**：是否需要独立服务承载执行。

**决策**：核心是嵌入式库；HTTP 控制面是可选组件，规则在 `ControlPlane`，FastAPI 是唯一内置薄适配。

**理由**：采集任务寄生在宿主进程里；独立服务会引入部署与网络开销，宿主本来就拥有调度与凭据。

**代价**：宿主自行决定 worker 形态与进程模型。

### D4. 粗粒度 Stage + 双区 Context

**背景**：Stage 粒度可以是一次 HTTP 调用，也可以是业务步骤。

**决策**：Stage 对应粗粒度业务步骤；`Context` 分 `state`（可序列化、持久化）与 `runtime`（活对象、
不持久化）。

**理由**：细粒度建模会把请求级重试、限速重新引入；双区让 session/浏览器有明确归属。

**代价**：使用方必须区分可序列化值；资源需通过 `ctx.acquire` 获取。

### D5. 状态与执行分离，干预走指令或快照

**背景**：控制面的重试/恢复可以直接执行，也可以写队列由 worker 执行。

**决策**：查询与状态转移（pause/resume/cancel/inject）直接 CAS 快照；需要“重新执行”的动作用指令：
`retry` 与 `resume` 都入队 `start`，由 worker 认领后 `engine.resume`。

**理由**：HTTP 请求不承载长耗时执行；指令持久化后控制面与 worker 可分离；暂停/取消只需写状态，因为引擎
是协作式的。

**代价**：宿主必须运行 worker；存在“指令已入队但暂无人执行”的中间态。

### D6. 快照 + 全量事件

**决策**：快照提供状态权威视图；事件时间线提供审计与游标消费；`max_events_per_run` 控制保留。

**理由**：控制面要“现在是什么状态”，运维要“发生过什么”，形态不同分表最直接。

**代价**：事件表是主要增长项。

### D9. Python >= 3.10

**决策**：要求 Python 3.10+；server1（3.8）升级后再接入。

**理由**：现代类型、`X | Y`、枚举与工具链依赖 3.10；兼容 3.8 显著增加噪声。

**代价**：server1 需升级镜像并为 cp310 重建离线 wheel。

### D11. 取消走快照 CAS，不走指令队列

**决策**：`ControlPlane.cancel` 直接把运行 CAS 写为 `cancelled`；引擎在下次 `checkpoint` 或保存快照时
感知。0.7 没有子 Run，不级联其他运行。

**理由**：取消语义是“尽快停并保留已保存进度”，不必排队等 worker；复用 CAS 保证与在途写入互斥。

**代价**：粒度为 Stage 边界/`checkpoint`；在途 Stage 产物丢弃，续跑时重跑。

### D12. 事件钩子做成 Store 包装器

**决策**：`EventHooks` 包装任意 `StateStore`，在 `append_event` 后通知监听器；引擎、控制面、worker
共用同一包装器。监听器默认**隔离**：异常只记日志，`strict=True` 才在该事件全部监听器执行后重抛首个
异常。

**理由**：事件由多方写入，只有存储层是共同汇聚点；包装器不改任何组件契约；观察者（指标、推送）不应
改变执行语义。

**代价**：宿主需把包装器替换原始 store；监听器在写路径同步执行，必须轻量；默认隔离会把监听器 bug
静默吞掉，需用 strict 测试。

### D13. 指令租约在认领时惰性回收

**决策**：`command_lease` 配置后，`claim_command` 先回收过期 `claimed` 再取新指令；不新增字段、不加
后台线程。`complete_command` 以 `worker_id` 校验归属，租约丢失的 worker 抛 `CommandError`。

**理由**：惰性回收无额外线程与调度假设，两后端一致；归属校验防止失联 worker 覆盖已被接管的结果。

**代价**：租约必须大于正常执行时长，否则重复执行；完成失败时调用方必须放弃写入结果。

### D14. 多 Flow 用注册表而非全局单例

**决策**：`FlowRegistry` 持有 Flow→Engine 映射并缓存引擎；无进程级全局注册表。

**理由**：全局单例把测试与多 store 场景耦合；显式实例让宿主控制生命周期与存储绑定。

**代价**：宿主持有注册表并调用 `close()`。

### D16. 固定大小执行器

**背景**：池可以自动扩容，也可以固定。

**决策**：`Executor` 固定线程数（默认 8），不自动扩容；同时持有可控 spawn 进程池与进程内
`Coordinator`。

**理由**：自动扩池在并发任务排队时会把等待放大成无界线程；固定池行为可预测、资源可控。

**代价**：并发上限由宿主配置与文档约束；0.7 已删除旧版为子 Run 保留的 join 线程容量守卫
（`begin_join`/`end_join`），不再有该机制。

### D17. 协调器进程内

**决策**：`Coordinator` 随执行器创建，实现 `min_interval`/`max_concurrency`/`exclusive`；不引入
Redis 等外部依赖。0.7 只围绕 Stage 自身执行获取 `Flow.policies + Stage.policies`。

**理由**：单机部署是当前边界；进程内实现零依赖、实现简单。

**代价**：多进程部署各算各的，不保证全局限速；跨进程限速需宿主自备。

### D18. 暂停/注入是快照操作，执行协作式响应

**决策**：`pause`/`resume`/`cancel` 直接 CAS 状态；`inject` 合并快照 `state` 并发 `state_injected`。
Stage 只在 `ctx.checkpoint()` 或协调许可等待边界响应。没有跨 Run 的父子级联。

**理由**：控制面与执行解耦；不需要暂停线程或信号；与跨进程 worker 模型一致。

**代价**：不调用 `checkpoint` 的长 Stage 只能在结束后停下；在途 Stage 看不到中途注入。

### D20. 失败后后续 Stage 保持 pending

**决策**：Stage 失败后不被自动重排，未启动的 Stage 保持 `pending`，不再启动新 Stage；在飞兄弟跑完后
运行以 `failed` 终止；必须由 `ControlPlane.retry` 重置失败 Stage 才能继续。

**理由**：下游没有执行过，不应伪造为已完成；保持 `pending` 也便于 retry 后按原计划继续。

**代价**：读取“失败运行”的未执行状态时需要把 `pending` 理解为未启动；并行分支中的在飞 Stage 会先跑完。

### D21. SQLite 无迁移路径，表结构随版本重建

**决策**：每次破坏性变更直接使用新表结构，打开时 `CREATE TABLE IF NOT EXISTS`；不写 `ALTER TABLE`
补列或数据搬迁。0.7 表结构：`runs` 无 `parent_run_id`，`run_stages` 无 `attempts`/`retry_at`/
`retry_attempt`，`commands` 含 `due_at`/`priority`，另有 `events`/`run_leases`/`run_signals`；SQLite 使用
WAL 与 `busy_timeout`。

**理由**：语义已变时自动迁移会把错误的旧语义带进来；结构简单、测试可靠。

**代价**：升级需换新库文件；旧运行无法在新版本继续。

### D22. 运行租约 + 心跳

**背景**：快照 CAS 只能发现保存冲突，无法阻止两个驱动者交错推进同一 Run；进程崩溃后的恢复也需要区分
“无人驱动”与“别处正在驱动”。

**决策**：引擎驱动前 `claim_run(run_id, owner, lease)` 取得独占租约，驱动期间用心跳 `renew_run`
续约，停止时 `release_run`；认领失败抛 `RunLockedError`。`App` 的调度线程持续把租约已过期且无 pending
指令的 `running` 运行重新入队；租约由 `run_lease` 配置（默认 30，`None` 关闭）。

**理由**：把“谁在推进这个 Run”显式化，既防重复驱动，又让崩溃恢复从启动时一次性扫描变成持续回收，且
跨进程可用（SQLite `run_leases` 表）。

**代价**：每次驱动多一组租约读写与一条心跳线程；租约必须大于心跳间隔；`run_lease=None` 退化为单进程
语义，不防重复驱动。

### D23. 监听器默认隔离，strict 才传播

**背景**：事件监听器异常是否应让运行失败。

**决策**：`EventHooks` 默认记录日志并隔离监听器异常；`strict=True` 时在该事件全部监听器执行后重抛首个
异常。

**理由**：观察者不应改变执行语义；测试与调试需要显式 strict 才能断言监听器行为。

**代价**：默认模式下监听器 bug 不会暴露为运行失败，需要靠日志与 strict 测试发现。

### D24. 读取快速路径与前置校验

**背景**：大 `state`（数万键）让每次状态检查和事件轮询都付出全量读取成本；不可序列化状态此前只在保存时
失败。

**决策**：新增 `run_status`（只读状态）、`snapshot(include_state=False)`（跳过 state）、`events(limit=)`
存储层截断；每次 Stage 进入只做一次深拷贝。状态在 `create_run`/`inject`/保存前经 `check_state` 校验，
失败抛 `StateSerializationError`。控制面载荷用 `TypedDict` 描述。

**理由**：调度扫描与状态检查是热路径，不应与业务状态体积挂钩；前置校验把错误定位到写入点而非后续保存。

**代价**：`StateStore` 协议变宽（两后端都要实现）；`include_state=False` 的快照仅供只读检查，不能用于
保存。

### D25. Stage = 有序 Job 计划（0.7 收敛）

**背景**：Stage 是叶子节点时，“一个采集 Stage 里多个子任务（可串可并）”只能平铺成多个 Stage，或
用更重的执行结构表达；概念错位。0.4 引入 Job 层，0.7 把重试/超时/失败策略进一步下沉到 Job。

**决策（0.7 现状）**：

- `Stage` 只表达**有序 Job 计划**：`jobs` 是 `Job` / `JobGroup` 序列，可按声明顺序串行，也可通过
  `parallel(*jobs)` 分组并发；Job 集合构建期静态确定。
- `Stage` 只保留 `name`、`jobs`、`next_stages`、`policies`、`hooks`；**不再持有**
  `timeout`、`retry`、`on_error`、`retry_unfinished`，也不持有并发上限与执行后端。
- `Job` 持有 `timeout`、`retry: RetryPolicy`、`on_error: OnError`（`abort` / `skip`）、`hooks`；
  `required` 已删除。执行后端声明点见 D39。
- **失败语义**：`on_error="abort"` 时组内已启动的 Job 跑完、未启动的不再启动，后续组不启动、Stage 失败、Run 失败；
  `on_error="skip"` 时失败 Job 摘要记录为 `failed`，后续 Job / Stage 继续，Stage 仍可成功。
- **恢复**：只有一条机制——`StageSnapshot.partial_state` + 跳过已 `succeeded` 的 Job。暂停续跑、崩溃
  续跑与控制面 `retry mode="unfinished"` 复用该机制；`mode="all"` 清空 Job 摘要与 `partial_state`
  整段重跑。
- **非阻塞重试**：Job `backoff > 0` 在 App/FlowRegistry 驱动下持久化 `JobSnapshot.retry_at` /
  `retry_attempt`，Run 转 `queued` 并安排带 `due_at` 的 `START`；直接 `Engine.run` 保留阻塞退避。
- **可观测**：始终发 `job_started` / `job_retry_scheduled` / `job_finished` / `job_failed`，payload 带
  `on_error` 而非旧的 `required`。
- **state 合并**：并行 Job 写同一键按提交顺序合并（last-writer-wins）；失败 Stage 的 working 差异不
  提交，只保留 `partial_state` 与 `on_error` 写入。

**理由**：Stage 仍是唯一的持久化单元与状态契约单元；Job 是唯一的失败与重试边界。结构与策略正交：串并
靠 `jobs`/`parallel`，`timeout`/`retry`/`on_error` 是 Job 属性，并发上限是 `parallel(...)` 的组属性。
恢复语义收敛为一份快照数据，多类恢复共用一条路径。

**代价**：

- 并发上限写在组上、默认 `None`（全部同时启动）：想让某个并行组串行，必须显式 `max_workers=1`；
- Stage 私有线程没有全局背压，未设上限的组会同时展开组内全部 Job；
- 失败/中断多存一份 Stage state，大 state 场景写入放大；
- Job 超时无法强杀线程，只能标记失败并放弃该线程（与同步阻塞超时一致）；
- 0.7 的 Stage/Job 配置与 0.6 不兼容（Stage 级 `timeout`/`retry`/`on_error` 与 Job 的 `required` 全部移除）。

### D26. 类内 Job 与三层生命周期钩子

**背景**：Stage 子类此前只能引用模块级 Job，无法用 `self` 复用实例配置；同时 Flow / Stage / Job 的
执行边界缺少统一的可观测回调。需要在不增加第四套生命周期概念、不新增事件与快照字段的前提下，支持类内
方法与三层钩子，并让钩子参与执行与状态提交。

**决策**：

- **类内绑定与实例隔离**：`@job()` 可写在 `Stage` 子类体内。第一个参数名为 `self`、且函数按 MRO 函数
  身份或限定名属于该类的，在 `Stage` 实例化时用描述符绑定到实例；`staticmethod` 解包后不绑定，
  `classmethod` 构造期拒绝。每个 Stage 实例获得类体 `Hooks` 与全部 `Job` 的独立副本（包括模块级/无
  `self` 的 Job）。
- **冻结范围**：`Flow` 构建通过静态校验后只冻结 Stage 属性，再改属性抛 `FlowConfigError`。`Hooks` 不
  冻结，运行期可增删监听器。
- **`Hooks` 多监听器**：`on_start` / `on_end` / `on_error` 每槽支持多个监听器；叠加装饰器按注册顺序
  追加，构造参数接受单个可调用对象或其序列；同一槽位重复登记同一函数、非可调用、未知 kind 抛
  `FlowConfigError`。提供 `remove(kind, fn)` 与 `clear(kind=None)`；内部用锁保护的不可变元组 COW，
  每次触发取当前元组快照，修改只影响之后的触发。
- **严格异常**：删除 `strict` 开关。任一监听器抛错即停止该槽位剩余监听器，并向所在层传播，按既有失败
  路径处理（Job 走重试/失败，Stage 直接失败，Flow 使 Run 失败）。
- **统一执行链**：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件。`on_start` / `on_end` 监听器
  共享同一活 `Context`，前一个的写入对后一个可见；全部通过后写入随结果提交。`*_started` 在 `on_start`
  通过后、业务前发出；终态事件在 `on_end` 通过并提交后发出；`on_start` 失败时不发 `*_started`。
- **`on_error` 收尾**：只在最终失败/中断时触发一次，不在 Job 中间重试时触发；在失败快照提交与失败事件
  前执行，其状态写入随失败快照提交；自身异常只记日志，不覆盖原始错误，不重试也不再触发钩子；同一槽位
  失败时该槽位写入回滚。
- **Flow 也是执行环节**：`on_start` 仅首次运行触发（`resume` 不重触发），写入随运行提交；失败则 Run
  不执行任何 Stage 并以钩子错误落盘 `failed`（走 Flow `on_error`）。`on_end` 仅 `succeeded` 提交前
  触发，写入随成功提交；失败则把 Run 改为 `failed`（错误为钩子异常）并走 Flow `on_error`，不泄漏钩子
  写入。`on_error` 仅 `failed` 终态提交前触发，写入随失败提交；自身异常不覆盖原错误。`paused` /
  `cancelled` 不触发 Flow 钩子（取消不触发 `on_end`）。Flow 失败时错误参数是 `snapshot.error` 字符串。
- **入参**：Job / Stage 钩子拿活 `Context`（`job` / `job_attempt`：Job 内有效，Stage 级为 `None` / `0`）；
  Flow 钩子拿 `RunSnapshot`。
- **线程与异步**：Flow 钩子在驱动线程，Stage / Job 钩子在该 Stage 任务线程；`async def` 钩子复用引擎
  异步通道，不设独立超时。

**理由**：把 `on_start` / `on_end` 纳入执行链并允许提交写入，使钩子既能观察也能安全参与状态流转，失败可沿
既有失败路径恢复；`on_error` 仅终态触发避免中间失败导致重复副作用；Flow 钩子失败让运行终态明确且可
追踪。移除 `strict` 开关让错误行为唯一且可预测；多监听器与运行期增删满足组合与热更新需求；按实例复制
`Hooks` 与 Job 消除实例间共享可变状态。统一使用单层 `Hooks` 概念，不引入层子类或工厂。

**代价**：

- 钩子卡住会卡住该 Run（无独立超时）；同步钩子在业务/驱动线程上执行。
- 钩子写入随结果提交，用户需理解 `on_error` 写入同样进入失败快照；`on_error` 自身异常被隔离。
- `on_start` / `on_end` 失败会使本次尝试失败或使运行失败，且可能触发 `on_error`。
- Flow 构建后 Stage 属性不可改；运行期热更新只能通过修改 `hooks` 实例进行。
- 绑定按函数身份识别，同名但之后重新赋值的函数不会被绑定；不支持 `classmethod`。

### D27. 不新增 Stage 级 Run 层

**背景**：曾考虑在 Stage 与 Job 之间再抽象一层执行对象。需要判断：在 Flow = 流程、Stage = 执行阶段、
Job = 阶段内任务的模型下，是否还需要独立层级。

**决策**：

- **不新增** Stage 级 / Job 级 Run。`Run` 只表示**一条 Flow 的一次执行**（`run_id` /
  `RunSnapshot`）。
- 定义层保持三层：`Flow → Stage → Job`；阶段内的“一个或多个任务”由 `jobs=(...)` 串行、
  `parallel(...)` 并行表达。
- 执行实例保持为快照字段，而不是公开层：Stage 的进入记录在 `StageSnapshot.visits`，Job 的调用记录在
  `JobSnapshot.attempts`（含 `attempts` / `started_at` / `finished_at` / `error`）。
- 需要多条流程协作时，由宿主创建多个独立 Run；0.7 已无子 Run/父子 Run 层。

**理由**：

- **没有正交维度**：Stage 级 Run 等价于 stage visit，Job 级 Run 等价于 job attempt；两个已有状态字段
  已经覆盖，新增概念只是重命名。
- **生命周期成本**：新增一层会带来第四套 start/end/error 钩子、事件、快照字段、控制面与恢复语义，并让
  Flow / Stage / Job 钩子边界重新变得含糊。
- **命名冲突**：`run_id` / `RunSnapshot` / `RunStatus` 已是 Flow 执行；再造 Stage 级 Run 会让 “run”
  同时指向两个层级，贯穿存储、控制面与文档。
- **概念最小化**：三层定义 + 一支 Stage 计划已经足够，用户不需要学习第四种生命周期。

**代价**：

- 没有公开的“执行实例对象”；需要逐实例可观测时，只能读 Stage / Job 快照与事件，而不是拿一个 Run 句柄。
- 按条目动态展开需要在 Job 内显式循环或由宿主编排多个 Run；框架不提供统一 fan-out 语法。

### D30. 能力边界：保留项与 0.7 精简

**背景**：把 `scf-crawl-server1` 迁到 crawlflow 时，业务代码需要长流程采集的通用内核能力；同时 0.7
对 0.5/0.6 累积的能力按“是否有真实业务消费点”做了精简。

**0.7 保留的能力**：

- **执行后端**（最终声明方式见 D39）：`Flow(entry_executor=...)` 控制入口 Stage 的 thread/process 环境，
  `parallel(*items, max_workers=N, executor=...)` 让组拥有自己的线程/进程池；`Stage` 与 `Job` 不携带
  `executor`。禁止嵌套 process。进程池为内置 spawn 池（`process_workers` 服务入口 process Stage，
  `max_tasks_per_child` / `cancel_grace` 也作用于组池），子进程 runtime 局部、父进程独占持久化。process
  定义必须可按模块路径导入还原。入口 process Stage 在子进程执行整段 Stage，Job timeout 在子进程内生效；
  process Job 组的 Job 由父进程硬超时。
- **等待**：`ctx.wait(name, timeout)` 与 `control.signal_receipt(run_id, name, payload)` 持久化邮箱；
  `WAITING` 释放 worker 与准入槽位；信号可早到缓存，确认随 Job/Stage 成功提交，失败/中断后至少一次
  重投；超时抛 `WaitTimeoutError`，信号优先于超时。只提供原语，不内置业务登录/二维码/验证码实现。
- **资源清理**：`ctx.acquire(..., dispose=)` 与 `ctx.on_cleanup(fn)`，按 Run/子进程作用域 LIFO 清理；
  thread 作用域跨 `paused`/`waiting` 保留，终态/取消/`engine.close()` 时清理；process 作用域在子进程
  结束/挂起退出前清理，超时/强杀不保证。清理失败只记 `cleanup_failed`，不覆盖原错。
- **观测**：`ctx.emit` 追加 `custom` 事件；`EventHooks` 支持按事件名订阅（内置名与自定义名）；日志
  上下文 `run_id/stage/job/attempt` 传播到线程、Job、async 与子进程，并可用 `LogContextFilter` /
  `App(log_context=True)` 挂到标准 logging。
- **标识与调度**：Run 有不可变扁平 `labels: dict[str,str]` 与 `priority`；`run_id` 继续兼作幂等键。
  指令增加 `due_at` / `priority`，`claim_command` 只领取到期且 Run 为 `running` 的 `pending` 指令；
  Job `backoff > 0` 在 App 驱动下持久化 `retry_at`/`retry_attempt` 并转 `queued` 非阻塞重试；直接
  `Engine.run` 保留阻塞语义。准入由 `max_active_runs` + `label_limits` 在存储层原子判定。
- **控制面**：`ControlPlane.signal_receipt`、`runs_page(labels=...)`、载荷增加 `labels`/`priority`/`waits`；
  REST 接口提供信号路由、`label` 重复过滤与 `POST /api/v1/runs` 新字段；内置 `/ui` 单文件控制台。控制面鉴权仍由部署层
  承担（可通过 `api_router(auth=...)` 注入依赖）。
- **不在内核**：Flow 版本化/热部署多版本共存、通知 outbox/Webhook、Artifact 存储、跨主机分布式锁、
  控制面鉴权。（同存储内的资源租约簿记由 D35 补充；业务资源池与分布式调度仍由宿主承担。）

**0.7 精简删除项**（由 D32 取代，详见历史决策）：DAG 与 `entry` / `next_stages` / `next_limit`、子 Run
与父子级联、`visible_stages`、gevent 自动检测、Stage 级 `timeout`/`retry`/`on_error`/`retry_unfinished`
与 `required`、环回与 `ContractError`、`SubRunError`、Stage `SKIPPED` 状态。

**理由**：

- 这些能力都是“任何长流程服务”都会重复实现的基础设施，且不依赖具体采集业务；进入内核后业务只需组合
  `Stage`/`Job`/`Context`，不必各自造进程池、等待协议与调度循环。
- 进程隔离采用内置可控池而非只依赖外部脚本隔离：单机部署下可直接获得超时强杀、取消宽限与可观测回传，
  同时保持 runtime 局部、父进程单写入者的简单一致模型。
- wait/signal 用持久化邮箱而不是等待线程或临时状态：worker 可释放、进程可重启、信号可早到，且“至少一次”
  与 Job 重试语义自然对齐。
- 资源清理以作用域统一管理生命周期（清理失败与原始错误隔离，避免收尾问题掩盖真实失败）；同存储内的持久
  资源租约簿记由 D35 补充，跨主机分布式锁与业务资源池仍归宿主。
- 调度与准入放在存储层原子迁移而非只在 App 内存计数：多 App 共享同一 SQLite 时仍保证 `max_active_runs`
  与标签限流；延迟指令与非阻塞退避复用同一 `queued`/指令路径，避免额外的定时器系统。
- 精简掉无真实业务消费点的 DAG/子 Run/Stage 级重试后，定义层与执行层只剩 Stage 计划（串行后继 +
  `parallel` 组）与 Job 计划，文档、快照、控制面与测试显著收敛。

**代价**：

- **破坏性升级**：SQLite schema 随 0.7 再次调整（删列），0.6 数据库不可原地升级；自定义 `StateStore`
  需同步新协议；指令去重只针对 `pending`。
- **process 契约较重**：process 入口 Stage、process Job 组内的 Job 与钩子必须为可导入顶层定义；不支持嵌套进程与跨进程 runtime
  共享；超时/强杀时清理回调与未提交 partial 丢失；子进程会重复导入模块并承担 spawn 启动成本。
- **至少一次 wait 语义**：未确认信号在失败/中断后可能再次交付，业务需幂等；等待会引入 `waiting`/`queued`
  中间状态，调用方需要处理更多状态转移与 `run_resumed.reason`。
- **thread 作用域保留资源**：暂停/等待不销毁 thread runtime，资源占用持续到终态或取消；需要尽早释放应
  使用短作用域或 `try/finally`。
- **单机边界**：准入、延迟、进程池、协调器与 SQLite 事务只保证单机多进程；跨主机仍需外部调度与分布式锁。
- **Flow 内并发表达受限**：没有条件跳转或环回；并行后继只能写成 `parallel(...)` 组，需要多流程编排时由
  宿主编排多个 Run 承担。
- **不在内核的业务面**：Flow 多版本、outbox/通知、Artifact、跨主机分布式锁、控制面鉴权继续由宿主/部署层
  承担；同存储内的资源租约簿记见 D35。

### D31. 内置单文件控制台 `/ui`

**背景**：项目理念要求 App 启动后有前端可观察业务执行进度、异常与成功状态并人工干预（如重试）；早期
只有 JSON 控制面，观察与干预需要宿主自建前端。

**决策**（2026-12-16 修订：默认关闭、flow 识别、启动与实时节点图）：

- 在标准 REST 入口 `App.api_router` 上内置单文件控制台 `GET /ui`，**默认关闭**；需要时通过
  `App(..., ui=True)` 或 `App.api_router(ui=True)` 显式开启。`api_router(ui=None)` 继承 App 构造参数，
  显式 `ui=True/False` 覆盖；`ui_prefix` 可改路径，`ui_prefix=None` 也关闭；`ui` 非布尔值抛 `ValueError`。
- 不引入服务生命周期：`App.open()` 不启动 HTTP 服务，仍由宿主 FastAPI 挂载路由与负责鉴权；开关只决定
  是否注册 UI 路由。
- 页面零构建、零外部资源，原生 JS/CSS + 内联 SVG 只调用 `/api/v1` 标准 REST 接口；按实际部署路径与
  `ui_prefix` 推导 API 根。不引入 SSE/WebSocket，自动刷新用轮询且周期可选（1s / 2s / 5s / 暂停，默认 2s）。
- 顶部页签「运行 / 流程 / 运行图」+ 左侧运行列表（状态与 Flow 筛选，显示 `run_id`、Flow、状态、标签、
  更新时间与错误）：
  - 运行详情：Stage/Job 状态与错误/耗时、`state` 与最近 200 条事件；折叠的“注入 state”表单（按 key 合并、
    可选 `expected_version`）；失败 Stage 重试（`unfinished` / `all`）、暂停/恢复/取消、等待中发送 signal；
  - 流程页：Flow 列表 → 复用拓扑图组件静态展示 Stage 计划（含 `parallel` 组与 `max_workers`）、Stage 的
    Job 计划与最近运行；启动表单（Flow 必选、初始 `state`、折叠 `run_id`/`labels`/`priority`/`delay`）；
  - 运行图：按 `GET /api/v1/flows/{flow}` 返回的计划绘制 Stage 级 `next_stages` 拓扑；支持全局切换
    Stage / Job 视图（Job 级按 Stage 分组展示串行/并行关系）；节点实时状态、点击侧栏详情与允许的控制/只读
    辅助；Flow 未注册（计划 404）时按快照 Stage 平铺退化并提示。
- 不新增引擎语义：Stage 级控制仍只有失败重试（`unfinished` / `all`），不提供 Stage 级暂停/跳过/取消；
  Run 级新增启动入口与 state 注入表单均走 `/api/v1` 接口。计划详情复用标准接口
  `GET /api/v1/flows/{flow}`，不扩大公开 Python API（不新增 `Flow.to_dict`）。
- 不做登录鉴权：控制台复用 `api_router` 的可选 `auth` 依赖，未传 `auth` 时由宿主网关/中间件保护；
  默认关闭本身降低误暴露风险。

**理由**：观察、识别与基本干预是理念中的核心闭环，复用既有控制面即可低成本交付；单文件随包分发，不引入
Node 构建链或第三方前端依赖，保持核心零依赖；默认关闭避免无意暴露写操作接口；Stage 计划树规模小，
原生 SVG 分层布局足够清晰，无需图布局库。

**代价**：

- 未配置 `auth` 时控制台与控制面同样无鉴权，开启时必须置于网关之后；
- 页面靠轮询刷新，不适合高频大量运行或海量节点；复杂交互与实时推送仍由宿主自建前端承担；
- `ui.html` 通过 Python 包数据随 wheel 分发，CSP 需允许内联样式与脚本；
- 计划详情读取当前注册的 Flow 定义，历史运行对应的 Flow 未注册时只能退化展示。

### D32. 0.7 四层模型（精简重构；线性部分由 D33/D34 修订）

**背景**：0.5/0.6 累积了 DAG 边、子 Run、Stage 级重试/超时/失败策略、`visible_stages` 与 gevent 自动
检测等能力，但真实业务消费点很少。概念数量与运维/文档成本已经超过收益；期望 crawlflow 回到“执行流
编排基座”的清晰边界。

**决策**：

- **四层模型**：`App`（管理 Flow、worker、控制面与 UI）→ `Flow`（按声明顺序管理 Stage）→ `Stage`
  （管理有序 Job 计划与 `parallel` 组）→ `Job`（真实执行）。
- **Flow 严格线性**：删除 `entry`、`next_stages`、`next_limit`、DAG 拓扑计算（`dependencies` /
  `ancestors` / `descendants` / `unused` / `group_policies`）与环回；`_advance` 只取声明顺序中第一个
  `pending` Stage。`Flow.describe()` 只按声明顺序列出 Stage 与 Job。
- **Stage 配置收敛**：只保留 `name`、`jobs`、`policies`、`hooks`（执行后端声明由 D39 收敛到 `Flow` /
  `parallel`；`concurrency` 亦由 `parallel(max_workers)` 取代）。删除 Stage
  级 `timeout`、`retry`、`on_error`、`retry_unfinished`、`sub_run_policies`；删除 `StageStatus.SKIPPED`、
  `STAGE_SKIPPED` 与 `STAGE_RETRY_SCHEDULED`；`StageSnapshot` 删除 `attempts`/`retry_at`/`retry_attempt`。
  每次 Stage 进入只执行一次 Job 计划（单次 attempt per visit）。
- **Job 失败语义统一**：`on_error="abort" | "skip"` 取代 `required`；`abort` 在组内已启动的 Job 跑完、
  未启动的不再启动后终止 Stage 与 Run，`skip` 记录失败并继续。`timeout` / `retry` 只属于 Job。
- **删除子 Run**：删除 `ctx.spawn` / `ctx.join`、`RunServices.spawn/join`、`SubRunner`、`subrunner.py`、
  `parent_run_id`、`StateStore.children`、控制面 `children()`、HTTP `/children`、父子级联、join 线程容量
  守卫、`SUB_RUN_STARTED`/`SUB_RUN_FINISHED`、`SubRunError`。Run 之间互相独立。
- **删除 `ContractError`**：环回与契约检查已不存在；Job 返回值被忽略。
- **删除 `visible_stages`**：`App` 与 `ControlPlane` 不再过滤 Stage；删除 `descendants` 参数；所有 Stage
  对控制面可见。
- **删除 gevent 自动检测**：异步 Job/钩子在调用线程内新建 asyncio 事件循环，已处于运行中 asyncio 循环
  时抛 `CrawlflowError`；不再检测或适配 gevent monkey-patch。
- **保留能力不回归**：wait/signal 邮箱、清理回调、准入调度（labels/priority/delay/上限/非阻塞退避）、
  三层 hooks、事件时间线/订阅/strict/`ctx.emit`/`log_context`、Run 租约+心跳+孤儿回收、指令租约、
  Job 级续跑、内置 `/ui`、同步/异步双栈。

**理由**：

- **概念最小化**：四层模型直接对应使用者的心智模型；Stage 内并发用 `parallel` 组表达，跨流程编排由宿主
  创建多个 Run，无需在一个 Flow 内维持图调度与父子运行树。
- **失败与重试边界唯一**：Stage 单次进入、Job 自己重试与 `on_error`，`retry` 只重置失败 Stage 自身，
  语义容易解释、快照字段更少。
- **线性使恢复与重试简单**：失败 Stage 之后的 Stage 总是 `pending`，控制面 retry 无需追踪“下游/后代”；
  `partial_state` + 跳过已成功 Job 的 Job 级续跑覆盖所有恢复路径。
- **降低维护面**：删除无真实消费点的 DAG/子 Run/gevent/可见性配置后，源码、SQLite 表结构、控制面、
  测试与文档同步收敛，质量门禁（100% 分支覆盖、mypy strict、ruff、mkdocs strict）仍可维持。

**代价**：

- **破坏性迁移**：所有 0.6 的 DAG/子 Run/Stage 级重试/`required` 定义需要改写为线性顺序 + Job 级配置；
  旧 SQLite 库不可原地升级（见 [迁移备查](../guides/migration-notes.md)）。
- **能力边界收窄**：Flow 内不能并行多个 Stage 或按条件跳转/环回；需要时在 Stage 内用 `parallel` 组、
  Job 内循环，或由宿主编排多个独立 Run。
- **异步环境限制**：不再自动适配 gevent；在已有 asyncio 循环内同步驱动含异步 Job 的运行会失败，需改用
  同步实现或在工作线程驱动引擎。
- **控制面无隐藏能力**：`visible_stages` 删除后，所有 Stage/Job 对所有调用方可见，隔离需由部署层承担。

### D33. 线性 Stage 链改用入口 + `next_stages` 代码绑定（修订 D32；后继计划形式由 D34 修订）

**背景**：D32 线性化后 Flow 用 `stages=[...]` 列表声明顺序；但顺序本质上属于 Stage 之间的关系，使用者希望像
链一样直接在 Stage 声明里绑定后继，而不是额外维护一份有序列表。

**决策**：

- `Flow(name=..., entry=..., policies=(), hooks=None)`：删除 `stages` 参数；从 `entry` 出发沿每个 Stage 的
  `next_stages` 展开整条链并校验（重复 Stage 名、环、多后继均抛 `FlowConfigError`）。
- `Stage.next_stages` 默认空（叶子）。可写成类内方法 `def next_stages(self): return (Next,)`
  （构建期延迟求值，支持前向引用）、类属性或构造后的实例属性赋值；值为单个目标或序列，目标按
  `as_stage` 规范化为 `Stage` 实例或 `Stage` 子类（D37 进一步移除了普通可调用对象包装与 `@stage`）。
- 仍是**严格线性链**：每个 Stage 至多一个后继，无分支、环回或跳过；D32 其余结论（四层模型、Stage/Job
  配置收敛、删除子 Run/旧 DAG/gevent 等）不变。
- 引擎、快照与控制面仍基于解析后的有序 `Flow.stages`，行为不变。

**理由**：顺序与 Stage 定义就近绑定，无需字符串名注册表或单独的有序列表；构建期解析结果等价于原
`stages` 元组，校验全部前移到构造期。

**代价**：Flow 构造期多一次链遍历与环/多后继校验；已有 `Flow(stages=[...])` 写法需改为入口 + `next_stages`。

### D34. `next_stages` 改为与 `jobs` 一致的值计划，并发上限落在 `parallel(...)` 组（修订 D33）

**背景**：D33 的单一后继与方法形式让 Stage 关系仍是一串顺序执行；使用时希望后继计划与 Job 计划同构：
元组即串行、`parallel(...)` 即并行，并且并发上限与 `Executor` / `Policy` 一样使用 `max_workers` 命名，
且不再分散在 Stage 属性上。

**决策**：

- `next_stages` 必须是**值**：单个 Stage 定义、元组（按声明顺序串行）、`parallel(...)` 组（并行）或
  它们的混合元组。方法形式（类体内 `def` / `staticmethod` / `classmethod`）抛 `FlowConfigError`；
  前向引用通过先定义后引用，或构建前对实例属性赋值解决。
- `parallel(*items, max_workers=None)` 多态：全部为 `Job` 时返回 `JobGroup`；全部为 Stage 定义时返回
  `StageGroup`；两者共享 `Group[T]` 基类（条目字段 `items`、非空与 `max_workers` 构造期校验）；混合两者抛 `FlowConfigError`。
- 并发上限属于**组本身**：`max_workers=None`（默认）同时启动组内全部条目，正整数封顶，`1` 退化为声明
  顺序；Job 组与后继组语义一致。Stage 不再有 `concurrency` / `max_workers` / `next_stage_max_workers`
  属性。组内每个后继分支继续展开自己的后继，整组完成后才进入该组的后续计划；同一并行组内每个 Stage
  占用一个名额直到其活动 Stage 结束；同一 Flow 内 Stage 仍唯一、不能成环或重复引用。
- `Policy.max_concurrency` 不变，仍表示协调许可容量，与组的 `max_workers` 是两回事。
- 某 Stage 失败后不再启动任何新 Stage（包括其他分支）；在飞兄弟跑完后 Run 收尾为 `failed`，未启动的
  Stage 保持 `pending`。就绪 Stage 存在未满足等待时，Run 进入 `waiting` 并暂不启动其他就绪 Stage。
- `Flow.describe()` 按计划输出后继，例如 `next=(parallel[2](a, b))`，未设上限的组显示 `parallel[all]`。

**理由**：两种计划同构，学习和维护成本最低；值形式让依赖显式、构建期可完整校验，不再依赖运行期方法
调用；上限与组绑定，复用一个 `parallel(...)` 就能同时表达“哪些并发”和“并发多少”，命名也与
`Executor` / `Policy` 一致。

**代价**：D33 的方法形式失效（破坏性变更）；Stage 声明顺序影响可读性，前向引用需构建后赋值或在实例上
组装；未写 `max_workers` 的组会同时启动全部条目，需要串行时必须显式写 `1`；并行后继允许同一 Run 同时
运行多个 Stage，失败、等待与续跑语义需按“分支 + join”理解。

### D35. 分层资源作用域、ResourceRef/Resolver 与持久资源租约

**背景**：长驻服务需要管理 session、浏览器、文件句柄等不可序列化活对象：既要在续跑或另一进程重建，又要
按实际生命周期释放，还要在同一存储上协调多个运行/进程对同一外部资源的独占使用。现有单一 Run 作用域与
`ctx.acquire` 无法表达 Job 尝试级释放、跨 Run 共享与可落盘引用。

**决策**：

- **三级 `ResourceScope`**：`run`（默认，每 Run 一个，写入 `ctx.runtime`）、`task`（每个 Job 每次尝试独立
  作用域，尝试结束 `finally` 强制 LIFO 清理）、`app`（App 持有，经 `Flow.build(app_scope=)` / Engine /
  `FlowRegistry` 注入，跨 Run 共享，`App.close()` 在排空执行器后清理）。实现集中在
  `crawlflow/resources.py`，替代引擎内部 `_RuntimeScope`；`ctx.acquire(..., scope=)` 与 `App.resources`
  暴露作用域；作用域关闭后拒绝获取，构建期间关闭会释放刚创建的值。
- **可序列化句柄**：`ResourceRef(kind, id, meta)` 冻结 dataclass，构造与 `from_dict` 校验非空字符串与
  JSON 可序列化 meta，拒绝未知键。resolver 按 kind 注册到模块级注册表（每 kind 唯一，重复/未注册抛
  `ResourceError`），可选 `verify(ref, value)` 身份校验与 `release(ref, value)`；`ctx.resolve` 按
  `resource:<kind>:<id>` 在所选作用域缓存，校验失败先尽力释放并抛 `ResourceStaleError`，关闭作用域时释放
  租约与资源，释放失败聚合为 `ResourceError`。
- **持久化资源租约**：`StateStore` 新增 `claim_resource` / `renew_resource` / `release_resource` /
  `resource_lease` / `resources`，内存与 SQLite（`resource_leases` 表，`BEGIN IMMEDIATE` + upsert 条件）
  语义一致：未过期他主不可抢占、过期可接管、同 owner 保留 `acquired_at`、owner 匹配才释放/续租。
  `ctx.resolve(..., lease=)` 解析成功后经 `LeaseKeeper` 申请租约并启动守护线程按约 `ttl / 3` 续租，
  冲突时尽力释放已解析对象并抛 `ResourceLeaseError`；process 子进程禁用持久租约（`ResourceError`）。
- **清理失败可见**：作用域清理失败继续其余项并追加 `cleanup_failed` 事件（Job 任务作用域附带
  `job` 与当前 Stage 名）；清理失败不覆盖原始错误、不改变 Run 终态。

**理由**：活对象不能进入快照，句柄 + resolver 让 `state` 保持可序列化并支持跨进程重建；作用域与实际生命周期
一一对应（Run 保留、Job 尝试释放、App 共享），避免资源泄漏或过早销毁；租约建立在现有存储 CAS 上，零外部
依赖即可在单机多进程内独占资源。

**代价**：

- resolver 与 process 回调必须可按模块路径导入；每 kind 只能一个 resolver，动态多 resolver 需自行分派。
- 租约只保证同一 `StateStore` 内的簿记，不提供跨主机 fencing、强制回收或业务资源健康检查；过期接管后的
  外部清理仍由宿主负责。
- 进程子进程不能申请持久租约；超时/强杀时清理与租约释放不保证，需要短 TTL 或宿主清理。
- 新增 3 个错误类型与 5 个存储协议方法，自定义 `StateStore` 与 `EventHooks` 需同步实现/转发。

### D36. App 生命周期收口与单进程维护任务运行器

**背景**：长驻服务需要在进程退出或重载时按确定顺序停止执行并释放资源，同时把租约扫描、缓存刷新等轻量维护
任务纳入同一个可停止、可观测的生命周期，而不引入外部调度系统。

**决策**：

- **关闭顺序**：`App.close(timeout=5.0)` 先置停止事件并取消本进程仍活跃的 Run，再等待全部后台线程（调度、
  worker、维护任务）退出；若超时仍有线程存活，抛 `RuntimeError` 且不释放任何资源（可重试）。线程全部退出后
  才依次排空自建 `Executor`、关闭 `FlowRegistry`（含引擎 Run 作用域与 `LeaseKeeper`）与 App 作用域，并复位
  打开状态；再次 `open()` 会重建自建 `Executor` 与 App 作用域并重启维护任务，外部传入的 `Executor` 由宿主管理。
- **维护任务**：`App.add_maintenance(name, fn, *, interval, run_immediately=False)` 仅允许在未打开时注册
  （已打开抛 `RuntimeError`；名称非空且唯一、可调用、`interval > 0` 且非 `bool`，否则 `ValueError`）。
  `open()` 为每个任务启动独立守护线程 `crawlflow-maintenance-<name>`，串行调用 `fn(stop_event)` 且不重叠：
  `run_immediately=True` 先执行一次，每次执行结束等待 `interval` 秒；异常只记日志不中断循环；`close()` 置停止
  事件并等待线程退出。

**理由**：先停线程/取消 Run 再排空执行器后才销毁 App 作用域，避免在途任务访问已关闭资源；关闭失败时拒绝
释放资源并保留重试机会，比“强行清理留下悬挂线程”更可靠；维护任务复用 App 停止事件与线程管理，宿主无需
额外部署调度器。

**代价**：

- 任务或 worker 卡住会使 `close()` 超时失败，需要宿主提供协作式 `stop_event` 检查或缩短阻塞时间。
- 维护任务与 worker 同进程、无跨副本互斥；多副本或跨主机维护仍需宿主部署层承担。
- 关闭后的 `App` 需要重新 `open()` 才能使用新作用域；外部传入的 `Executor` 不会由 `App` shutdown。

### D37. 收敛 Stage 定义入口：移除 `@stage` 与可调用对象直传（修订 D33/D34）

**背景**：Stage 同时存在 `Stage` 子类（类内 `@job` 方法）、`Stage(jobs=...)` 显式构造、`@stage` 单 Job
简写，以及把普通函数/可调用对象直接作为 `Flow(entry=...)` 或 `next_stages` 目标自动包装为 `FunctionStage`
等多种入口。它们表达能力重叠且语义不直观（函数看起来像函数，实际是 Stage 节点；外部构造的 Stage 实例
还可事后赋值 `next_stages`），用户反馈“函数式语义不好理解，只保留类的方式更好”。

**决策**：

- 删除 `@stage` 装饰器与 `FunctionStage` 类，并从顶层导出移除 `stage`、`FunctionStage`；`function stage`
  语义不再存在；
- `Flow(entry=...)`、`Stage.next_stages` 与 `parallel(...)` 的 Stage 目标只接受 `Stage` 实例或 `Stage`
  子类；普通函数、可调用对象或 `Job` 直接传入抛 `FlowConfigError`；
- `as_stage` 保留，只做 `Stage` 实例 / `Stage` 子类（无参实例化）规范化；
- 保留类内 `@job`、独立函数 `@job` 与 `Stage(jobs=...)`：`Stage` 子类是推荐写法，`Stage(jobs=...)` +
  `@job` 用于按配置动态拼装、测试与复用单 Job；`parallel(...)` 继续同时服务 Job 组与 Stage 后继组；
- 示例与文档主推类式 Stage；测试内部可用基于 `Stage`/`Job` 的辅助函数替代旧装饰器。

**理由**：Stage 子类让 `name` / `jobs` / `next_stages` / 钩子与四层模型一一对应，阅读顺序自然；删掉重叠入口
后校验与错误语义更单一（不再有“函数被推断为 Stage”与 `FunctionStage` 特例），也减少概念与文档分叉。

**代价**：

- 破坏性 API 变更：`from crawlflow import stage`、`FunctionStage`、`Flow(entry=fn)` 与 `next_stages` 中
  的函数/可调用对象目标都需改写（见 [迁移备查](../guides/migration-notes.md)）；
- 单 Job Stage 需写一个 `Stage` 子类或 `Stage(name=..., jobs=(job,))`，比 `@stage` 略多样板；
- 需要小心 `Stage.next_stages` 的前向引用：同类式定义中目标 Stage 需先定义或先构造实例再赋值。

### D38. `parallel` 组拥有同构执行池，`max_workers` 即池容量（修订 D30/D34，已由 D39 修订）

> 实施状态：D39 已移除 `Stage.executor` / `Job.executor` 与“组内成员后端同构”校验，仅保留组拥有自己的线程池/进程池与 `max_workers` 即池容量。以下为 D38 当时决策记录。

**背景**：`parallel(...)` 的 `max_workers` 此前只是组内并发上限：Job 组每次执行新建裸线程，process Job
却仍受 `Executor.process_workers`（默认 1）限制，组 `max_workers` 与进程池容量错位；process Stage 内显式
`Job(executor="thread")` 被接受但无效；组内混合后端无校验。期望模型是：Stage/Job 选择 thread 或 process
作为隔离方式，`parallel` 的 `max_workers` 是该组线程池或进程池的容量。

**决策**：

- `parallel(*items, max_workers=None, executor=None)` 与 `Group` 新增 `executor`（`Backend` 或同名字符串，
  构造期归一化）；`executor` 决定组池类型，`max_workers` 是池容量（`None` 时等于待运行条目数，`1` 退化为
  声明顺序）。组内后端必须同构：成员有效后端混合、组 `executor` 与成员显式后端冲突、Stage 后继组内 Stage
  `executor` 不一致，均在构造期 / `Flow` 构建期抛 `FlowConfigError`。
- 组拥有自己的池并在组执行结束后销毁：Job 组在 `_run_group` 每次执行时创建 `ThreadPoolExecutor` 或
  `ProcessPool`（`max_workers=1` 时 thread 组串行内联、process 组为容量 1 的进程池）；Stage 后继组池按 Run
  缓存在 `_RunState.pools`，Run `_settle` 或 `Engine.close()` 时销毁。组 process 池沿用 `Executor` 的
  `max_tasks_per_child` / `cancel_grace`，不再受 `Executor.process_workers` 限制；`Executor` 全局进程池只
  服务独立 `Stage(executor="process")` 与串行 `Job(executor="process")`。
- 收紧嵌套与覆盖规则：process Stage 内显式 process Job、process 组与显式 `Job(executor="thread")` 均在
  构建期拒绝；process Stage 内的默认 Job 组在子进程内使用线程池。process 组内成员与钩子在 `Flow` 构建期做
  pickle 校验。
- thread Stage 内的 `Job(executor="process")` 与 `parallel(..., executor="process")` 组分别保留“单 Job 串行
  进程执行”与“组内进程池并行”路径，二者语义统一为父进程侧按 Job `timeout` 硬超时、Job 级重试在父进程驱动。

**理由**：把隔离方式（thread / process）与容量（池大小）放到同一声明点，组与池一一对应；并发账目不再
跨层错位（组设 `max_workers=2` 就真的最多 2 个线程或 2 个子进程）；混合后端与无效后端组合在构建期暴露，
而不是运行时静默串行或无效。

**代价**：

- 组内不能混用 thread 与 process Job；需要混用只能拆成多个组。
- 每次 Job 组执行新建并销毁池（process 组有 spawn 启动开销）；需要高频短任务时由宿主控制组粒度。
- 破坏性校验：此前合法的“process Stage 内显式 `Job(executor="thread")`”以及隐式混合后端的组现在会构建期失败；
  组 process 任务不再受 `Executor.process_workers` 兜底，容量完全由组 `max_workers` 决定。

### D39. 执行后端声明收敛到 `Flow.entry_executor` 与 `parallel.executor`（修订 D25/D30/D38）

**背景**：D38 引入组 `executor` 后，`Stage.executor` 与 `Job.executor` 变成冗余声明点：Stage 后继组已经由
`parallel(executor=...)` 指定池类型，Stage 自身再写 `executor` 容易与组冲突；Job 继承 Stage / 组的规则也增加
“成员同构、混合后端”这一层校验，却与“默认一个 Flow 单进程单线程、需要隔离时才显式分组”的初衷偏离。

**决策**：

- **删除 `Stage.executor` 与 `Job.executor`**（构造函数、`@job`、配置字段与文档一并移除）。执行后端只在两处声明：
  - `Flow(name=..., entry=..., entry_executor=None)`：只控制**入口 Stage** 的执行环境；`None` 默认 `thread`，
    `"process"` 时入口 Stage 整次尝试沿用 `Executor.run_process`（全局进程池 `process_workers`）在 spawn 子进程
    执行；**不继承**给入口 Stage 的后继。
  - `parallel(*items, max_workers=None, executor=None)`：组拥有自己的线程池或进程池；`executor=None`（默认）
    归一化为 `thread`，`max_workers` 即池容量（`None` 等于待运行条目数，`1` 退化为声明顺序）。组内成员不再
    单独声明后端，因此也不存在成员同构/混合后端校验。
- **未分组即默认线程**：入口 Stage、串行元组后继、串行 Job 均在当前/默认线程执行；需要线程池/进程隔离时用
  `parallel(executor=...)` 分组，需要隔离整个入口 Stage 时用 `Flow(entry_executor="process")`。
- **嵌套 process 校验移入 `Flow` 计划树**：`Flow` 构建期携带执行环境上下文遍历计划树；入口环境来自
  `entry_executor`，入口后继默认回到 `thread`，`StageGroup` 把自身 `executor` 环境传给成员及其子树。
  process 环境内出现 process Job 组或 process Stage 组均在构建期抛 `FlowConfigError`（spawn 子进程不能再
  派生 daemon 子进程）；process 环境内的 thread/默认组在子进程内使用线程池。process 入口 Stage 与 process
  Job 组的定义（函数/Job/钩子）做 pickle 可还原性校验。
- **池归属不变**：Job 组每次 `_run_group` 建池并在组结束销毁（`max_workers=1` 时 thread 组串行内联、process
  组建容量 1 进程池）；Stage 后继组池按 Run 缓存在 `_RunState.pools`，Run 收尾或 `Engine.close()` 销毁；组
  process 池复用 `Executor` 的 `max_tasks_per_child` / `cancel_grace`。`Executor` 全局进程池只服务
  `entry_executor="process"` 的入口 Stage。
- **计划接口同步**：`GET /api/v1/flows/{flow}` 顶层新增 `entry_executor`；Stage 载荷不再有 `executor`；Job 步骤
  不再有 `executor`；Job 组与 Stage 组载荷/计划节点保留组 `executor` 与 `max_workers`。

**理由**：同一组/同一环境只保留一个事实来源，消除“Stage/组/Job 三处都写 executor 且可能互相冲突”的冗余；
默认路径保持单进程单线程，隔离通过显式分组或入口环境声明，心智模型与池容量账目一致。

**代价**：

- 破坏性 API 变更：`Stage(executor=...)`、`Job(executor=...)`、`@job(executor=...)` 移除；原先“整段 Stage 进程
  隔离”改用 `Flow(entry_executor="process")` 或把 Stage 放进 `next_stages = parallel(..., executor="process")`；
  原先“单 Job 进程隔离”改为把该 Job 放进 `parallel(Job(...), executor="process")` 组。
- 入口 process Stage 不继承给后继：需要连续多段进程隔离时，需用 process Stage 组表达后继分支，或拆成多个 Run。
- process 入口 Stage 依赖全局入口进程池；并行多入口 Run 的进程数由 `Executor.process_workers` 限制。

### D40. Flow 计划树收口为 `FlowPlan`（`crawlflow/plan.py`）

**背景**：计划树此前由 `flow.py` 编译、校验和描述，但 `engine._ready_stages` 与
`control/rest._flow_plan_payload` 分别读取 `Flow._plan` 并各自遍历/解释节点；计划节点形状一调整，
Flow、Engine、FastAPI 适配器要同步修改，`_plan` 实际上成了跨模块接口。就绪判定是纯计算，却只能通过
运行引擎与线程调度间接覆盖。

**决策**：

- 新增 `FlowPlan`（`crawlflow/plan.py`）持有编译后的计划树、Stage 顺序与索引、节点索引、归一化后的
  `entry_executor`；构造时完成计划编译、Stage 定义复核、执行环境（嵌套 process / pickle）校验并冻结
  Stage。`Flow` 仍是唯一对外定义入口，保留原接口并新增只读属性 `plan`。
- `FlowPlan` 接口：`entry_executor`、`stages`、`stage(name)`、`index_of(name)`、`describe()`、
  `ready(snapshot, running)`、`payload()`；组包含的 Stage 名遍历由 `plan.group_stage_names` 提供。
- `Engine` 就绪判定改为 `flow.plan.ready(snapshot, run_state.running)`，不再读取 `_plan`；
  `control/rest.py` 直接返回 `flow.plan.payload()`，删除计划节点/载荷遍历代码；`_ChildFlow` 仍只服务
  prepared Stage 执行路径，保持最小视图。

**理由**：计划语义集中在单一模块；Engine 与控制面适配器不再依赖计划树内部结构，计划节点形状调整只影响
`plan.py`；就绪判定通过小接口成为可直接测试的纯接口。

**代价**：

- 内部模块与导入调整；计划节点类型从 `crawlflow.flow` 移至 `crawlflow.plan`（未在顶层导出）。
- `Flow` 构造期策略/钩子校验先于计划编译与校验，多个错误同时存在时的报错顺序可能与旧实现不同，但校验
  集合与错误类型不变。

## 已被取代的历史决策

以下决策仅用于追溯，其中描述的接口/模型在 0.7 已删除，不应作为现状参考：

- **D3. 校验过的 DAG，而非线性链（0.3）**：曾被 0.5 的 `next_stages` 边书写方式修订（D29）。0.7 已
  完全删除 DAG 调度：现行 `next_stages` 是元组串行 / `parallel` 组并行的值计划，见 D34。
- **D7. Stage 级重试、超时与失败策略（0.3–0.6）**：0.7 将 `retry` / `timeout` / `on_error` 全部下沉到
  Job，Stage 不再持有这些配置也不再有 Stage 重试循环；失败策略统一为 Job `on_error="abort"|"skip"`，见
  D25/D32。
- **D8. 同步/异步双栈与 gevent 检测（0.3–0.6）**：0.7 删除 gevent 运行时检测与内联事件循环分支；保留
  同步/异步双栈，异步在调用线程内新建事件循环，已运行的 asyncio 循环中拒绝执行，见 D32。
- **D10. 0.3 的边界与验收（历史）**：0.3 的验收模拟流程包含 DAG 并行与子 Run；0.7 的验收流程改为 Stage
  计划（`wait_gate → prepare → grab_* → finish`）、`prepare` 内并行 Job 组、共享限速、暂停→注入→恢复
  与事件游标拉取（见 `tests/test_acceptance.py`）。
- **D15. 子 Run 取代内置 FanOut（0.3–0.6，已删除）**：曾以 `ctx.spawn`/`ctx.join` 与 `parent_run_id`
  实现条目扇出。0.7 删除子 Run 及其父子关系、级联、存储/控制面接口与事件；Run 之间互相独立，见 D32。
- **D19. 环回即“返回已声明 Stage 名”（0.3–0.6，已删除）**：0.7 删除 Job 返回值环回与分支目标校验，
  Job 返回值被忽略；`ContractError` 与 `_branch_target` 一并删除，见 D32。
- **D28. 移除 `requires` / `provides` 状态契约（0.5）**：0.5 已删除状态契约与并行同键写冲突检测，`state`
  统一为普通字典（last-writer-wins）。0.7 进一步删除仅存的 `ContractError`（原用于环回目标校验）。该
  决策的“纯字典 state”仍为现状。
- **D29. 前向边 `next_stages` 字符串名 + 必需 `entry` 元组（0.5–0.6，已删除）**：0.5/0.6 的 DAG 边模型、
  `next_limit`、`unused` 与不可达 Stage 的 `skipped` 标记已删除；`StageStatus` 不再有 `skipped`。现行
  `next_stages` 是 D34 确立的值计划，不按字符串名解析，也没有 DAG 拓扑。
