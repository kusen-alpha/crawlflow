# 关键决策

本页记录设计决策及其代价。决策来自对采集场景的抽象与 2026-12 的 0.3 重构评审。

## D1. 独立产品，与 pcrawl 平行

**背景**：评估把流程编排并入 pcrawl，或单独成库。

**决策**：crawlflow 独立发布，pcrawl 保持不变；未来可按需适配，不共享内核。

**理由**：pcrawl 是“任务队列 + 请求队列 + 执行模式”，面向抓取调度；crawlflow 是“粗粒度业务阶段 + 共享状态 + 续跑”，面向单任务内部步骤。抽象层级与生命周期不同，合并会让两边语义都变模糊。

**代价**：两库各自维护；组合由使用方在 Stage 内完成。

## D2. 嵌入式库，控制面可选

**背景**：是否需要独立服务承载执行。

**决策**：核心是嵌入式库；HTTP 控制面是可选组件，规则在 `ControlPlane`，FastAPI 是唯一内置薄适配。

**理由**：采集任务寄生在宿主进程里；独立服务会引入部署与网络开销，宿主本来就拥有调度与凭据。

**代价**：宿主自行决定 worker 形态与进程模型。

## D3. 校验过的 DAG，而非线性链（0.3 推翻旧决策）

**背景**：0.2 只做线性链，真实采集链路（采集与上传并行、按上游扇出）表达不了。

**决策**：`Flow` 是 DAG，边来自 `depends_on`：`None` 保持声明顺序，`()` 无依赖可并行，元组显式上游。构建期校验未知依赖、环、并行 `provides` 冲突、`requires` 提供者必须是祖先。

**理由**：既满足“先后次序”，又允许显式并行，且大部分现有流程写成列表仍是线性的，迁移成本低。

**代价**：调度、失败、续跑语义都比线性链复杂；拓扑错误需在构建期而非运行期发现。

> 0.5 起并行 `provides` 与 `requires` 祖先校验已移除，见 D28；`depends_on` 也已删除，改为前向边
> `next_stages` + 必需 `entry`，见 D29。

## D4. 粗粒度 Stage + 双区 Context

**背景**：Stage 粒度可以是一次 HTTP 调用，也可以是业务步骤。

**决策**：Stage 对应粗粒度业务步骤；`Context` 分 `state`（可序列化、持久化）与 `runtime`（活对象、不持久化）。

**理由**：细粒度建模会把请求级重试、限速重新引入；双区让 session/浏览器有明确归属。

**代价**：使用方必须区分可序列化值；资源需通过 `ctx.acquire` 获取。

## D5. 状态与执行分离，干预走指令或快照

**背景**：控制面的重试/恢复可以直接执行，也可以写队列由 worker 执行。

**决策**：查询与状态转移（pause/resume/cancel/inject）直接 CAS 快照；需要“重新执行”的动作用指令：`retry` 与 `resume` 都入队 `start`，由 worker 认领后 `engine.resume`。

**理由**：HTTP 请求不承载长耗时执行；指令持久化后控制面与 worker 可分离；暂停/取消只需写状态，因为引擎是协作式的。

**代价**：宿主必须运行 worker；存在“指令已入队但暂无人执行”的中间态。

## D6. 快照 + 全量事件

**决策**：快照提供状态权威视图；事件时间线提供审计与游标消费；`max_events_per_run` 控制保留。

**理由**：控制面要“现在是什么状态”，运维要“发生过什么”，形态不同分表最直接。

**代价**：事件表是主要增长项。

## D7. Stage 级重试、超时与失败策略

**决策**：框架提供 `RetryPolicy(max_attempts, backoff)`、`timeout`、`on_error=abort|skip`；每次重试从同一快照 `state` 出发。

**理由**：所有采集阶段都要这些横切语义；统一实现保证事件、快照一致。

**代价**：重试要求副作用幂等；同步超时无法强制杀线程。

## D8. 同步/异步双栈与 gevent 检测

**决策**：两种 Stage 都可写；默认私有 asyncio 循环线程，检测到 gevent monkey-patch 时切换为调用线程内联事件循环。

**理由**：设计期 spike 发现 gevent 下私有循环线程会阻塞 hub 死锁；运行时检测省去宿主配置。

**代价**：gevent 下不能在已有运行的 loop 内同步调用引擎。

## D9. Python >= 3.10

**决策**：要求 Python 3.10+；server1（3.8）升级后再接入。

**理由**：现代类型、`X | Y`、枚举与工具链依赖 3.10；兼容 3.8 显著增加噪声。

**代价**：server1 需升级镜像并为 cp310 重建离线 wheel。

## D10. 0.3 的边界与验收

**决策**：0.3 不做调度中心、Web UI、鉴权、分布式执行与 Redis 后端。验收标准是**一条覆盖全部能力的模拟流程**：DAG 并行 + 子 Run 并发 + 限速 + 暂停→注入→恢复 + 事件游标拉取，端到端跑通（见 `tests/test_acceptance.py`）。server1 实跑迁移推迟。

**理由**：先证明内核在完整链路上的价值，再决定扩展；控制面无鉴权的安全边界在部署文档中明确。

**代价**：调度、鉴权、跨进程限速由宿主补齐。

## D11. 取消走快照 CAS，不走指令队列

**决策**：`ControlPlane.cancel` 直接把运行 CAS 写为 `cancelled`；引擎在下次 `checkpoint` 或保存快照时感知。

**理由**：取消语义是“尽快停并保留已保存进度”，不必排队等 worker；复用 CAS 保证与在途写入互斥。

**代价**：粒度为 Stage 边界/`checkpoint`；在途 Stage 产物丢弃，续跑时重跑。

## D12. 事件钩子做成 Store 包装器

**决策**：`EventHooks` 包装任意 `StateStore`，在 `append_event` 后通知监听器；引擎、控制面、worker 共用同一包装器。监听器默认**隔离**：异常只记日志，`strict=True` 才在该事件全部监听器执行后重抛首个异常。

**理由**：事件由多方写入，只有存储层是共同汇聚点；包装器不改任何组件契约；观察者（指标、推送）不应改变执行语义。

**代价**：宿主需把包装器替换原始 store；监听器在写路径同步执行，必须轻量；默认隔离会把监听器 bug 静默吞掉，需用 strict 测试。

## D13. 指令租约在认领时惰性回收

**决策**：`command_lease` 配置后，`claim_command` 先回收过期 `claimed` 再取新指令；不新增字段、不加后台线程。`complete_command` 以 `worker_id` 校验归属，租约丢失的 worker 抛 `CommandError`。

**理由**：惰性回收无额外线程与调度假设，两后端一致；归属校验防止失联 worker 覆盖已被接管的结果。

**代价**：租约必须大于正常执行时长，否则重复执行；完成失败时调用方必须放弃写入结果。

## D14. 多 Flow 用注册表而非全局单例

**决策**：`FlowRegistry` 持有 Flow→Engine 映射并缓存引擎；无进程级全局注册表。

**理由**：全局单例把测试与多 store 场景耦合；显式实例让宿主控制生命周期与存储绑定。

**代价**：宿主持有注册表并调用 `close()`。

## D15. 子 Run 取代内置 FanOut（0.3）

**背景**：0.2 有 `FanOutStage` + `stage_items` 逐项检查点，只能处理构建期已知条目，且另有一套状态表与事件。

**决策**：删除 FanOut，条目扇出改为运行时 `ctx.spawn` 子 Run + `ctx.join`。子 Run 是完整 Run，失败是数据。

**理由**：动态条目（来自上游结果）无法在构建期枚举；复用同一套 Run/快照/事件/控制面语义，概念更少。

**代价**：父 Stage `join` 占用执行器线程；需要 `SubRunner`（`App` 提供），单引擎不能跨 Flow 扇出。

## D16. 固定大小执行器 + join 容量守卫（0.3 加固）

**背景**：池可以自动扩容，也可以固定；固定池下父等子可能死锁。

**决策**：`Executor` 固定线程数（默认 8），不自动扩容；父 Stage 阻塞在 `join` 时占一个线程。执行器最多允许 `max_workers - 1` 个并发 `join`，达到上限时 `ctx.join` 立即抛 `SubRunError`；`ctx.join(timeout=...)` 提供等待上限。

**理由**：自动扩池在“父等子、子排队”时会把等待放大成无界线程；固定池行为可预测、资源可控。容量守卫把潜在死锁转成显式失败，`timeout` 把无限等待转成可重试错误。

**代价**：同时阻塞的父 Stage 数仍必须小于池大小；容量不足会让父 Stage 失败而非排队等待，使用方需自行限流（分批 spawn/join）。

## D17. 协调器进程内

**决策**：`Coordinator` 随执行器创建，实现 `min_interval`/`max_concurrency`/`exclusive`；不引入 Redis 等外部依赖。

**理由**：单机部署是当前边界；进程内实现零依赖、实现简单。

**代价**：多进程部署各算各的，不保证全局限速；跨进程限速需宿主自备。

## D18. 暂停/注入是快照操作，执行协作式响应

**决策**：`pause`/`resume`/`cancel` 直接 CAS 状态并级联子 Run；`inject` 合并快照 `state` 并发 `state_injected`。Stage 只在 `ctx.checkpoint()` 或边界响应。

**理由**：控制面与执行解耦；不需要暂停线程或信号；与跨进程 worker 模型一致。

**代价**：不调用 `checkpoint` 的长 Stage 只能在结束后停下；在途 Stage 看不到中途注入。

## D19. 环回即“返回已声明 Stage 名”

**背景**：0.2 的分支可跳到任意声明 Stage，中间 Stage 保持 pending。

**决策**：返回值是已声明 Stage 名时视为**环回**：目标及其传递下游重置 `pending` 后重跑；未知名称抛 `ContractError`。

**理由**：采集场景需要“重试整段链路”（重新登录→重采集），跳过中间节点几乎总是 bug；用重置语义把意图收敛到一种。

**代价**：0.2 里靠“跳过中间节点”实现的流程需要改写。

## D20. 失败下游保持 pending，而非 skipped

**决策**：Stage 失败（`abort`）后不被重排，其下游保持 `pending`；同批并行分支跑完，最后运行判 `failed`。

**理由**：下游没有执行过，标 `skipped` 会误导“已处理”；`pending` 保留“被阻塞”的事实，也便于 `retry` 重置。

**代价**：0.2 的 skipped 语义迁移时需调整读取下游状态的代码。

## D21. SQLite 无 0.2 迁移路径

**决策**：0.3 新表结构，打开时 `CREATE TABLE IF NOT EXISTS`；不写 `ALTER TABLE` 补列或数据搬迁。

**理由**：0.3 快照去掉了 `cursor`，新增 `run_stages` 表、`parent_run_id`，语义已变；自动迁移会把错误的旧语义带进来。

**代价**：升级需换新库文件；旧运行无法在 0.3 继续。

## D22. 运行租约 + 心跳（0.3 加固）

**背景**：快照 CAS 只能发现保存冲突，无法阻止两个驱动者交错推进同一 Run；进程崩溃后的恢复也需要区分“无人驱动”与“别处正在驱动”。

**决策**：引擎驱动前 `claim_run(run_id, owner, lease)` 取得独占租约，驱动期间用心跳 `renew_run` 续约，停止时 `release_run`；认领失败抛 `RunLockedError`。`App` 的回收线程持续把租约已过期的 `running` 运行重新入队；租约由 `run_lease` 配置（默认 30，`None` 关闭）。

**理由**：把“谁在推进这个 Run”显式化，既防重复驱动，又让崩溃恢复从启动时一次性扫描变成持续回收，且跨进程可用（SQLite `run_leases` 表）。

**代价**：每次驱动多一组租约读写与一条心跳线程；租约必须大于心跳间隔；`run_lease=None` 退化为单进程语义，不防重复驱动。

## D23. 监听器默认隔离，strict 才传播（0.3 加固）

**背景**：事件监听器异常是否应让运行失败。

**决策**：`EventHooks` 默认记录日志并隔离监听器异常；`strict=True` 时在该事件全部监听器执行后重抛首个异常。

**理由**：观察者不应改变执行语义；测试与调试需要显式 strict 才能断言监听器行为。

**代价**：默认模式下监听器 bug 不会暴露为运行失败，需要靠日志与 strict 测试发现。

## D24. 读取快速路径与前置校验（0.3 加固）

**背景**：大 `state`（数万键）让每次状态检查和事件轮询都付出全量读取成本；不可序列化状态此前只在保存时失败。

**决策**：新增 `run_status`（只读状态）、`snapshot(include_state=False)`（跳过 state）、`events(limit=)` 存储层截断；每次 Stage 尝试只做一次深拷贝。状态在 `create_run`/`inject`/保存前经 `check_state` 校验，失败抛 `StateSerializationError`。控制面载荷用 `TypedDict` 描述。

**理由**：调度扫描与状态检查是热路径，不应与业务状态体积挂钩；前置校验把错误定位到写入点而非后续保存。

**代价**：`StateStore` 协议变宽（两后端都要实现）；`include_state=False` 的快照仅供只读检查，不能用于保存。

## D25. Stage 内 Job 层：Stage = Job 序列（0.4）

**背景**：Stage 是叶子节点，“一个采集 Stage 里多个子采集（可串可并）”只能平铺成多个 Stage，或每个条目启动一个完整子 Run。后者概念错位：Job 本质是执行单元，却要表示成一条 Flow 的 Run；每次手写 `spawn`/`join`、失败判定与产物回捞，样板多，且 `join` 占用执行器线程、依赖 `SubRunner`。

**决策**：

- 引入 **Job**（执行原子）：名字 + 可调用对象 + `required` / `retry` / `timeout`。Stage 从叶子变为 **Job 序列**；`@stage` 退化为“只有一个同名 Job 的 Stage”，外形不变。
- **结构**：`jobs=[...]` 默认按声明顺序串行；`parallel(*jobs)` 表示同组并行。Job 集合构建期静态确定；`parallel` 只接受 Job，不嵌套。
- **策略**：Stage 新增 `concurrency`（默认 1）与 `retry_unfinished`（默认 True）。
- **执行**：Stage 仍占用一个 `Executor` worker；串行段 inline；parallel 组跑在 Stage 私有线程，同一组内并发不超过 `concurrency`。
- **state**：每个 Job 独立工作副本，完成后在 Stage 锁内合并；同一 parallel 组内两个 Job 修改同一键视为契约错误，不消耗 retry。
- **失败**：Job 先按自身 retry；仍失败且 `required=False` 时记录并继续；`required=True` 时当前组跑完、后续组不再派发、Stage 失败，再走 Stage 级 retry。
- **持久化**：`StageSnapshot` 增加 `jobs` 摘要（name/status/attempts/error/时间）与失败或中断时的 Stage 工作副本。不新增表、不新增 Run、不引入第二套调度。
- **恢复**：只有一条机制——读快照跳过已完成 Job 继续。整体重试、未完成重试、暂停续跑、崩溃续跑都是该机制的不同策略；Stage 声明默认，控制面 `mode="all"` 可强制整体重跑。
- **可观测**：始终发 `job_started` / `job_retry_scheduled` / `job_finished` / `job_failed`，payload 带 `required`；快照摘要让控制面直接看到 Job 状态。
- **兼容**：0.4 破坏性变更，不改 `StageSnapshot` 的 0.3 结构、不留别名、不迁移旧库。

**理由**：Stage 仍是唯一的持久化单元、状态契约单元和重试边界，Job 只是它内部的结构化并发；全系统仍只有两张图（Flow 的 Stage DAG、Stage 的 Job 串并序列）。结构与策略正交：串并靠 `jobs`/`parallel`，retry/timeout/required/concurrency 是属性。恢复语义收敛为一份快照数据，四类恢复共用一条路径。Job 与子 Run 边界清晰：构建期静态的执行单元用 Job，跨 Flow 或运行期动态条目仍用子 Run。

**代价**：

- `concurrency` 默认 1：`parallel(a, b)` 不配 `concurrency` 实际是串行，同一并行意图要写两处；
- Stage 私有线程没有全局背压，线程数约为“活跃 Stage 数 × min(组大小, concurrency)”；
- 失败/中断多存一份 Stage state，大 state 场景写入放大；
- Job retry 与 Stage retry 两层并存，文档必须讲清重试边界；
- Job 超时无法强杀私有线程，只能标记失败并放弃该线程（与同步 Stage 超时一致）；
- 0.4 的 `Stage` 语义与 `StageSnapshot` 结构对 0.3 不兼容。

> 0.5 起并行组内同键写入改为 last-writer-wins，状态契约整体移除，见 D28。

## D26. 类内 Job 与三层生命周期钩子（0.5）

**背景**：Stage 子类此前只能引用模块级 Job，无法用 `self` 复用实例配置；同时 Flow / Stage / Job 的实际执行
边界缺少统一的可观测回调，用户只能在业务函数里手写日志与告警。需要在不增加第四套生命周期概念、不新增事件与
快照字段的前提下，支持类内方法与三层钩子，并让钩子可以参与执行与状态提交。

**决策**：

- **类内绑定与实例隔离**：`@job` 可写在 `Stage` 子类体内。第一个参数名为 `self`、且函数按 MRO 函数身份或
  限定名属于该类的，在 `Stage` 实例化时用描述符绑定到实例；`staticmethod` 解包后不绑定，`classmethod`
  构造期拒绝。每个 Stage 实例获得类体 `Hooks` 与全部 `Job` 的独立副本（包括模块级/无 `self` 的 Job）。
- **冻结范围**：`Flow` 构建通过静态校验后只冻结 Stage 属性，再改属性抛 `FlowConfigError`。`Hooks` 不冻结，
  运行期可增删监听器。
- **`Hooks` 多监听器**：`on_start` / `on_end` / `on_error` 每槽支持多个监听器；叠加装饰器按注册顺序追加，
  构造参数接受单个可调用对象或其序列；同一槽位重复登记同一函数、非可调用、未知 kind 抛 `FlowConfigError`。
  提供 `remove(kind, fn)` 与 `clear(kind=None)`；内部用锁保护的不可变元组 COW，每次触发取当前元组快照，
  修改只影响之后的触发。
- **严格异常**：删除 `strict` 开关。任一监听器抛错即停止该槽位剩余监听器，并向所在层传播，按既有失败/重试
  路径处理。
- **统一执行链**：`on_start` → 业务 → `on_end` → 合并/落盘 → 终态事件。`on_start` / `on_end` 监听器共享
  同一活 `Context`，前一个的写入对后一个可见；全部通过后写入随结果提交。任一失败则本次尝试失败（按层
  重试/失败路径），不提交成功结果。`*_started` 在 `on_start` 通过后、业务前发出；终态事件在 `on_end`
  通过并提交后发出；`on_start` 失败时不发 `*_started`。
- **`on_error` 收尾**：只在最终失败/中断时触发一次，不在中间重试时触发；在失败快照提交与失败事件前执行，
  其状态写入随失败快照提交；自身异常只记日志，不覆盖原始错误，不重试也不再触发钩子；同一槽位失败时该槽位
  写入回滚。
- **Flow 也是执行环节**：`on_start` 仅首次运行触发（`resume` 不重触发），写入随运行提交；失败则 Run 不执行
  任何 Stage 并以钩子错误落盘 `failed`（走 Flow `on_error`）。`on_end` 仅 `succeeded` 提交前触发，写入随
  成功提交；失败则把 Run 改为 `failed`（错误为钩子异常）并走 Flow `on_error`，不泄漏钩子写入。`on_error`
  仅 `failed` 终态提交前触发，写入随失败提交；自身异常不覆盖原错误。`paused` / `cancelled` 不触发 Flow
  钩子（取消不触发 `on_end`）。Flow 失败时错误参数是 `snapshot.error` 字符串。
- **入参**：Job / Stage 钩子拿活 `Context`（新增 `job` / `job_attempt`，Stage 级为 `None` / `0`）；
  Flow 钩子拿 `RunSnapshot`。
- **线程与异步**：Flow 钩子在驱动线程，Stage / Job 钩子在该 Stage 任务线程；`async def` 钩子复用引擎异步
  通道，不设独立超时。

**理由**：把 `on_start` / `on_end` 纳入执行链并允许提交写入，使钩子既能观察也能安全参与状态流转，失败可沿
既有重试/失败路径恢复；`on_error` 仅终态触发避免中间失败导致重复副作用；Flow 钩子失败让运行终态明确且可
追踪。移除 `strict` 开关让错误行为唯一且可预测；多监听器与运行期增删满足组合与热更新需求；按实例复制
`Hooks` 与 Job 消除实例间共享可变状态。统一使用单层 `Hooks` 概念，不引入层子类或工厂。

**代价**：

- 钩子卡住会卡住该 Run（无独立超时）；同步钩子在业务/驱动线程上执行。
- 钩子写入随结果提交，用户需理解 `on_error` 写入同样进入失败快照；`on_error` 自身异常被隔离。
- `on_start` / `on_end` 失败会消耗重试或使运行失败，且可能触发 `on_error`。
- Flow 构建后 Stage 属性不可改；运行期热更新只能通过修改 `hooks` 实例进行。
- 绑定按函数身份识别，同名但之后重新赋值的函数不会被绑定；不支持 `classmethod`。

## D27. 不新增 Stage 级 Run 层（0.5+ 边界）

**背景**：曾考虑在 Stage 与 Job 之间再抽象一层 `Run`，表示“真正的执行，可以一个或多个，多个时支持串行与并行”。需要判断：在 Flow = 流程、Stage = 执行阶段、Job = 阶段内具体任务的模型下，是否还需要 Run 作为独立层级。

**决策**：

- **不新增** Stage 级 / Job 级 Run。`Run` 只表示**一条 Flow 的一次执行**，即现有的 `run_id` / `RunSnapshot`。
- 定义层保持三层：`Flow → Stage → Job`；阶段内的“一个或多个任务”由 `jobs=(...)` 串行、`parallel(...)` 并行表达。
- 执行实例保持为快照字段，而不是公开层：Stage 的尝试记录在 `StageSnapshot.attempts`，Job 的调用记录在
  `JobSnapshot.attempts`（含 `attempts` / `started_at` / `finished_at` / `error`）。
- 未来若出现“按数据动态展开”的具体需求，优先在 **Job 层**增加 fan-out 组合子（多次 Job 调用共用同一 Job
  定义）；若每个条目本身是一条完整流程，使用现有子 Run（`ctx.spawn`，子 Run 已经是一次 Flow 执行）。两者
  都不需要新的 Run 层。

**理由**：

- **没有正交维度**：Stage 级 Run 等价于 stage attempt，Job 级 Run 等价于 job invocation；两个已有状态字段
  已经覆盖，新增概念只是重命名。
- **生命周期成本**：新增一层会带来第四套 start/end/error 钩子、事件、快照字段、控制面与恢复语义，并让
  0.5 已对齐的 Flow / Stage / Job 钩子边界重新变得含糊。
- **命名冲突**：`run_id` / `RunSnapshot` / `RunStatus` 已是 Flow 执行；再造 Stage 级 Run 会让 “run” 同时
  指向两个层级，贯穿存储、控制面与文档。
- **不解决核心难点**：多个执行实例真正难的是 `state` 合并与写冲突，这属于 Stage 的合并语义；换一层仍要
  定义同样的策略。
- **概念最小化**：三层定义 + 一棵执行树（根为 Run，节点为 attempt）已经足够，用户不需要学习第四种生命周期。

**代价**：

- 没有公开的“执行实例对象”；需要逐实例可观测时，只能读 Stage / Job 快照与事件，而不是拿一个 Run 句柄。
- 按条目动态展开需要用户显式循环、Job 级组合子或子 Run；框架不提供统一的 Stage 级扇出语法。
- 如果将来确需公开的实例对象，应在现有 attempt 基础上演进，而不是另起一个 Run 层。

**兼容**：纯架构边界决策，不改变 0.5 的公开 API、事件、快照或数据库结构。

## D28. 移除 `requires` / `provides` 状态契约（0.5）

**背景**：`requires` / `provides` 在实践中难以理解：名字暗示数据流，实际只服务于构建期写冲突检测、`requires` 提供者可达性校验与运行时前后置断言；而执行顺序由 DAG 的边决定，类型由 `TypedDict` 表达，三者职责重叠。

**决策**：

- 删除 `Stage.requires` / `Stage.provides` 及全部围绕它们的校验：构建期重叠与祖先校验、运行时前置与后置校验。
- 删除同一 `parallel` 组内“两个 Job 写同一键抛 `ContractError`”的运行时检测。
- `state` 统一为共享普通字典：并行写入按提交顺序合并（last-writer-wins）；缺键表现为普通 `KeyError`，走既有 Job / Stage 失败语义。
- `ContractError` 只保留给“Job 返回多个或未知分支目标”，这是环回执行语义的一部分。

**理由**：

- **信息重复**：键名在 `TypedDict` 与两个属性中各写一遍，且 `provides` 无法在执行前被推导，声明是纯人工维护成本。
- **职责单一**：执行顺序只由 DAG 的边决定，避免用户误以为 `requires`/`provides` 也会影响调度。
- **失败语义一致**：缺键、写覆盖与其它数据错误一样，按普通失败/重试/`on_error` 处理，不再有“契约错误不重试”的特例。

**代价**：

- 并行 Stage 写同一键时后提交者静默覆盖，构建期无法发现；需要靠测试与代码评审。
- 缺键错误从明确的 `ContractError` 退化为 Job 内的 `KeyError`，可能被重试或 `on_error="skip"` 掩盖。
- 迁移成本：定义过 `requires` / `provides` 的流程需删除参数，否则构造时报 `TypeError`。

## D29. 前向边 `next_stages` + 必需 `entry`（0.5，推翻 D3 的边书写方式）

**背景**：D3 的 `depends_on` 让下游声明上游：线性流程写 `None` 隐式依赖声明顺序，并行写 `()`，显式 DAG 写元组。实践中三个问题暴露出来：边信息散落在每个下游；`None` 把“声明顺序”当成语义，而 DAG 中顺序本无含义；想限制扇出并发只能手写 `Policy` key 模板，容易写错。

**决策**：

- `Stage` 只声明前向边 `next_stages: tuple[str, ...]`；`Flow(entry=...)` 是必需参数，入口 Stage 不得有上游。
- 声明顺序不携带含义；从入口不可达的 Stage 允许存在，标记 `unused`，创建 Run 时落为 `skipped`
  （`unused: not reachable from entry`），不执行也不发事件；控制面 retry 可重新激活。
- `Stage.next_limit` 限制该 Stage 的后续组在单次 Run 内的并发；框架自动合成
  `Policy(key="{flow}:{stage}:next:{run_id}")`，开发者不写 key 模板。组策略与 Flow / Stage 策略取交集，
  相同 key 保留更小容量；多父节点后继获取全部入边许可（all-or-nothing），按排序后的 key 顺序获取以避免死锁。
- 构建期把前向边反解为内部 `_successors` / `_deps`；`_advance` / `_finalize` / 环回 / 重试 / 续跑机制不变。

**理由**：

- **边集中一处**：阅读时从入口向后顺流，符合“流程”的直觉；并行由“共享上游”自然涌现，不再需要 `()`
  这个特殊值。
- **顺序不再是语义**：删除 `None` 分支后，声明顺序仅用于错误信息与 `describe()` 的稳定排序。
- **unused 支持渐进重构**：可以保留暂时没接上的 Stage 而不静默执行未声明的路径；显式 retry 保留逃生口。
- **反解保持内核稳定**：破坏只发生在定义层，执行、存储与控制面不需要新概念。

**代价**：

- **破坏性迁移**：所有既有流程必须把上游改写为“上游的 `next_stages` 包含本 Stage”，并显式声明 `entry`；
  未接线的 Stage 会静默变成 `unused`，需靠 `describe()` 或启动校验发现问题。迁移对照见
  [migration-notes](../guides/migration-notes.md)。
- **`unused` 的 `skipped` 是伪状态**：读快照时需要知道它从未运行；下游把它视为已满足，不能据此判断
  “确实做过”。
- **`next_limit` 只在进程内有效**：与既有 `Policy` 一样，多进程部署仍需宿主侧分布式协调。
