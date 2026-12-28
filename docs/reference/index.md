# 参考

本手册按“稳定接口”和“运行语义”分开：

| 页面 | 内容 | 稳定性 |
| --- | --- | --- |
| [Python API](python-api.md) | 公开导出的类、方法、字段与构造参数 | 稳定 |
| [错误处理](errors.md) | 异常层次、触发条件与 HTTP 映射 | 稳定 |
| [状态机与事件](state-machine.md) | 运行/Stage/Job/指令状态、事件目录、快照字段 | 稳定 |

## 公开入口

0.7 的四层模型是 **App → Flow → Stage → Job**：Flow 从入口执行 `next_stages` 后继计划（元组串行、
`parallel` 并行），Stage 按 Job 计划（串行步骤 + `parallel` 组）执行，Job 是真实执行单元。资源侧提供
`run` / `task` / `app` 三级作用域、`ResourceRef` + resolver 协议与持久化资源租约，以及 `App` 生命周期与
单进程维护任务（见 [资源与生命周期](../guides/resources.md)）。顶层导出内核与门面类型；宿主装配件
（`EventHooks`、`FlowRegistry`）与 worker 循环在子模块。

```python
from crawlflow import (
    # 宿主装配与执行
    App,
    ControlPlane,
    Engine,
    Executor,
    Flow,
    # 流程定义
    Backend,
    Coordinator,
    Hooks,
    Job,
    JobGroup,
    OnError,
    Policy,
    RetryPolicy,
    Stage,
    StageGroup,
    as_stage,
    job,
    parallel,
    # 上下文与资源
    Context,
    ResourceRef,
    ResourceScope,
    register_resolver,
    unregister_resolver,
    # 状态、存储与事件
    Codec,
    Command,
    CommandKind,
    CommandStatus,
    EventType,
    InMemoryStateStore,
    JobSnapshot,
    JsonCodec,
    ResourceLease,
    RunEvent,
    RunSnapshot,
    RunStatus,
    RunSummary,
    SQLiteStateStore,
    SignalRecord,
    StageSnapshot,
    StageStatus,
    StateStore,
    WaitRecord,
    # 错误
    CommandError,
    ConflictError,
    ControlError,
    CrawlflowError,
    FlowConfigError,
    NotFoundError,
    ProcessExecutionError,
    ResourceError,
    ResourceLeaseError,
    ResourceStaleError,
    RunExistsError,
    RunInterrupted,
    RunLockedError,
    RunNotFoundError,
    SnapshotConflictError,
    StageTimeoutError,
    StateSerializationError,
    WaitTimeoutError,
    # 日志上下文
    LogContextFilter,
    current_log_context,
    install_log_context_filter,
    log_context,
)
```

日常最小组合是：

```python
from crawlflow import Context, Flow, ResourceRef, Stage, job, parallel, register_resolver
```

子模块导入（宿主组件与适配器）：

```python
from crawlflow.control.rest import build_api_router, install_error_handlers
from crawlflow.hooks import EventHooks
from crawlflow.registry import FlowRegistry
from crawlflow.resources import coerce_ref, release_resource, resolve_resource
from crawlflow.worker import claim_and_run, execute_pending_command, run_worker
```

> `EventHooks`、`FlowRegistry`、`run_worker`/`claim_and_run`/`execute_pending_command`、`coerce_ref`、
> `resolve_resource`/`release_resource` 不在一级命名空间。`crawlflow.hooks`、`crawlflow.registry`、
> `crawlflow.worker` 只承载组件，不定义异常类型；`crawlflow.resources` 另提供 resolver 辅助函数与
> `LeaseKeeper`。
>
> 注意区分：顶层 `Hooks` 是 Flow / Stage / Job 的**生命周期回调**（`on_start` / `on_end` / `on_error`）；
> `EventHooks` 是存储事件时间线的监听器包装器，二者职责不同。
>
> `RunSuspended` 是 wait 挂起的内部异常，定义在 `crawlflow.errors`，但不从顶层导出，也不对外抛出。

## 权威顺序

当文档与实现不一致时，按以下顺序判断：

1. 源码与测试；
2. 本参考页；
3. 指南中的示例；
4. README 的历史说明。

发现不一致时，以可运行测试为准，并修正文档。

## 版本

当前文档对应 crawlflow `0.7.0`。0.7 采用入口 + `next_stages` 的 Stage 计划：后继元组串行、`parallel(...)`
组并行，Stage 只保留 Job 计划与执行配置，重试/超时/失败策略全部下沉到 Job；子 Run、DAG 与 gevent
自动检测已移除。0.x 阶段接口仍可能调整；破坏性变更会写入发布说明与迁移备查。
