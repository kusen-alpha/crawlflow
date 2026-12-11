# 参考概览

本手册按“稳定接口”和“运行语义”分开：

| 页面 | 内容 | 稳定性 |
| --- | --- | --- |
| [Python API](python-api.md) | 公开导出的类、方法、字段与构造参数 | 稳定 |
| [错误处理](errors.md) | 异常层次、触发条件与 HTTP 映射 | 稳定 |
| [状态机与事件](state-machine.md) | 运行/Stage/指令状态、事件目录、快照字段 | 稳定 |

## 公开入口

顶层导出内核与门面类型；宿主装配件（`EventHooks`、`FlowRegistry`）与 worker 循环在子模块。

```python
from crawlflow import (
    App,
    Codec,
    Command,
    CommandError,
    CommandKind,
    CommandStatus,
    ConflictError,
    Context,
    ContractError,
    ControlError,
    ControlPlane,
    Coordinator,
    CrawlflowError,
    Engine,
    EventType,
    Executor,
    Flow,
    FlowConfigError,
    FunctionStage,
    Hooks,
    InMemoryStateStore,
    Job,
    JobSnapshot,
    JsonCodec,
    NotFoundError,
    OnError,
    ParallelGroup,
    Policy,
    RetryPolicy,
    RunEvent,
    RunExistsError,
    RunInterrupted,
    RunLockedError,
    RunNotFoundError,
    RunSnapshot,
    RunStatus,
    RunSummary,
    SQLiteStateStore,
    SnapshotConflictError,
    Stage,
    StageSnapshot,
    StageStatus,
    StageTimeoutError,
    StateSerializationError,
    StateStore,
    SubRunError,
    as_stage,
    job,
    parallel,
    stage,
)
```

日常最小组合是：

```python
from crawlflow import Context, Flow, Stage, job, parallel
```

子模块导入（宿主组件与适配器）：

```python
from crawlflow.control.fastapi import build_app_router, build_router
from crawlflow.hooks import EventHooks
from crawlflow.registry import FlowRegistry
from crawlflow.worker import claim_and_run, execute_pending_command, run_worker
```

> `EventHooks`、`FlowRegistry`、`run_worker`/`claim_and_run`/`execute_pending_command`
> 不在一级命名空间，必须从上述子模块导入。`crawlflow.hooks`、`crawlflow.registry`、
> `crawlflow.worker` 只承载组件，不定义异常类型。
>
> 注意区分：顶层 `Hooks` 是 Flow / Stage / Job 的**生命周期回调**（`on_start` / `on_end` / `on_error`）；
> `EventHooks` 是存储事件时间线的监听器包装器，二者职责不同。

## 权威顺序

当文档与实现不一致时，按以下顺序判断：

1. 源码与测试；
2. 本参考页；
3. 指南中的示例；
4. README 的历史说明。

发现不一致时，以可运行测试为准，并修正文档。

## 版本

当前文档对应 crawlflow `0.5.0`。0.x 阶段接口仍可能调整；破坏性变更会写入发布说明。0.4 的破坏性变更见[迁移备查](../guides/migration-notes.md)。
