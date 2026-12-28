"""crawlflow: an embeddable event-flow engine for ordered pipelines.

A flow is an ordered sequence of stages sharing one :class:`Context`. Stages
run in declaration order; each stage is an ordered plan of jobs with optional
parallel groups. Run state lives in a pluggable :class:`StateStore`, so runs
can be paused, inspected, resumed in another process and waited on signals.
An optional control plane exposes all of that over HTTP.
"""

from __future__ import annotations

from .app import App
from .context import Context
from .control.core import ConflictError, ControlError, ControlPlane, NotFoundError
from .coordinator import Coordinator, Policy
from .engine import Engine
from .errors import (
    CommandError,
    CrawlflowError,
    FlowConfigError,
    ProcessExecutionError,
    ResourceError,
    ResourceLeaseError,
    ResourceStaleError,
    RunExistsError,
    RunInterrupted,
    RunLockedError,
    RunNotFoundError,
    SignalConflictError,
    SnapshotConflictError,
    StageTimeoutError,
    StateSerializationError,
    WaitTimeoutError,
)
from .executor import Executor
from .flow import Flow
from .log_context import (
    LogContextFilter,
    current_log_context,
    install_log_context_filter,
    log_context,
)
from .resources import (
    ResourceRef,
    ResourceScope,
    register_resolver,
    unregister_resolver,
)
from .stage import (
    Backend,
    Hooks,
    Job,
    JobGroup,
    OnError,
    RetryPolicy,
    Stage,
    StageGroup,
    as_stage,
    job,
    parallel,
)
from .state import (
    Codec,
    Command,
    CommandKind,
    CommandStatus,
    EventType,
    JobSnapshot,
    JsonCodec,
    ResourceLease,
    RunEvent,
    RunSnapshot,
    RunStatus,
    RunSummary,
    SignalRecord,
    StageSnapshot,
    StageStatus,
    StateStore,
    WaitRecord,
)
from .stores.memory import InMemoryStateStore
from .stores.sqlite import SQLiteStateStore

__version__ = "0.7.0"

__all__ = [
    "App",
    "Backend",
    "Codec",
    "Command",
    "CommandError",
    "CommandKind",
    "CommandStatus",
    "ConflictError",
    "Context",
    "ControlError",
    "ControlPlane",
    "Coordinator",
    "CrawlflowError",
    "Engine",
    "EventType",
    "Executor",
    "Flow",
    "FlowConfigError",
    "Hooks",
    "InMemoryStateStore",
    "Job",
    "JobGroup",
    "JobSnapshot",
    "JsonCodec",
    "LogContextFilter",
    "NotFoundError",
    "OnError",
    "Policy",
    "ProcessExecutionError",
    "ResourceError",
    "ResourceLease",
    "ResourceLeaseError",
    "ResourceRef",
    "ResourceScope",
    "ResourceStaleError",
    "RetryPolicy",
    "RunEvent",
    "RunExistsError",
    "RunInterrupted",
    "RunLockedError",
    "RunNotFoundError",
    "RunSnapshot",
    "RunStatus",
    "RunSummary",
    "SQLiteStateStore",
    "SignalConflictError",
    "SignalRecord",
    "SnapshotConflictError",
    "Stage",
    "StageGroup",
    "StageSnapshot",
    "StageStatus",
    "StageTimeoutError",
    "StateSerializationError",
    "StateStore",
    "WaitRecord",
    "WaitTimeoutError",
    "as_stage",
    "current_log_context",
    "install_log_context_filter",
    "log_context",
    "job",
    "parallel",
    "register_resolver",
    "unregister_resolver",
]
