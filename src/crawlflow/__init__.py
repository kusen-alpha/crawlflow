"""crawlflow: an embeddable, event-flow engine for ordered, parallel pipelines.

A flow is a validated DAG of stages sharing one :class:`Context`. Execution
order comes from each stage's ``next_stages`` (and the flow's ``entry``). Run
state lives in a pluggable
:class:`StateStore`, so runs can be
paused, inspected, resumed in another process and fanned out into sub-runs. An
optional control plane exposes all of that over HTTP.
"""

from __future__ import annotations

from .app import App
from .context import Context
from .control.core import ConflictError, ControlError, ControlPlane, NotFoundError
from .coordinator import Coordinator, Policy
from .engine import Engine
from .errors import (
    CommandError,
    ContractError,
    CrawlflowError,
    FlowConfigError,
    RunExistsError,
    RunInterrupted,
    RunLockedError,
    RunNotFoundError,
    SnapshotConflictError,
    StageTimeoutError,
    StateSerializationError,
    SubRunError,
)
from .executor import Executor
from .flow import Flow
from .stage import (
    FunctionStage,
    Hooks,
    Job,
    OnError,
    ParallelGroup,
    RetryPolicy,
    Stage,
    as_stage,
    job,
    parallel,
    stage,
)
from .state import (
    Codec,
    Command,
    CommandKind,
    CommandStatus,
    EventType,
    JobSnapshot,
    JsonCodec,
    RunEvent,
    RunSnapshot,
    RunStatus,
    RunSummary,
    StageSnapshot,
    StageStatus,
    StateStore,
)
from .stores.memory import InMemoryStateStore
from .stores.sqlite import SQLiteStateStore

__version__ = "0.5.0"

__all__ = [
    "App",
    "Codec",
    "Command",
    "CommandError",
    "CommandKind",
    "CommandStatus",
    "ConflictError",
    "Context",
    "ContractError",
    "ControlError",
    "ControlPlane",
    "Coordinator",
    "CrawlflowError",
    "Engine",
    "EventType",
    "Executor",
    "Flow",
    "FlowConfigError",
    "FunctionStage",
    "Hooks",
    "InMemoryStateStore",
    "Job",
    "JobSnapshot",
    "JsonCodec",
    "NotFoundError",
    "OnError",
    "ParallelGroup",
    "Policy",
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
    "SnapshotConflictError",
    "Stage",
    "StageSnapshot",
    "StageStatus",
    "StageTimeoutError",
    "StateSerializationError",
    "StateStore",
    "SubRunError",
    "as_stage",
    "job",
    "parallel",
    "stage",
]
