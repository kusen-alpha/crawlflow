"""Run state model, event/command records, serialization and the StateStore protocol."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Protocol, runtime_checkable


class RunStatus(str, Enum):
    RUNNING = "running"
    PAUSED = "paused"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class StageStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"


class EventType(str, Enum):
    RUN_STARTED = "run_started"
    RUN_RESUMED = "run_resumed"
    RUN_SUCCEEDED = "run_succeeded"
    RUN_FAILED = "run_failed"
    RUN_PAUSED = "run_paused"
    RUN_CANCELLED = "run_cancelled"
    STATE_INJECTED = "state_injected"
    STAGE_STARTED = "stage_started"
    STAGE_SUCCEEDED = "stage_succeeded"
    STAGE_FAILED = "stage_failed"
    STAGE_SKIPPED = "stage_skipped"
    STAGE_RETRY_SCHEDULED = "stage_retry_scheduled"
    JOB_STARTED = "job_started"
    JOB_FINISHED = "job_finished"
    JOB_FAILED = "job_failed"
    JOB_RETRY_SCHEDULED = "job_retry_scheduled"
    SUB_RUN_STARTED = "sub_run_started"
    SUB_RUN_FINISHED = "sub_run_finished"
    COMMAND_ENQUEUED = "command_enqueued"
    COMMAND_CLAIMED = "command_claimed"
    COMMAND_DONE = "command_done"


class CommandStatus(str, Enum):
    PENDING = "pending"
    CLAIMED = "claimed"
    DONE = "done"


class CommandKind(str, Enum):
    START = "start"
    RETRY = "retry"


@dataclass
class JobSnapshot:
    name: str
    status: StageStatus = StageStatus.PENDING
    attempts: int = 0
    started_at: float | None = None
    finished_at: float | None = None
    error: str | None = None


@dataclass
class StageSnapshot:
    name: str
    status: StageStatus = StageStatus.PENDING
    attempts: int = 0
    visits: int = 0
    started_at: float | None = None
    finished_at: float | None = None
    error: str | None = None
    jobs: dict[str, JobSnapshot] = field(default_factory=dict)
    #: Stage working copy kept while a failed/interrupted stage can resume.
    partial_state: dict[str, Any] | None = None


@dataclass
class RunSnapshot:
    run_id: str
    flow_name: str
    status: RunStatus
    version: int
    created_at: float
    updated_at: float
    stages: dict[str, StageSnapshot]
    state: dict[str, Any]
    error: str | None = None
    parent_run_id: str | None = None

    def summary(self) -> RunSummary:
        return RunSummary(
            run_id=self.run_id,
            flow_name=self.flow_name,
            status=self.status,
            created_at=self.created_at,
            updated_at=self.updated_at,
            error=self.error,
            parent_run_id=self.parent_run_id,
        )


@dataclass(frozen=True)
class RunSummary:
    run_id: str
    flow_name: str
    status: RunStatus
    created_at: float
    updated_at: float
    error: str | None
    parent_run_id: str | None = None


@dataclass(frozen=True)
class RunEvent:
    run_id: str
    seq: int
    type: EventType
    at: float
    stage: str | None = None
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class Command:
    id: str
    run_id: str
    stage: str | None
    status: CommandStatus
    created_at: float
    claimed_at: float | None = None
    claimed_by: str | None = None
    done_at: float | None = None
    result: str | None = None
    kind: CommandKind = CommandKind.START


class Codec(Protocol):
    def dumps(self, value: Any) -> str: ...

    def loads(self, text: str) -> Any: ...


class JsonCodec:
    """Default codec: values must be JSON-serializable, no silent coercion."""

    def dumps(self, value: Any) -> str:
        return json.dumps(value, ensure_ascii=False)

    def loads(self, text: str) -> Any:
        return json.loads(text)


@runtime_checkable
class StateStore(Protocol):
    @property
    def command_lease(self) -> float | None: ...

    def create_run(self, *, snapshot: RunSnapshot) -> RunSnapshot: ...

    def snapshot(self, *, run_id: str, include_state: bool = True) -> RunSnapshot | None: ...

    def run_status(self, *, run_id: str) -> RunStatus | None: ...

    def check_state(self, *, state: dict[str, Any]) -> None: ...

    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int: ...

    def append_event(self, *, event: RunEvent) -> RunEvent: ...

    def events(
        self, *, run_id: str, after_seq: int | None = None, limit: int | None = None
    ) -> list[RunEvent]: ...

    def runs(self, *, status: RunStatus | None = None, limit: int = 50) -> list[RunSummary]: ...

    def children(self, *, run_id: str) -> list[RunSummary]: ...

    def enqueue_command(
        self,
        *,
        run_id: str,
        stage: str | None = None,
        kind: CommandKind = CommandKind.START,
    ) -> Command: ...

    def claim_command(self, *, worker_id: str) -> Command | None: ...

    def renew_command(self, *, command_id: str, worker_id: str) -> bool: ...

    def complete_command(self, *, command_id: str, result: str, worker_id: str) -> None: ...

    def claim_run(self, *, run_id: str, owner: str, lease: float) -> bool: ...

    def renew_run(self, *, run_id: str, owner: str, lease: float) -> bool: ...

    def release_run(self, *, run_id: str, owner: str) -> None: ...

    def run_owner(self, *, run_id: str) -> str | None: ...


def job_to_dict(job: JobSnapshot) -> dict[str, Any]:
    return {
        "name": job.name,
        "status": job.status.value,
        "attempts": job.attempts,
        "started_at": job.started_at,
        "finished_at": job.finished_at,
        "error": job.error,
    }


def job_from_dict(obj: dict[str, Any]) -> JobSnapshot:
    return JobSnapshot(
        name=obj["name"],
        status=StageStatus(obj["status"]),
        attempts=obj["attempts"],
        started_at=obj["started_at"],
        finished_at=obj["finished_at"],
        error=obj["error"],
    )


def stage_to_dict(stage: StageSnapshot) -> dict[str, Any]:
    return {
        "name": stage.name,
        "status": stage.status.value,
        "attempts": stage.attempts,
        "visits": stage.visits,
        "started_at": stage.started_at,
        "finished_at": stage.finished_at,
        "error": stage.error,
        "jobs": {name: job_to_dict(job) for name, job in stage.jobs.items()},
        "partial_state": stage.partial_state,
    }


def stage_from_dict(obj: dict[str, Any]) -> StageSnapshot:
    return StageSnapshot(
        name=obj["name"],
        status=StageStatus(obj["status"]),
        attempts=obj["attempts"],
        visits=obj.get("visits", 0),
        started_at=obj["started_at"],
        finished_at=obj["finished_at"],
        error=obj["error"],
        jobs={
            name: job_from_dict(job)
            for name, job in obj.get("jobs", {}).items()
        },
        partial_state=obj.get("partial_state"),
    )


def event_from_dict(obj: dict[str, Any]) -> RunEvent:
    return RunEvent(
        run_id=obj["run_id"],
        seq=obj["seq"],
        type=EventType(obj["type"]),
        at=obj["at"],
        stage=obj["stage"],
        data=obj["data"],
    )
