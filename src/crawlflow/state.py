"""Run state model, event/command records, serialization and the StateStore protocol."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Protocol, runtime_checkable


class RunStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    WAITING = "waiting"
    PAUSED = "paused"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class StageStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class EventType(str, Enum):
    RUN_QUEUED = "run_queued"
    RUN_STARTED = "run_started"
    RUN_RESUMED = "run_resumed"
    RUN_WAITING = "run_waiting"
    SIGNAL_RECEIVED = "signal_received"
    WAIT_TIMEOUT = "wait_timeout"
    CLEANUP_FAILED = "cleanup_failed"
    CUSTOM = "custom"
    RUN_SUCCEEDED = "run_succeeded"
    RUN_FAILED = "run_failed"
    RUN_PAUSED = "run_paused"
    RUN_CANCELLED = "run_cancelled"
    STATE_INJECTED = "state_injected"
    STAGE_STARTED = "stage_started"
    STAGE_SUCCEEDED = "stage_succeeded"
    STAGE_FAILED = "stage_failed"
    JOB_STARTED = "job_started"
    JOB_FINISHED = "job_finished"
    JOB_FAILED = "job_failed"
    JOB_RETRY_SCHEDULED = "job_retry_scheduled"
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
    retry_at: float | None = None
    retry_attempt: int = 0


@dataclass
class StageSnapshot:
    name: str
    status: StageStatus = StageStatus.PENDING
    visits: int = 0
    started_at: float | None = None
    finished_at: float | None = None
    error: str | None = None
    jobs: dict[str, JobSnapshot] = field(default_factory=dict)
    #: Stage working copy kept so failed/interrupted stages resume unfinished jobs.
    partial_state: dict[str, Any] | None = None


@dataclass(frozen=True)
class WaitRecord:
    stage: str
    job: str | None
    name: str
    deadline: float | None
    created_at: float


@dataclass
class SignalRecord:
    id: str
    run_id: str
    name: str
    payload: Any
    created_at: float
    status: str = "pending"
    acked_at: float | None = None


@dataclass(frozen=True)
class EventPosition:
    at: float
    run_id: str
    seq: int


@dataclass(frozen=True)
class RunQuery:
    """Server-side run listing filters, ordering and keyset cursor."""

    statuses: tuple[RunStatus, ...] = ()
    flow_name: str | None = None
    labels: tuple[tuple[str, str], ...] = ()
    created_after: float | None = None
    created_before: float | None = None
    updated_after: float | None = None
    updated_before: float | None = None
    q: str | None = None
    q_field: str = "all"
    sort_by: str = "updated_at"
    descending: bool = True
    after: tuple[float | int, str] | None = None
    limit: int = 50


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
    labels: dict[str, str] = field(default_factory=dict)
    priority: int = 0
    waits: list[WaitRecord] = field(default_factory=list)

    def summary(self) -> RunSummary:
        return RunSummary(
            run_id=self.run_id,
            flow_name=self.flow_name,
            status=self.status,
            created_at=self.created_at,
            updated_at=self.updated_at,
            error=self.error,
            labels=dict(self.labels),
            priority=self.priority,
        )


@dataclass(frozen=True)
class RunSummary:
    run_id: str
    flow_name: str
    status: RunStatus
    created_at: float
    updated_at: float
    error: str | None
    labels: dict[str, str] = field(default_factory=dict)
    priority: int = 0


@dataclass(frozen=True)
class RunEvent:
    run_id: str
    seq: int
    type: EventType
    at: float
    stage: str | None = None
    data: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ResourceLease:
    kind: str
    id: str
    owner: str
    acquired_at: float
    expires_at: float


def validate_resource_call(
    *,
    kind: str,
    id: str,
    owner: str | None = None,
    lease: float | None = None,
) -> None:
    if not isinstance(kind, str) or not kind:
        raise ValueError("resource kind must be a non-empty string")
    if not isinstance(id, str) or not id:
        raise ValueError("resource id must be a non-empty string")
    if owner is not None and (not isinstance(owner, str) or not owner):
        raise ValueError("resource owner must be a non-empty string")
    if lease is not None and lease <= 0:
        raise ValueError("lease must be > 0")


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
    due_at: float = 0.0
    priority: int = 0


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
        self,
        *,
        run_id: str,
        after_seq: int | None = None,
        limit: int | None = None,
        before_seq: int | None = None,
        tail: bool = False,
    ) -> list[RunEvent]: ...

    def all_events(
        self,
        *,
        after: EventPosition | None = None,
        run_id: str | None = None,
        types: Sequence[EventType] | None = None,
        limit: int = 50,
    ) -> list[RunEvent]: ...

    def runs(
        self,
        *,
        status: RunStatus | None = None,
        labels: Mapping[str, str] | None = None,
        limit: int = 50,
    ) -> list[RunSummary]: ...

    def query_runs(self, *, query: RunQuery) -> list[RunSummary]: ...

    def count_runs(self, *, query: RunQuery) -> int: ...

    def run_counts(self, *, query: RunQuery) -> dict[str, dict[str, int]]: ...

    def last_event_position(self) -> EventPosition | None: ...

    def enqueue_command(
        self,
        *,
        run_id: str,
        stage: str | None = None,
        kind: CommandKind = CommandKind.START,
        due_at: float | None = None,
        priority: int = 0,
    ) -> Command: ...

    def claim_command(self, *, worker_id: str, now: float | None = None) -> Command | None: ...

    def next_pending_due(self, *, run_id: str) -> float | None: ...

    def has_open_command(self, *, run_id: str) -> bool: ...

    def commands(self, *, run_id: str | None = None, limit: int = 100) -> list[Command]: ...

    def delete_run(self, *, run_id: str, expected_version: int | None = None) -> None: ...

    def try_admit_run(
        self,
        *,
        run_id: str,
        active_limit: int | None,
        label_limits: Mapping[str, int] | None,
        now: float | None = None,
    ) -> bool: ...

    def add_signal(
        self,
        *,
        run_id: str,
        name: str,
        payload: Any = None,
        signal_id: str | None = None,
    ) -> tuple[SignalRecord, bool]: ...

    def signal_record(self, *, signal_id: str) -> SignalRecord | None: ...

    def pending_signals(
        self, *, run_id: str, name: str | None = None
    ) -> list[SignalRecord]: ...

    def ack_signals(self, *, signal_ids: Sequence[str]) -> None: ...

    def renew_command(self, *, command_id: str, worker_id: str) -> bool: ...

    def complete_command(self, *, command_id: str, result: str, worker_id: str) -> None: ...

    def claim_run(self, *, run_id: str, owner: str, lease: float) -> bool: ...

    def renew_run(self, *, run_id: str, owner: str, lease: float) -> bool: ...

    def release_run(self, *, run_id: str, owner: str) -> None: ...

    def run_owner(self, *, run_id: str) -> str | None: ...

    def claim_resource(
        self, *, kind: str, id: str, owner: str, lease: float
    ) -> bool: ...

    def renew_resource(
        self, *, kind: str, id: str, owner: str, lease: float
    ) -> bool: ...

    def release_resource(self, *, kind: str, id: str, owner: str) -> None: ...

    def resource_lease(self, *, kind: str, id: str) -> ResourceLease | None: ...

    def resources(
        self, *, kind: str | None = None, limit: int = 50
    ) -> list[ResourceLease]: ...


def job_to_dict(job: JobSnapshot) -> dict[str, Any]:
    return {
        "name": job.name,
        "status": job.status.value,
        "attempts": job.attempts,
        "started_at": job.started_at,
        "finished_at": job.finished_at,
        "error": job.error,
        "retry_at": job.retry_at,
        "retry_attempt": job.retry_attempt,
    }


def job_from_dict(obj: dict[str, Any]) -> JobSnapshot:
    return JobSnapshot(
        name=obj["name"],
        status=StageStatus(obj["status"]),
        attempts=obj["attempts"],
        started_at=obj["started_at"],
        finished_at=obj["finished_at"],
        error=obj["error"],
        retry_at=obj.get("retry_at"),
        retry_attempt=obj.get("retry_attempt", 0),
    )


def stage_to_dict(stage: StageSnapshot) -> dict[str, Any]:
    return {
        "name": stage.name,
        "status": stage.status.value,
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


def waits_to_list(waits: Sequence[WaitRecord]) -> list[dict[str, Any]]:
    return [
        {
            "stage": item.stage,
            "job": item.job,
            "name": item.name,
            "deadline": item.deadline,
            "created_at": item.created_at,
        }
        for item in waits
    ]


def waits_from_list(items: Sequence[dict[str, Any]]) -> list[WaitRecord]:
    return [
        WaitRecord(
            stage=item["stage"],
            job=item.get("job"),
            name=item["name"],
            deadline=item.get("deadline"),
            created_at=item["created_at"],
        )
        for item in items
    ]


def event_from_dict(obj: dict[str, Any]) -> RunEvent:
    return RunEvent(
        run_id=obj["run_id"],
        seq=obj["seq"],
        type=EventType(obj["type"]),
        at=obj["at"],
        stage=obj["stage"],
        data=obj["data"],
    )
