"""Framework-agnostic control-plane logic: queries and interventions."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import Any, TypedDict

from ..errors import CrawlflowError, SnapshotConflictError, StateSerializationError
from ..state import (
    Command,
    CommandKind,
    EventType,
    JobSnapshot,
    RunEvent,
    RunSnapshot,
    RunStatus,
    RunSummary,
    StageSnapshot,
    StageStatus,
    StateStore,
    WaitRecord,
)

_MAX_LIMIT = 1000
_RETRY_MODES = (None, "unfinished", "all")


class WaitPayload(TypedDict):
    stage: str
    job: str | None
    name: str
    deadline: float | None
    created_at: float


class RunSummaryPayload(TypedDict):
    run_id: str
    flow_name: str
    status: str
    created_at: float
    updated_at: float
    error: str | None
    labels: dict[str, str]
    priority: int


class JobPayload(TypedDict):
    name: str
    status: str
    attempts: int
    started_at: float | None
    finished_at: float | None
    error: str | None


class StagePayload(TypedDict):
    name: str
    status: str
    visits: int
    started_at: float | None
    finished_at: float | None
    error: str | None
    jobs: list[JobPayload]


class EventPayload(TypedDict):
    seq: int
    type: str
    at: float
    stage: str | None
    data: dict[str, Any]


class CommandPayload(TypedDict):
    id: str
    run_id: str
    stage: str | None
    kind: str
    status: str
    created_at: float
    claimed_at: float | None
    claimed_by: str | None
    done_at: float | None
    result: str | None
    due_at: float
    priority: int


class RunDetailPayload(TypedDict):
    run_id: str
    flow_name: str
    status: str
    created_at: float
    updated_at: float
    error: str | None
    state: dict[str, Any]
    version: int
    stages: list[StagePayload]
    labels: dict[str, str]
    priority: int
    waits: list[WaitPayload]


class ControlError(CrawlflowError):
    """A control request that should be answered with an HTTP error status."""

    def __init__(self, message: str, *, status_code: int = 400) -> None:
        super().__init__(message)
        self.status_code = status_code


class NotFoundError(ControlError):
    def __init__(self, message: str) -> None:
        super().__init__(message, status_code=404)


class ConflictError(ControlError):
    def __init__(self, message: str) -> None:
        super().__init__(message, status_code=409)


class ControlPlane:
    """Read-only views over runs plus pause, resume, retry, cancel and inject."""

    def __init__(
        self,
        *,
        store: StateStore,
        clock: Callable[[], float] = time.time,
        admit: Callable[[str], bool] | None = None,
        on_terminal: Callable[[str], None] | None = None,
    ) -> None:
        self._store = store
        self._clock = clock
        self._admit = admit
        self._on_terminal = on_terminal

    # ------------------------------------------------------------- queries

    def runs(
        self,
        *,
        status: str | None = None,
        labels: Mapping[str, str] | None = None,
        limit: int = 50,
    ) -> list[RunSummaryPayload]:
        _check_limit(limit)
        run_status: RunStatus | None = None
        if status is not None:
            try:
                run_status = RunStatus(status)
            except ValueError as error:
                raise ControlError(f"invalid run status {status!r}") from error
        if labels is not None:
            if not isinstance(labels, Mapping) or any(
                not isinstance(k, str) or not isinstance(v, str)
                for k, v in labels.items()
            ):
                raise ControlError("labels must map strings to strings")
            summaries = self._store.runs(status=run_status, labels=labels, limit=limit)
        else:
            summaries = self._store.runs(status=run_status, limit=limit)
        return [_summary_payload(summary) for summary in summaries]

    def run(self, *, run_id: str) -> RunDetailPayload:
        snapshot = self._require_snapshot(run_id)
        return RunDetailPayload(
            run_id=snapshot.run_id,
            flow_name=snapshot.flow_name,
            status=snapshot.status.value,
            created_at=snapshot.created_at,
            updated_at=snapshot.updated_at,
            error=snapshot.error,
            state=snapshot.state,
            version=snapshot.version,
            stages=self._stage_payloads(snapshot),
            labels=dict(snapshot.labels),
            priority=snapshot.priority,
            waits=[_wait_payload(item) for item in snapshot.waits],
        )

    def stages(self, *, run_id: str) -> list[StagePayload]:
        snapshot = self._require_snapshot(run_id)
        return self._stage_payloads(snapshot)

    def events(
        self, *, run_id: str, after_seq: int | None = None, limit: int = 500
    ) -> list[EventPayload]:
        _check_limit(limit)
        self._require_exists(run_id)
        timeline = self._store.events(run_id=run_id, after_seq=after_seq, limit=limit)
        return [_event_payload(event) for event in timeline]

    # -------------------------------------------------------- interventions

    def retry(
        self, *, run_id: str, stage: str, mode: str | None = None
    ) -> CommandPayload:
        """Reset a failed stage and re-queue the run.

        ``mode="unfinished"`` (the default) keeps succeeded jobs and their
        persisted working state; ``mode="all"`` discards both and reruns the
        whole plan.
        """
        if mode not in _RETRY_MODES:
            raise ControlError(
                f"invalid retry mode {mode!r}; use 'unfinished' or 'all'"
            )
        snapshot = self._require_snapshot(run_id)
        self._require_stage(snapshot, stage)
        self._require_not_owned(run_id)
        record = snapshot.stages[stage]
        if record.status is not StageStatus.FAILED:
            raise ConflictError(
                f"stage {stage!r} is {record.status.value}, only failed stages retry"
            )

        def mutate(current: RunSnapshot) -> None:
            target = current.stages[stage]
            target.status = StageStatus.PENDING
            target.finished_at = None
            target.error = None
            self._reset_jobs(target, full=mode == "all")
            current.status = (
                RunStatus.QUEUED if self._admit is not None else RunStatus.RUNNING
            )
            current.error = None

        snapshot = self._save_with_retry(run_id, mutate)
        command = self._store.enqueue_command(
            run_id=run_id,
            stage=stage,
            kind=CommandKind.START,
            priority=snapshot.priority,
        )
        self._record_command(run_id, stage, command)
        if self._admit is not None:
            self._admit(run_id)
        return _command_payload(command)

    @staticmethod
    def _reset_jobs(record: StageSnapshot, *, full: bool) -> None:
        if full:
            record.jobs = {}
            record.partial_state = None
            return
        for summary in record.jobs.values():
            if summary.status is StageStatus.SUCCEEDED:
                continue
            summary.status = StageStatus.PENDING
            summary.finished_at = None
            summary.error = None

    def pause(self, *, run_id: str) -> RunSummaryPayload:
        """Pause a running run; stages stop at their next checkpoint."""
        return self._transition(
            run_id,
            allowed=(RunStatus.RUNNING,),
            target=RunStatus.PAUSED,
            event=EventType.RUN_PAUSED,
        )

    def resume(self, *, run_id: str) -> RunSummaryPayload:
        """Resume a paused or cancelled run (its worker re-queues execution)."""
        snapshot = self._transition(
            run_id,
            allowed=(RunStatus.PAUSED, RunStatus.CANCELLED),
            target=RunStatus.RUNNING,
            event=EventType.RUN_RESUMED,
            require_idle=True,
        )
        command = self._store.enqueue_command(run_id=run_id, kind=CommandKind.START)
        self._record_command(run_id, None, command)
        return snapshot

    def cancel(self, *, run_id: str) -> RunSummaryPayload:
        """Cancel a queued, running, waiting or paused run."""
        return self._transition(
            run_id,
            allowed=(
                RunStatus.QUEUED,
                RunStatus.RUNNING,
                RunStatus.WAITING,
                RunStatus.PAUSED,
            ),
            target=RunStatus.CANCELLED,
            event=EventType.RUN_CANCELLED,
            notify_terminal=True,
        )

    def signal(
        self, *, run_id: str, name: str, payload: Any = None
    ) -> RunSummaryPayload:
        if not isinstance(name, str) or not name:
            raise ControlError("signal name must be a non-empty string")
        snapshot = self._require_snapshot(run_id)
        if snapshot.status in (
            RunStatus.SUCCEEDED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
        ):
            raise ConflictError(f"cannot signal a {snapshot.status.value} run")
        try:
            record = self._store.add_signal(run_id=run_id, name=name, payload=payload)
        except StateSerializationError as error:
            raise ControlError(str(error)) from error
        except CrawlflowError as error:
            raise NotFoundError(str(error)) from error
        self._store.append_event(
            event=RunEvent(
                run_id=run_id,
                seq=0,
                type=EventType.SIGNAL_RECEIVED,
                at=self._clock(),
                stage=None,
                data={"name": name, "signal_id": record.id},
            )
        )
        if snapshot.status is RunStatus.WAITING and any(
            item.name == name for item in snapshot.waits
        ):
            self._wake_waiting(
                run_id=run_id,
                name=name,
                reason="signal",
                clear_waits=True,
            )
        return self._summary_of(run_id)

    def expire_wait(
        self, *, run_id: str, name: str, deadline: float
    ) -> RunSummaryPayload | None:
        snapshot = self._require_snapshot(run_id)
        if snapshot.status is not RunStatus.WAITING:
            return None
        if self._store.pending_signals(run_id=run_id, name=name):
            return None
        if not any(
            item.name == name and item.deadline is not None and item.deadline <= deadline
            for item in snapshot.waits
        ):
            return None
        if self._clock() < deadline:
            return None
        self._wake_waiting(
            run_id=run_id,
            name=name,
            reason="timeout",
            clear_waits=False,
        )
        return self._summary_of(run_id)

    def inject(
        self,
        *,
        run_id: str,
        state: dict[str, Any],
        expected_version: int | None = None,
    ) -> RunDetailPayload:
        """Merge ``state`` into a run's state (any key, optional version guard)."""
        if not isinstance(state, dict) or not state:
            raise ControlError("state must be a non-empty object")
        try:
            self._store.check_state(state=state)
        except StateSerializationError as error:
            raise ControlError(str(error)) from error
        snapshot = self._require_snapshot(run_id)
        if snapshot.status is RunStatus.SUCCEEDED:
            raise ConflictError("cannot inject state into a succeeded run")

        def mutate(current: RunSnapshot) -> None:
            current.state.update(state)

        _expect_version(snapshot.version, expected_version)
        snapshot = self._save_with_retry(run_id, mutate, expected_version=expected_version)
        self._store.append_event(
            event=RunEvent(
                run_id=run_id,
                seq=0,
                type=EventType.STATE_INJECTED,
                at=self._clock(),
                stage=None,
                data={"keys": sorted(state)},
            )
        )
        return self.run(run_id=run_id)

    # ------------------------------------------------------------ internals

    def _summary_of(self, run_id: str) -> RunSummaryPayload:
        snapshot = self._require_snapshot(run_id)
        return _summary_payload(snapshot.summary())

    def _wake_waiting(
        self, *, run_id: str, name: str, reason: str, clear_waits: bool
    ) -> None:
        should_emit = False
        snapshot = self._require_snapshot(run_id)
        for _ in range(3):
            snapshot = self._require_snapshot(run_id)
            if snapshot.status is not RunStatus.WAITING:
                return
            snapshot.status = (
                RunStatus.QUEUED if self._admit is not None else RunStatus.RUNNING
            )
            if clear_waits:
                snapshot.waits = [
                    item for item in snapshot.waits if item.name != name
                ]
            snapshot.updated_at = self._clock()
            try:
                self._store.save_snapshot(
                    snapshot=snapshot, expected_version=snapshot.version
                )
            except SnapshotConflictError:
                continue
            should_emit = True
            break
        if not should_emit:
            raise ConflictError(f"run {run_id!r} is being modified concurrently")
        self._store.append_event(
            event=RunEvent(
                run_id=run_id,
                seq=0,
                type=EventType.RUN_RESUMED,
                at=self._clock(),
                stage=None,
                data={"reason": reason, "signal": name},
            )
        )
        if reason == "timeout":
            self._store.append_event(
                event=RunEvent(
                    run_id=run_id,
                    seq=0,
                    type=EventType.WAIT_TIMEOUT,
                    at=self._clock(),
                    stage=None,
                    data={"name": name},
                )
            )
        command = self._store.enqueue_command(
            run_id=run_id, kind=CommandKind.START, priority=snapshot.priority
        )
        self._record_command(run_id, None, command)
        if self._admit is not None:
            self._admit(run_id)

    def _transition(
        self,
        run_id: str,
        *,
        allowed: tuple[RunStatus, ...],
        target: RunStatus,
        event: EventType,
        require_idle: bool = False,
        notify_terminal: bool = False,
    ) -> RunSummaryPayload:
        for _ in range(3):
            snapshot = self._require_snapshot(run_id)
            if require_idle:
                self._require_not_owned(run_id)
            if snapshot.status not in allowed:
                raise ConflictError(
                    f"cannot move a {snapshot.status.value} run to {target.value}"
                )
            snapshot.status = target
            snapshot.updated_at = self._clock()
            try:
                self._store.save_snapshot(
                    snapshot=snapshot, expected_version=snapshot.version
                )
            except SnapshotConflictError:
                continue
            event_data = (
                {"reason": "manual"} if event is EventType.RUN_RESUMED else {}
            )
            self._store.append_event(
                event=RunEvent(
                    run_id=run_id,
                    seq=0,
                    type=event,
                    at=self._clock(),
                    stage=None,
                    data=event_data,
                )
            )
            if notify_terminal and self._on_terminal is not None:
                self._on_terminal(run_id)
            return _summary_payload(snapshot.summary())
        raise ConflictError(f"run {run_id!r} is being modified concurrently")

    def _save_with_retry(
        self,
        run_id: str,
        mutate: Callable[[RunSnapshot], None],
        *,
        expected_version: int | None = None,
    ) -> RunSnapshot:
        for _ in range(3):
            snapshot = self._require_snapshot(run_id)
            _expect_version(snapshot.version, expected_version)
            mutate(snapshot)
            snapshot.updated_at = self._clock()
            try:
                snapshot.version = self._store.save_snapshot(
                    snapshot=snapshot, expected_version=snapshot.version
                )
                return snapshot
            except SnapshotConflictError:
                if expected_version is not None:
                    raise ConflictError(
                        f"run {run_id!r} changed since version {expected_version}"
                    ) from None
        raise ConflictError(f"run {run_id!r} is being modified concurrently")

    def _record_command(self, run_id: str, stage: str | None, command: Command) -> None:
        self._store.append_event(
            event=RunEvent(
                run_id=run_id,
                seq=0,
                type=EventType.COMMAND_ENQUEUED,
                at=self._clock(),
                stage=stage,
                data={"command_id": command.id},
            )
        )

    def _stage_payloads(self, snapshot: RunSnapshot) -> list[StagePayload]:
        return [_stage_payload(stage) for stage in snapshot.stages.values()]

    def _require_snapshot(self, run_id: str) -> RunSnapshot:
        snapshot = self._store.snapshot(run_id=run_id)
        if snapshot is None:
            raise NotFoundError(f"run {run_id!r} not found")
        return snapshot

    def _require_exists(self, run_id: str) -> None:
        if self._store.run_status(run_id=run_id) is None:
            raise NotFoundError(f"run {run_id!r} not found")

    def _require_not_owned(self, run_id: str) -> None:
        owner = self._store.run_owner(run_id=run_id)
        if owner is not None:
            raise ConflictError(
                f"run {run_id!r} is currently being driven by {owner!r}"
            )

    def _require_stage(self, snapshot: RunSnapshot, stage: str) -> None:
        if stage not in snapshot.stages:
            raise NotFoundError(f"stage {stage!r} does not exist in run {snapshot.run_id!r}")


def _expect_version(actual: int, expected: int | None) -> None:
    if expected is not None and actual != expected:
        raise ConflictError(f"version mismatch: expected {expected}, current {actual}")


def _check_limit(limit: int) -> None:
    if limit < 1 or limit > _MAX_LIMIT:
        raise ControlError(f"limit must be between 1 and {_MAX_LIMIT}")


def _summary_payload(summary: RunSummary) -> RunSummaryPayload:
    return {
        "run_id": summary.run_id,
        "flow_name": summary.flow_name,
        "status": summary.status.value,
        "created_at": summary.created_at,
        "updated_at": summary.updated_at,
        "error": summary.error,
        "labels": dict(summary.labels),
        "priority": summary.priority,
    }

def _wait_payload(wait: WaitRecord) -> WaitPayload:
    return {
        "stage": wait.stage,
        "job": wait.job,
        "name": wait.name,
        "deadline": wait.deadline,
        "created_at": wait.created_at,
    }


def _stage_payload(stage: StageSnapshot) -> StagePayload:
    return {
        "name": stage.name,
        "status": stage.status.value,
        "visits": stage.visits,
        "started_at": stage.started_at,
        "finished_at": stage.finished_at,
        "error": stage.error,
        "jobs": [_job_payload(job) for job in stage.jobs.values()],
    }


def _job_payload(job: JobSnapshot) -> JobPayload:
    return {
        "name": job.name,
        "status": job.status.value,
        "attempts": job.attempts,
        "started_at": job.started_at,
        "finished_at": job.finished_at,
        "error": job.error,
    }


def _event_payload(event: RunEvent) -> EventPayload:
    return {
        "seq": event.seq,
        "type": event.type.value,
        "at": event.at,
        "stage": event.stage,
        "data": event.data,
    }


def _command_payload(command: Command) -> CommandPayload:
    return {
        "id": command.id,
        "run_id": command.run_id,
        "stage": command.stage,
        "kind": command.kind.value,
        "status": command.status.value,
        "created_at": command.created_at,
        "claimed_at": command.claimed_at,
        "claimed_by": command.claimed_by,
        "done_at": command.done_at,
        "result": command.result,
        "due_at": command.due_at,
        "priority": command.priority,
    }
