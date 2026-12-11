"""Framework-agnostic control-plane logic: queries and interventions."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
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
)

_MAX_LIMIT = 1000
_RETRY_MODES = (None, "unfinished", "all")


class RunSummaryPayload(TypedDict):
    run_id: str
    flow_name: str
    status: str
    created_at: float
    updated_at: float
    error: str | None
    parent_run_id: str | None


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
    attempts: int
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


class RunDetailPayload(TypedDict):
    run_id: str
    flow_name: str
    status: str
    created_at: float
    updated_at: float
    error: str | None
    parent_run_id: str | None
    state: dict[str, Any]
    version: int
    stages: list[StagePayload]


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
    """Read-only views over runs plus pause, resume, retry, cancel and inject.

    ``visible_stages`` disables HTTP exposure per stage. Execution is
    unaffected: a hidden stage still runs. ``descendants`` resolves which
    stages a retry or loop must also reset; without it only the stage itself
    is reset.
    """

    def __init__(
        self,
        *,
        store: StateStore,
        visible_stages: set[str] | None = None,
        clock: Callable[[], float] = time.time,
        descendants: Callable[[str, str], Sequence[str]] | None = None,
    ) -> None:
        self._store = store
        self._visible = None if visible_stages is None else set(visible_stages)
        self._clock = clock
        self._descendants = descendants

    # ------------------------------------------------------------- queries

    def runs(
        self, *, status: str | None = None, limit: int = 50
    ) -> list[RunSummaryPayload]:
        _check_limit(limit)
        run_status: RunStatus | None = None
        if status is not None:
            try:
                run_status = RunStatus(status)
            except ValueError as error:
                raise ControlError(f"invalid run status {status!r}") from error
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
            parent_run_id=snapshot.parent_run_id,
            state=snapshot.state,
            version=snapshot.version,
            stages=self._stage_payloads(snapshot),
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

    def children(self, *, run_id: str) -> list[RunSummaryPayload]:
        self._require_exists(run_id)
        return [_summary_payload(child) for child in self._store.children(run_id=run_id)]

    # -------------------------------------------------------- interventions

    def retry(
        self, *, run_id: str, stage: str, mode: str | None = None
    ) -> CommandPayload:
        """Reset a failed/skipped stage (and its downstream) and re-queue the run.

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
        if record.status not in (StageStatus.FAILED, StageStatus.SKIPPED):
            raise ConflictError(
                f"stage {stage!r} is {record.status.value}, only failed or skipped stages retry"
            )

        def mutate(current: RunSnapshot) -> None:
            for name in self._reset_set(current.flow_name, stage):
                target = current.stages[name]
                if target.status is StageStatus.RUNNING:
                    continue
                target.status = StageStatus.PENDING
                target.finished_at = None
                target.error = None
                self._reset_jobs(target, full=name == stage and mode == "all")
            current.status = RunStatus.RUNNING
            current.error = None

        snapshot = self._save_with_retry(run_id, mutate)
        command = self._store.enqueue_command(
            run_id=run_id, stage=stage, kind=CommandKind.START
        )
        self._record_command(run_id, stage, command)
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
        """Cancel a running or paused run; this is terminal for the run."""
        return self._transition(
            run_id,
            allowed=(RunStatus.RUNNING, RunStatus.PAUSED),
            target=RunStatus.CANCELLED,
            event=EventType.RUN_CANCELLED,
        )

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

    def _transition(
        self,
        run_id: str,
        *,
        allowed: tuple[RunStatus, ...],
        target: RunStatus,
        event: EventType,
        require_idle: bool = False,
    ) -> RunSummaryPayload:
        for _ in range(3):
            snapshot = self._require_snapshot(run_id)
            if require_idle:
                self._require_not_owned(run_id)
            if snapshot.status not in allowed:
                raise ConflictError(
                    f"cannot move a {snapshot.status.value} run to {target.value}"
                )
            previous = snapshot.status
            snapshot.status = target
            snapshot.updated_at = self._clock()
            try:
                self._store.save_snapshot(
                    snapshot=snapshot, expected_version=snapshot.version
                )
            except SnapshotConflictError:
                continue
            self._store.append_event(
                event=RunEvent(
                    run_id=run_id, seq=0, type=event, at=self._clock(), stage=None, data={}
                )
            )
            self._cascade(run_id, previous, target)
            return _summary_payload(snapshot.summary())
        raise ConflictError(f"run {run_id!r} is being modified concurrently")

    def _cascade(self, run_id: str, previous: RunStatus, target: RunStatus) -> None:
        """Apply the same pause/resume/cancel to direct children, recursively."""
        for child in self._store.children(run_id=run_id):
            snapshot = self._store.snapshot(run_id=child.run_id)
            if snapshot is None or snapshot.status is not previous:
                continue
            snapshot.status = target
            snapshot.updated_at = self._clock()
            try:
                self._store.save_snapshot(
                    snapshot=snapshot, expected_version=snapshot.version
                )
            except SnapshotConflictError:
                continue
            self._store.append_event(
                event=RunEvent(
                    run_id=child.run_id,
                    seq=0,
                    type=_CASCADE_EVENT[target],
                    at=self._clock(),
                    stage=None,
                    data={"parent_run_id": run_id},
                )
            )
            self._cascade(child.run_id, previous, target)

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

    def _reset_set(self, flow_name: str, stage: str) -> set[str]:
        if self._descendants is None:
            return {stage}
        return {stage, *self._descendants(flow_name, stage)}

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
        return [
            _stage_payload(stage)
            for name, stage in snapshot.stages.items()
            if self._is_visible(name)
        ]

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
        if not self._is_visible(stage):
            raise NotFoundError(f"stage {stage!r} is not exposed")
        if stage not in snapshot.stages:
            raise NotFoundError(f"stage {stage!r} does not exist in run {snapshot.run_id!r}")

    def _is_visible(self, stage: str) -> bool:
        return self._visible is None or stage in self._visible


_CASCADE_EVENT = {
    RunStatus.PAUSED: EventType.RUN_PAUSED,
    RunStatus.RUNNING: EventType.RUN_RESUMED,
    RunStatus.CANCELLED: EventType.RUN_CANCELLED,
}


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
        "parent_run_id": summary.parent_run_id,
    }


def _stage_payload(stage: StageSnapshot) -> StagePayload:
    return {
        "name": stage.name,
        "status": stage.status.value,
        "attempts": stage.attempts,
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
    }
