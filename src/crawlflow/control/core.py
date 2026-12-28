"""Framework-agnostic control-plane logic: queries and interventions."""

from __future__ import annotations

import base64
import json
import math
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any, TypedDict, cast

from ..errors import (
    CrawlflowError,
    RunNotFoundError,
    SignalConflictError,
    SnapshotConflictError,
    StateSerializationError,
)
from ..state import (
    Command,
    CommandKind,
    EventPosition,
    EventType,
    JobSnapshot,
    RunEvent,
    RunQuery,
    RunSnapshot,
    RunStatus,
    RunSummary,
    SignalRecord,
    StageSnapshot,
    StageStatus,
    StateStore,
    WaitRecord,
)

_MAX_LIMIT = 1000
_RETRY_MODES = (None, "unfinished", "all")
_RUN_SEARCH_FIELDS = ("all", "run_id", "flow", "label")
_RUN_SORTS = ("updated_at", "created_at", "priority")
_ORDERS = ("asc", "desc")
_TERMINAL_STATUSES = (
    RunStatus.SUCCEEDED,
    RunStatus.FAILED,
    RunStatus.CANCELLED,
)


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


class RunPagePayload(TypedDict):
    items: list[RunSummaryPayload]
    limit: int
    has_more: bool
    next_cursor: str | None
    total: int


class RunStatsPayload(TypedDict):
    total: int
    by_status: dict[str, int]
    by_flow: dict[str, dict[str, int]]


class FeedEventPayload(TypedDict):
    run_id: str
    seq: int
    type: str
    at: float
    stage: str | None
    data: dict[str, Any]


class EventPagePayload(TypedDict):
    items: list[FeedEventPayload]
    limit: int
    has_more: bool
    next_after_seq: int | None


class EventFeedPayload(TypedDict):
    items: list[FeedEventPayload]
    limit: int
    has_more: bool
    next_cursor: str | None


class CommandPagePayload(TypedDict):
    items: list[CommandPayload]
    limit: int
    has_more: bool


class SignalReceiptPayload(TypedDict):
    run_id: str
    name: str
    signal_id: str
    created: bool
    run: RunSummaryPayload


class ControlError(CrawlflowError):
    """A control request that should be answered with an HTTP error status."""

    def __init__(
        self, message: str, *, status_code: int = 400, code: str = "invalid_request"
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code


class NotFoundError(ControlError):
    def __init__(self, message: str, *, code: str = "not_found") -> None:
        super().__init__(message, status_code=404, code=code)


class ConflictError(ControlError):
    def __init__(self, message: str, *, code: str = "conflict") -> None:
        super().__init__(message, status_code=409, code=code)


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

    def runs_page(
        self,
        *,
        statuses: Sequence[str] | None = None,
        flow: str | None = None,
        labels: Mapping[str, str] | None = None,
        created_after: float | None = None,
        created_before: float | None = None,
        updated_after: float | None = None,
        updated_before: float | None = None,
        q: str | None = None,
        q_field: str = "all",
        sort: str = "updated_at",
        order: str = "desc",
        cursor: str | None = None,
        limit: int = 50,
    ) -> RunPagePayload:
        _check_limit(limit)
        parsed_statuses: list[RunStatus] = []
        for value in statuses or ():
            try:
                parsed_statuses.append(RunStatus(value))
            except ValueError as error:
                raise ControlError(
                    f"invalid run status {value!r}", code="invalid_status"
                ) from error
        if sort not in _RUN_SORTS:
            raise ControlError(f"invalid sort {sort!r}", code="invalid_sort")
        if order not in _ORDERS:
            raise ControlError(f"invalid order {order!r}", code="invalid_order")
        label_pairs = _label_pairs(labels)
        search, search_field = _search_query(q, q_field)
        descending = order == "desc"
        after: tuple[float | int, str] | None = None
        if cursor is not None:
            after = _decode_run_cursor(cursor, sort, descending)
        base_query = RunQuery(
            statuses=tuple(parsed_statuses),
            flow_name=flow,
            labels=label_pairs,
            created_after=created_after,
            created_before=created_before,
            updated_after=updated_after,
            updated_before=updated_before,
            q=search,
            q_field=search_field,
            sort_by=sort,
            descending=descending,
            limit=limit,
        )
        rows = self._store.query_runs(
            query=replace(base_query, after=after, limit=limit + 1)
        )
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_cursor: str | None = None
        if has_more:
            last = page_rows[-1]
            next_cursor = _encode_run_cursor(
                _summary_sort_value(last, sort),
                last.run_id,
                sort,
                descending,
            )
        total = self._store.count_runs(query=base_query)
        return {
            "items": [_summary_payload(row) for row in page_rows],
            "limit": limit,
            "has_more": has_more,
            "next_cursor": next_cursor,
            "total": total,
        }

    def runs_stats(
        self,
        *,
        flow: str | None = None,
        labels: Mapping[str, str] | None = None,
        created_after: float | None = None,
        created_before: float | None = None,
        updated_after: float | None = None,
        updated_before: float | None = None,
        q: str | None = None,
        q_field: str = "all",
    ) -> RunStatsPayload:
        search, search_field = _search_query(q, q_field)
        query = RunQuery(
            flow_name=flow,
            labels=_label_pairs(labels),
            created_after=created_after,
            created_before=created_before,
            updated_after=updated_after,
            updated_before=updated_before,
            q=search,
            q_field=search_field,
        )
        counts = self._store.run_counts(query=query)
        by_status = {status.value: 0 for status in RunStatus}
        by_flow: dict[str, dict[str, int]] = {}
        total = 0
        for flow_name, raw in counts.items():
            per_flow = {status.value: 0 for status in RunStatus}
            for status_value, count in raw.items():
                per_flow[status_value] = count
                by_status[status_value] += count
                total += count
            by_flow[flow_name] = per_flow
        return {"total": total, "by_status": by_status, "by_flow": by_flow}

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

    def events_page(
        self,
        *,
        run_id: str,
        after_seq: int | None = None,
        before_seq: int | None = None,
        tail: bool = False,
        limit: int = 50,
    ) -> EventPagePayload:
        _check_limit(limit)
        if after_seq is not None and after_seq < 0:
            raise ControlError("after_seq must be >= 0", code="invalid_query")
        if before_seq is not None and before_seq < 1:
            raise ControlError("before_seq must be >= 1", code="invalid_query")
        modes = sum(
            value is not None and value is not False
            for value in (after_seq, before_seq, tail or None)
        )
        if modes > 1:
            raise ControlError(
                "after_seq, before_seq and tail are mutually exclusive",
                code="invalid_query",
            )
        self._require_exists(run_id)
        if tail or before_seq is not None:
            timeline = self._store.events(
                run_id=run_id,
                before_seq=before_seq,
                tail=tail,
                limit=limit + 1,
            )
            has_more = len(timeline) > limit
            selected = timeline[-limit:] if has_more else timeline
        else:
            timeline = self._store.events(
                run_id=run_id, after_seq=after_seq, limit=limit + 1
            )
            has_more = len(timeline) > limit
            selected = timeline[:limit]
        return {
            "items": [_feed_event_payload(event) for event in selected],
            "limit": limit,
            "has_more": has_more,
            "next_after_seq": selected[-1].seq if selected else None,
        }

    def events_feed(
        self,
        *,
        cursor: str | None = None,
        run_id: str | None = None,
        types: Sequence[str] | None = None,
        limit: int = 50,
    ) -> EventFeedPayload:
        _check_limit(limit)
        parsed_types: tuple[EventType, ...] | None = None
        if types is not None:
            picked: list[EventType] = []
            for value in types:
                try:
                    picked.append(EventType(value))
                except ValueError as error:
                    raise ControlError(
                        f"invalid event type {value!r}", code="invalid_event_type"
                    ) from error
            parsed_types = tuple(picked)
        after: EventPosition | None = None
        if cursor is not None:
            after = decode_event_cursor(cursor)
        events = self._store.all_events(
            after=after,
            run_id=run_id,
            types=parsed_types,
            limit=limit + 1,
        )
        has_more = len(events) > limit
        selected = events[:limit]
        next_cursor: str | None = None
        if has_more:
            last = selected[-1]
            next_cursor = _encode_event_cursor(
                EventPosition(at=last.at, run_id=last.run_id, seq=last.seq)
            )
        return {
            "items": [_feed_event_payload(event) for event in selected],
            "limit": limit,
            "has_more": has_more,
            "next_cursor": next_cursor,
        }

    def commands_page(
        self, *, run_id: str, limit: int = 100
    ) -> CommandPagePayload:
        _check_limit(limit)
        self._require_exists(run_id)
        rows = self._store.commands(run_id=run_id, limit=limit + 1)
        has_more = len(rows) > limit
        selected = rows[:limit]
        return {
            "items": [_command_payload(command) for command in selected],
            "limit": limit,
            "has_more": has_more,
        }

    # -------------------------------------------------------- interventions

    def retry(
        self,
        *,
        run_id: str,
        stage: str,
        mode: str | None = None,
        job: str | None = None,
        expected_version: int | None = None,
    ) -> CommandPayload:
        """Reset a failed stage (or one failed job) and re-queue the run.

        ``mode="unfinished"`` (the default) keeps succeeded jobs and their
        persisted working state; ``mode="all"`` discards both and reruns the
        whole plan. ``job`` retries only that failed job while leaving other
        failed jobs in place.
        """
        if job is not None and mode is not None:
            raise ControlError(
                "job cannot be combined with mode", code="invalid_retry_mode"
            )
        if job is None and mode not in _RETRY_MODES:
            raise ControlError(
                f"invalid retry mode {mode!r}; use 'unfinished' or 'all'",
                code="invalid_retry_mode",
            )
        snapshot = self._require_snapshot(run_id)
        self._require_stage(snapshot, stage)
        self._require_not_owned(run_id)
        record = snapshot.stages[stage]
        if record.status is not StageStatus.FAILED:
            raise ConflictError(
                f"stage {stage!r} is {record.status.value}, only failed stages retry",
                code="stage_not_failed",
            )
        if job is not None:
            if job not in record.jobs:
                raise NotFoundError(
                    f"job {job!r} does not exist in stage {stage!r}",
                    code="job_not_found",
                )
            if record.jobs[job].status is not StageStatus.FAILED:
                raise ConflictError(
                    f"job {job!r} of stage {stage!r} is "
                    f"{record.jobs[job].status.value}, only failed jobs retry",
                    code="job_not_failed",
                )

        def mutate(current: RunSnapshot) -> None:
            target = current.stages[stage]
            target.status = StageStatus.PENDING
            target.finished_at = None
            target.error = None
            if job is not None:
                summary = target.jobs[job]
                summary.status = StageStatus.PENDING
                summary.finished_at = None
                summary.error = None
                summary.retry_at = None
                summary.retry_attempt = 0
            else:
                self._reset_jobs(target, full=mode == "all")
            current.status = (
                RunStatus.QUEUED if self._admit is not None else RunStatus.RUNNING
            )
            current.error = None

        snapshot = self._save_with_retry(
            run_id, mutate, expected_version=expected_version
        )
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

    def pause(
        self, *, run_id: str, expected_version: int | None = None
    ) -> RunSummaryPayload:
        """Pause a running run; stages stop at their next checkpoint."""
        return self._transition(
            run_id,
            allowed=(RunStatus.RUNNING,),
            target=RunStatus.PAUSED,
            event=EventType.RUN_PAUSED,
            expected_version=expected_version,
        )

    def resume(
        self, *, run_id: str, expected_version: int | None = None
    ) -> RunSummaryPayload:
        """Resume a paused or cancelled run (its worker re-queues execution)."""
        snapshot = self._transition(
            run_id,
            allowed=(RunStatus.PAUSED, RunStatus.CANCELLED),
            target=RunStatus.RUNNING,
            event=EventType.RUN_RESUMED,
            require_idle=True,
            expected_version=expected_version,
        )
        command = self._store.enqueue_command(run_id=run_id, kind=CommandKind.START)
        self._record_command(run_id, None, command)
        return snapshot

    def cancel(
        self, *, run_id: str, expected_version: int | None = None
    ) -> RunSummaryPayload:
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
            expected_version=expected_version,
        )

    def delete(
        self, *, run_id: str, expected_version: int | None = None
    ) -> None:
        """Delete a terminal run and its stored history."""
        snapshot = self._require_snapshot(run_id)
        if snapshot.status not in _TERMINAL_STATUSES:
            raise ConflictError(
                f"run {run_id!r} is {snapshot.status.value}; only terminal runs delete",
                code="run_not_terminal",
            )
        if self._store.has_open_command(run_id=run_id):
            raise ConflictError(
                f"run {run_id!r} still has an active command",
                code="run_busy",
            )
        try:
            self._store.delete_run(run_id=run_id, expected_version=expected_version)
        except SnapshotConflictError:
            raise ConflictError(
                f"run {run_id!r} changed since the expected version",
                code="version_conflict",
            ) from None
        except RunNotFoundError as error:
            raise NotFoundError(str(error), code="run_not_found") from error

    def signal_receipt(
        self,
        *,
        run_id: str,
        name: str,
        payload: Any = None,
        signal_id: str | None = None,
    ) -> SignalReceiptPayload:
        summary, record, created = self._deliver_signal(
            run_id=run_id, name=name, payload=payload, signal_id=signal_id
        )
        return {
            "run_id": run_id,
            "name": name,
            "signal_id": record.id,
            "created": created,
            "run": summary,
        }

    def _deliver_signal(
        self,
        *,
        run_id: str,
        name: str,
        payload: Any = None,
        signal_id: str | None = None,
    ) -> tuple[RunSummaryPayload, SignalRecord, bool]:
        if not isinstance(name, str) or not name:
            raise ControlError(
                "signal name must be a non-empty string", code="invalid_signal"
            )
        if signal_id is not None and (
            not isinstance(signal_id, str) or not signal_id
        ):
            raise ControlError(
                "signal id must be a non-empty string", code="invalid_signal"
            )
        snapshot = self._require_snapshot(run_id)
        if signal_id is not None:
            existing = self._store.signal_record(signal_id=signal_id)
            if existing is not None:
                if (
                    existing.run_id != run_id
                    or existing.name != name
                    or existing.payload != payload
                ):
                    raise ConflictError(
                        f"signal id {signal_id!r} was already used with a different request",
                        code="signal_conflict",
                    )
                return self._summary_of(run_id), existing, False
        if snapshot.status in _TERMINAL_STATUSES:
            raise ConflictError(
                f"cannot signal a {snapshot.status.value} run",
                code="run_terminal",
            )
        try:
            record, created = self._store.add_signal(
                run_id=run_id, name=name, payload=payload, signal_id=signal_id
            )
        except StateSerializationError as error:
            raise ControlError(str(error), code="state_not_serializable") from error
        except SignalConflictError as error:
            raise ConflictError(str(error), code="signal_conflict") from error
        except CrawlflowError as error:
            raise NotFoundError(str(error), code="run_not_found") from error
        if not created:
            return self._summary_of(run_id), record, False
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
        return self._summary_of(run_id), record, True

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
            raise ControlError(
                "state must be a non-empty object", code="invalid_state"
            )
        try:
            self._store.check_state(state=state)
        except StateSerializationError as error:
            raise ControlError(str(error), code="state_not_serializable") from error
        snapshot = self._require_snapshot(run_id)
        if snapshot.status is RunStatus.SUCCEEDED:
            raise ConflictError(
                "cannot inject state into a succeeded run", code="run_succeeded"
            )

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
            raise ConflictError(
                f"run {run_id!r} is being modified concurrently", code="conflict"
            )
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
        expected_version: int | None = None,
    ) -> RunSummaryPayload:
        for _ in range(3):
            snapshot = self._require_snapshot(run_id)
            _expect_version(snapshot.version, expected_version)
            if require_idle:
                self._require_not_owned(run_id)
            if snapshot.status not in allowed:
                raise ConflictError(
                    f"cannot move a {snapshot.status.value} run to {target.value}",
                    code="invalid_transition",
                )
            snapshot.status = target
            snapshot.updated_at = self._clock()
            try:
                self._store.save_snapshot(
                    snapshot=snapshot, expected_version=snapshot.version
                )
            except SnapshotConflictError:
                if expected_version is not None:
                    raise ConflictError(
                        f"run {run_id!r} changed since version {expected_version}",
                        code="version_conflict",
                    ) from None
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
        raise ConflictError(
            f"run {run_id!r} is being modified concurrently", code="conflict"
        )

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
                        f"run {run_id!r} changed since version {expected_version}",
                        code="version_conflict",
                    ) from None
        raise ConflictError(
            f"run {run_id!r} is being modified concurrently", code="conflict"
        )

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
            raise NotFoundError(f"run {run_id!r} not found", code="run_not_found")
        return snapshot

    def _require_exists(self, run_id: str) -> None:
        if self._store.run_status(run_id=run_id) is None:
            raise NotFoundError(f"run {run_id!r} not found", code="run_not_found")

    def _require_not_owned(self, run_id: str) -> None:
        owner = self._store.run_owner(run_id=run_id)
        if owner is not None:
            raise ConflictError(
                f"run {run_id!r} is currently being driven by {owner!r}",
                code="run_locked",
            )

    def _require_stage(self, snapshot: RunSnapshot, stage: str) -> None:
        if stage not in snapshot.stages:
            raise NotFoundError(
                f"stage {stage!r} does not exist in run {snapshot.run_id!r}",
                code="stage_not_found",
            )


def _expect_version(actual: int, expected: int | None) -> None:
    if expected is not None and actual != expected:
        raise ConflictError(
            f"version mismatch: expected {expected}, current {actual}",
            code="version_conflict",
        )


def _check_limit(limit: int) -> None:
    if limit < 1 or limit > _MAX_LIMIT:
        raise ControlError(
            f"limit must be between 1 and {_MAX_LIMIT}", code="invalid_limit"
        )


def _search_query(q: str | None, q_field: str) -> tuple[str | None, str]:
    if q_field not in _RUN_SEARCH_FIELDS:
        raise ControlError(
            f"invalid q_field {q_field!r}", code="invalid_search_field"
        )
    if q is None:
        return None, q_field
    if not isinstance(q, str):
        raise ControlError("q must be a string", code="invalid_query")
    text = q.strip()
    return (text or None), q_field


def _label_pairs(labels: Mapping[str, str] | None) -> tuple[tuple[str, str], ...]:
    if labels is None:
        return ()
    if not isinstance(labels, Mapping) or any(
        not isinstance(k, str) or not isinstance(v, str)
        for k, v in labels.items()
    ):
        raise ControlError(
            "labels must map strings to strings", code="invalid_labels"
        )
    return tuple(labels.items())


def _feed_event_payload(event: RunEvent) -> FeedEventPayload:
    return {
        "run_id": event.run_id,
        "seq": event.seq,
        "type": event.type.value,
        "at": event.at,
        "stage": event.stage,
        "data": event.data,
    }


def _summary_sort_value(
    summary: RunSummary, sort_by: str
) -> float | int:
    if sort_by == "created_at":
        return summary.created_at
    if sort_by == "priority":
        return summary.priority
    return summary.updated_at


def _encode_cursor(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_cursor(raw: str) -> dict[str, Any]:
    try:
        padded = raw + "=" * (-len(raw) % 4)
        decoded = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
    except Exception as error:  # noqa: BLE001 - malformed cursors are client errors
        raise ControlError("invalid cursor", code="invalid_cursor") from error
    if not isinstance(decoded, dict):
        raise ControlError("invalid cursor", code="invalid_cursor")
    return decoded


def _valid_sort_value(value: Any, sort_by: str) -> bool:
    if sort_by == "priority":
        return type(value) is int
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def _encode_run_cursor(
    value: float | int, run_id: str, sort_by: str, descending: bool
) -> str:
    return _encode_cursor(
        {"v": 1, "s": sort_by, "d": descending, "k": value, "id": run_id}
    )


def _decode_run_cursor(
    raw: str, sort_by: str, descending: bool
) -> tuple[float | int, str]:
    data = _decode_cursor(raw)
    value = data.get("k")
    run_id = data.get("id")
    if (
        data.get("v") != 1
        or data.get("s") != sort_by
        or data.get("d") is not descending
        or not _valid_sort_value(value, sort_by)
        or not isinstance(run_id, str)
        or not run_id
    ):
        raise ControlError("invalid cursor", code="invalid_cursor")
    return cast("float | int", value), run_id


def _encode_event_cursor(position: EventPosition) -> str:
    return _encode_cursor(
        {"v": 1, "at": position.at, "run": position.run_id, "seq": position.seq}
    )


def decode_event_cursor(raw: str) -> EventPosition:
    data = _decode_cursor(raw)
    at = data.get("at")
    run_id = data.get("run")
    seq = data.get("seq")
    if (
        data.get("v") != 1
        or not _valid_sort_value(at, "created_at")
        or not isinstance(run_id, str)
        or not run_id
        or type(seq) is not int
        or seq < 0
    ):
        raise ControlError("invalid cursor", code="invalid_cursor")
    return EventPosition(at=cast("float", at), run_id=run_id, seq=seq)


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
