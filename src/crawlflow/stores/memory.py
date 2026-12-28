"""In-memory StateStore: the default backend, visible to a single process only."""

from __future__ import annotations

import copy
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from ..errors import (
    CommandError,
    RunExistsError,
    RunNotFoundError,
    SignalConflictError,
    SnapshotConflictError,
    StateSerializationError,
)
from ..state import (
    Codec,
    Command,
    CommandKind,
    CommandStatus,
    EventPosition,
    EventType,
    JsonCodec,
    ResourceLease,
    RunEvent,
    RunQuery,
    RunSnapshot,
    RunStatus,
    RunSummary,
    SignalRecord,
    StateStore,
    validate_resource_call,
)


class InMemoryStateStore:
    """Thread-safe, process-local store. Nothing survives a restart."""

    def __init__(
        self,
        *,
        max_events_per_run: int | None = None,
        command_lease: float | None = None,
        codec: Codec | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if max_events_per_run is not None and max_events_per_run < 1:
            raise ValueError("max_events_per_run must be >= 1")
        if command_lease is not None and command_lease <= 0:
            raise ValueError("command_lease must be > 0")
        self._max_events = max_events_per_run
        self._command_lease = command_lease
        self._codec = codec if codec is not None else JsonCodec()
        self._clock = clock if clock is not None else time.time
        self._lock = threading.RLock()
        self._runs: dict[str, RunSnapshot] = {}
        self._events: dict[str, list[RunEvent]] = {}
        self._next_seq: dict[str, int] = {}
        self._commands: dict[str, Command] = {}
        self._leases: dict[str, tuple[str, float]] = {}
        self._signals: dict[str, SignalRecord] = {}
        self._resource_leases: dict[tuple[str, str], ResourceLease] = {}

    @property
    def command_lease(self) -> float | None:
        return self._command_lease

    def check_state(self, *, state: dict[str, Any]) -> None:
        try:
            self._codec.dumps(state)
        except (TypeError, ValueError) as error:
            raise StateSerializationError(f"state is not serializable: {error}") from error

    def create_run(self, *, snapshot: RunSnapshot) -> RunSnapshot:
        self.check_state(state=snapshot.state)
        with self._lock:
            if snapshot.run_id in self._runs:
                raise RunExistsError(f"run {snapshot.run_id!r} already exists")
            stored = copy.deepcopy(snapshot)
            stored.version = 1
            self._runs[stored.run_id] = stored
            self._events[stored.run_id] = []
            self._next_seq[stored.run_id] = 1
            return copy.deepcopy(stored)

    def snapshot(self, *, run_id: str, include_state: bool = True) -> RunSnapshot | None:
        with self._lock:
            found = self._runs.get(run_id)
            if found is None:
                return None
            return RunSnapshot(
                run_id=found.run_id,
                flow_name=found.flow_name,
                status=found.status,
                version=found.version,
                created_at=found.created_at,
                updated_at=found.updated_at,
                stages={name: copy.deepcopy(stage) for name, stage in found.stages.items()},
                state=copy.deepcopy(found.state) if include_state else {},
                error=found.error,
                labels=dict(found.labels),
                priority=found.priority,
                waits=copy.deepcopy(found.waits),
            )

    def run_status(self, *, run_id: str) -> RunStatus | None:
        with self._lock:
            found = self._runs.get(run_id)
            return found.status if found is not None else None

    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int:
        self.check_state(state=snapshot.state)
        with self._lock:
            current = self._runs.get(snapshot.run_id)
            if current is None:
                raise RunNotFoundError(f"run {snapshot.run_id!r} not found")
            if current.version != expected_version:
                raise SnapshotConflictError(
                    f"run {snapshot.run_id!r} was modified concurrently "
                    f"(expected version {expected_version}, found {current.version})"
                )
            stored = copy.deepcopy(snapshot)
            stored.version = expected_version + 1
            self._runs[stored.run_id] = stored
            return stored.version

    def append_event(self, *, event: RunEvent) -> RunEvent:
        with self._lock:
            if event.run_id not in self._runs:
                raise RunNotFoundError(f"run {event.run_id!r} not found")
            timeline = self._events[event.run_id]
            seq = self._next_seq[event.run_id]
            self._next_seq[event.run_id] = seq + 1
            stored = RunEvent(
                run_id=event.run_id,
                seq=seq,
                type=event.type,
                at=event.at,
                stage=event.stage,
                data=copy.deepcopy(event.data),
            )
            timeline.append(stored)
            if self._max_events is not None and len(timeline) > self._max_events:
                del timeline[: len(timeline) - self._max_events]
            return stored

    def events(
        self,
        *,
        run_id: str,
        after_seq: int | None = None,
        limit: int | None = None,
        before_seq: int | None = None,
        tail: bool = False,
    ) -> list[RunEvent]:
        with self._lock:
            timeline = self._events.get(run_id)
            if timeline is None:
                return []
            if tail:
                pool = timeline if limit is None else timeline[-limit:]
            elif before_seq is not None:
                older = [event for event in timeline if event.seq < before_seq]
                pool = older if limit is None else older[-limit:]
            else:
                threshold = after_seq if after_seq is not None else 0
                pool = [event for event in timeline if event.seq > threshold]
                if limit is not None:
                    pool = pool[:limit]
            selected = [copy.deepcopy(event) for event in pool]
        return selected

    def all_events(
        self,
        *,
        after: EventPosition | None = None,
        run_id: str | None = None,
        types: Sequence[EventType] | None = None,
        limit: int = 50,
    ) -> list[RunEvent]:
        with self._lock:
            selected = [
                copy.deepcopy(event)
                for timeline in self._events.values()
                for event in timeline
                if (run_id is None or event.run_id == run_id)
                and (types is None or event.type in types)
            ]
        selected.sort(key=lambda item: (item.at, item.run_id, item.seq))
        if after is not None:
            marker = (after.at, after.run_id, after.seq)
            selected = [
                event
                for event in selected
                if (event.at, event.run_id, event.seq) > marker
            ]
        return selected[:limit]

    def runs(
        self,
        *,
        status: RunStatus | None = None,
        labels: Mapping[str, str] | None = None,
        limit: int = 50,
    ) -> list[RunSummary]:
        with self._lock:
            found = []
            for snapshot in self._runs.values():
                if status is not None and snapshot.status is not status:
                    continue
                if labels and any(
                    snapshot.labels.get(k) != v for k, v in labels.items()
                ):
                    continue
                found.append(snapshot)
        found.sort(key=lambda item: item.updated_at, reverse=True)
        return [snapshot.summary() for snapshot in found[:limit]]

    def query_runs(self, *, query: RunQuery) -> list[RunSummary]:
        with self._lock:
            matched = [
                snapshot
                for snapshot in self._runs.values()
                if _matches_run_query(snapshot, query)
            ]
        matched.sort(key=lambda item: _memory_run_sort_key(item, query))
        if query.after is not None:
            after_value, after_id = query.after
            matched = [
                snapshot
                for snapshot in matched
                if _after_cursor(
                    _run_sort_value(snapshot, query.sort_by),
                    snapshot.run_id,
                    after_value,
                    after_id,
                    query.descending,
                )
            ]
        return [snapshot.summary() for snapshot in matched[: query.limit]]

    def count_runs(self, *, query: RunQuery) -> int:
        with self._lock:
            return sum(
                1
                for snapshot in self._runs.values()
                if _matches_run_query(snapshot, query)
            )

    def run_counts(self, *, query: RunQuery) -> dict[str, dict[str, int]]:
        with self._lock:
            counts: dict[str, dict[str, int]] = {}
            for snapshot in self._runs.values():
                if not _matches_run_query(snapshot, query):
                    continue
                per_flow = counts.setdefault(snapshot.flow_name, {})
                key = snapshot.status.value
                per_flow[key] = per_flow.get(key, 0) + 1
            return counts

    def last_event_position(self) -> EventPosition | None:
        with self._lock:
            latest: RunEvent | None = None
            for timeline in self._events.values():
                for event in timeline:
                    if latest is None or (event.at, event.run_id, event.seq) > (
                        latest.at,
                        latest.run_id,
                        latest.seq,
                    ):
                        latest = event
            if latest is None:
                return None
            return EventPosition(at=latest.at, run_id=latest.run_id, seq=latest.seq)

    def enqueue_command(
        self,
        *,
        run_id: str,
        stage: str | None = None,
        kind: CommandKind = CommandKind.START,
        due_at: float | None = None,
        priority: int = 0,
    ) -> Command:
        with self._lock:
            if run_id not in self._runs:
                raise RunNotFoundError(f"run {run_id!r} not found")
            for existing in self._commands.values():
                if (
                    existing.run_id == run_id
                    and existing.stage == stage
                    and existing.kind is kind
                    and existing.status is CommandStatus.PENDING
                ):
                    return copy.deepcopy(existing)
            created = self._clock()
            command = Command(
                id=uuid.uuid4().hex,
                run_id=run_id,
                stage=stage,
                status=CommandStatus.PENDING,
                created_at=created,
                kind=kind,
                due_at=created if due_at is None else due_at,
                priority=priority,
            )
            self._commands[command.id] = command
            return copy.deepcopy(command)

    def _claimable(self, command: Command, now: float) -> bool:
        if command.status is not CommandStatus.PENDING:
            return False
        if command.due_at > now:
            return False
        run = self._runs.get(command.run_id)
        return run is not None and run.status is RunStatus.RUNNING

    def claim_command(self, *, worker_id: str, now: float | None = None) -> Command | None:
        with self._lock:
            self._reclaim_expired()
            moment = self._clock() if now is None else now
            pending = sorted(
                (item for item in self._commands.values() if self._claimable(item, moment)),
                key=lambda item: (-item.priority, item.due_at, item.created_at, item.id),
            )
            if not pending:
                return None
            command = pending[0]
            command.status = CommandStatus.CLAIMED
            command.claimed_at = self._clock()
            command.claimed_by = worker_id
            return copy.deepcopy(command)

    def next_pending_due(self, *, run_id: str) -> float | None:
        with self._lock:
            dues = [
                item.due_at
                for item in self._commands.values()
                if item.run_id == run_id and item.status is CommandStatus.PENDING
            ]
        return min(dues) if dues else None

    def has_open_command(self, *, run_id: str) -> bool:
        with self._lock:
            return any(
                item.run_id == run_id
                and item.status in (CommandStatus.PENDING, CommandStatus.CLAIMED)
                for item in self._commands.values()
            )

    def commands(
        self, *, run_id: str | None = None, limit: int = 100
    ) -> list[Command]:
        with self._lock:
            found = [
                copy.deepcopy(item)
                for item in self._commands.values()
                if run_id is None or item.run_id == run_id
            ]
        found.sort(key=lambda item: (-item.created_at, item.id))
        return found[:limit]

    def delete_run(self, *, run_id: str, expected_version: int | None = None) -> None:
        with self._lock:
            current = self._runs.get(run_id)
            if current is None:
                raise RunNotFoundError(f"run {run_id!r} not found")
            if expected_version is not None and current.version != expected_version:
                raise SnapshotConflictError(
                    f"run {run_id!r} was modified concurrently "
                    f"(expected version {expected_version}, found {current.version})"
                )
            del self._runs[run_id]
            self._events.pop(run_id, None)
            self._next_seq.pop(run_id, None)
            for command_id in [
                key for key, item in self._commands.items() if item.run_id == run_id
            ]:
                del self._commands[command_id]
            for signal_id in [
                key for key, item in self._signals.items() if item.run_id == run_id
            ]:
                del self._signals[signal_id]
            self._leases.pop(run_id, None)

    def _reclaim_expired(self) -> None:
        if self._command_lease is None:
            return
        cutoff = self._clock() - self._command_lease
        for command in self._commands.values():
            if (
                command.status is CommandStatus.CLAIMED
                and command.claimed_at is not None
                and command.claimed_at <= cutoff
            ):
                command.status = CommandStatus.PENDING
                command.claimed_at = None
                command.claimed_by = None

    def renew_command(self, *, command_id: str, worker_id: str) -> bool:
        with self._lock:
            command = self._commands.get(command_id)
            if (
                command is None
                or command.status is not CommandStatus.CLAIMED
                or command.claimed_by != worker_id
            ):
                return False
            command.claimed_at = self._clock()
            return True

    def complete_command(self, *, command_id: str, result: str, worker_id: str) -> None:
        with self._lock:
            command = self._commands.get(command_id)
            if command is None:
                raise CommandError(f"command {command_id!r} not found")
            if command.status is not CommandStatus.CLAIMED or command.claimed_by != worker_id:
                raise CommandError(
                    f"command {command_id!r} is not claimed by {worker_id!r}"
                )
            command.status = CommandStatus.DONE
            command.done_at = self._clock()
            command.result = result

    def try_admit_run(
        self,
        *,
        run_id: str,
        active_limit: int | None,
        label_limits: Mapping[str, int] | None,
        now: float | None = None,
    ) -> bool:
        with self._lock:
            target = self._runs.get(run_id)
            if target is None or target.status is not RunStatus.QUEUED:
                return False
            active = [run for run in self._runs.values() if run.status is RunStatus.RUNNING]
            if active_limit is not None and len(active) >= active_limit:
                return False
            for spec, limit in (label_limits or {}).items():
                key, sep, value = spec.partition(":")
                if not sep or target.labels.get(key) != value:
                    continue
                matching = sum(1 for run in active if run.labels.get(key) == value)
                if matching >= limit:
                    return False
            target.status = RunStatus.RUNNING
            target.version += 1
            target.updated_at = self._clock() if now is None else now
            return True

    def add_signal(
        self,
        *,
        run_id: str,
        name: str,
        payload: Any = None,
        signal_id: str | None = None,
    ) -> tuple[SignalRecord, bool]:
        try:
            self._codec.dumps(payload)
        except (TypeError, ValueError) as error:
            raise StateSerializationError(f"signal payload is not serializable: {error}") from error
        with self._lock:
            if run_id not in self._runs:
                raise RunNotFoundError(f"run {run_id!r} not found")
            record_id = signal_id if signal_id is not None else uuid.uuid4().hex
            existing = self._signals.get(record_id)
            if existing is not None:
                if (
                    existing.run_id != run_id
                    or existing.name != name
                    or existing.payload != payload
                ):
                    raise SignalConflictError(
                        f"signal id {record_id!r} was already used with a different request"
                    )
                return copy.deepcopy(existing), False
            record = SignalRecord(
                id=record_id,
                run_id=run_id,
                name=name,
                payload=copy.deepcopy(payload),
                created_at=self._clock(),
            )
            self._signals[record.id] = record
            return copy.deepcopy(record), True

    def signal_record(self, *, signal_id: str) -> SignalRecord | None:
        with self._lock:
            found = self._signals.get(signal_id)
            return copy.deepcopy(found) if found is not None else None

    def pending_signals(
        self, *, run_id: str, name: str | None = None
    ) -> list[SignalRecord]:
        with self._lock:
            found = [
                record
                for record in self._signals.values()
                if record.run_id == run_id
                and record.status == "pending"
                and (name is None or record.name == name)
            ]
        found.sort(key=lambda item: (item.created_at, item.id))
        return [copy.deepcopy(item) for item in found]

    def ack_signals(self, *, signal_ids: Sequence[str]) -> None:
        with self._lock:
            for signal_id in signal_ids:
                record = self._signals.get(signal_id)
                if record is not None and record.status == "pending":
                    record.status = "acked"
                    record.acked_at = self._clock()

    def claim_run(self, *, run_id: str, owner: str, lease: float) -> bool:
        if lease <= 0:
            raise ValueError("lease must be > 0")
        now = self._clock()
        with self._lock:
            if run_id not in self._runs:
                raise RunNotFoundError(f"run {run_id!r} not found")
            current = self._leases.get(run_id)
            if current is not None and current[1] > now and current[0] != owner:
                return False
            self._leases[run_id] = (owner, now + lease)
            return True

    def renew_run(self, *, run_id: str, owner: str, lease: float) -> bool:
        if lease <= 0:
            raise ValueError("lease must be > 0")
        with self._lock:
            current = self._leases.get(run_id)
            if current is None or current[0] != owner:
                return False
            self._leases[run_id] = (owner, self._clock() + lease)
            return True

    def release_run(self, *, run_id: str, owner: str) -> None:
        with self._lock:
            current = self._leases.get(run_id)
            if current is not None and current[0] == owner:
                del self._leases[run_id]

    def run_owner(self, *, run_id: str) -> str | None:
        with self._lock:
            current = self._leases.get(run_id)
            if current is not None and current[1] > self._clock():
                return current[0]
            return None

    def claim_resource(
        self, *, kind: str, id: str, owner: str, lease: float
    ) -> bool:
        validate_resource_call(kind=kind, id=id, owner=owner, lease=lease)
        with self._lock:
            now = self._clock()
            key = (kind, id)
            current = self._resource_leases.get(key)
            if current is not None and current.expires_at > now and current.owner != owner:
                return False
            acquired_at = (
                current.acquired_at
                if current is not None and current.owner == owner
                else now
            )
            self._resource_leases[key] = ResourceLease(
                kind=kind,
                id=id,
                owner=owner,
                acquired_at=acquired_at,
                expires_at=now + lease,
            )
            return True

    def renew_resource(
        self, *, kind: str, id: str, owner: str, lease: float
    ) -> bool:
        validate_resource_call(kind=kind, id=id, owner=owner, lease=lease)
        with self._lock:
            current = self._resource_leases.get((kind, id))
            if current is None or current.owner != owner:
                return False
            self._resource_leases[(kind, id)] = ResourceLease(
                kind=kind,
                id=id,
                owner=owner,
                acquired_at=current.acquired_at,
                expires_at=self._clock() + lease,
            )
            return True

    def release_resource(self, *, kind: str, id: str, owner: str) -> None:
        validate_resource_call(kind=kind, id=id, owner=owner)
        with self._lock:
            current = self._resource_leases.get((kind, id))
            if current is not None and current.owner == owner:
                del self._resource_leases[(kind, id)]

    def resource_lease(self, *, kind: str, id: str) -> ResourceLease | None:
        validate_resource_call(kind=kind, id=id)
        with self._lock:
            return self._resource_leases.get((kind, id))

    def resources(
        self, *, kind: str | None = None, limit: int = 50
    ) -> list[ResourceLease]:
        with self._lock:
            found = [
                item
                for item in self._resource_leases.values()
                if kind is None or item.kind == kind
            ]
        found.sort(key=lambda item: (item.expires_at, item.kind, item.id))
        return found[:limit]


def _run_sort_value(snapshot: RunSnapshot, sort_by: str) -> float | int:
    if sort_by == "created_at":
        return snapshot.created_at
    if sort_by == "priority":
        return snapshot.priority
    return snapshot.updated_at


def _matches_run_query(snapshot: RunSnapshot, query: RunQuery) -> bool:
    if query.statuses and snapshot.status not in query.statuses:
        return False
    if query.flow_name is not None and snapshot.flow_name != query.flow_name:
        return False
    for key, value in query.labels:
        if snapshot.labels.get(key) != value:
            return False
    if query.created_after is not None and snapshot.created_at < query.created_after:
        return False
    if query.created_before is not None and snapshot.created_at > query.created_before:
        return False
    if query.updated_after is not None and snapshot.updated_at < query.updated_after:
        return False
    if query.updated_before is not None and snapshot.updated_at > query.updated_before:
        return False
    if query.q:
        haystack = _run_search_haystack(snapshot, query.q_field)
        tokens = query.q.casefold().split()
        if any(token not in haystack for token in tokens):
            return False
    return True


def _label_search_text(labels: Mapping[str, str]) -> str:
    parts: list[str] = []
    for key, value in labels.items():
        parts.extend((f"{key}={value}", f"{key}:{value}", key, value))
    return " ".join(parts)


def _run_search_haystack(snapshot: RunSnapshot, field: str) -> str:
    if field == "run_id":
        return snapshot.run_id.casefold()
    if field == "flow":
        return snapshot.flow_name.casefold()
    if field == "label":
        return _label_search_text(snapshot.labels).casefold()
    return " ".join(
        (
            snapshot.run_id,
            snapshot.flow_name,
            snapshot.status.value,
            snapshot.error or "",
            _label_search_text(snapshot.labels),
        )
    ).casefold()


def _memory_run_sort_key(snapshot: RunSnapshot, query: RunQuery) -> tuple[float | int, str]:
    value = _run_sort_value(snapshot, query.sort_by)
    if query.descending:
        return -value, snapshot.run_id
    return value, snapshot.run_id


def _after_cursor(
    value: float | int,
    run_id: str,
    after_value: float | int,
    after_id: str,
    descending: bool,
) -> bool:
    if descending:
        return value < after_value or (value == after_value and run_id > after_id)
    return value > after_value or (value == after_value and run_id > after_id)


__all__ = ["InMemoryStateStore", "StateStore"]
