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
    SnapshotConflictError,
    StateSerializationError,
)
from ..state import (
    Codec,
    Command,
    CommandKind,
    CommandStatus,
    JsonCodec,
    RunEvent,
    RunSnapshot,
    RunStatus,
    RunSummary,
    SignalRecord,
    StateStore,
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
    ) -> list[RunEvent]:
        with self._lock:
            timeline = self._events.get(run_id)
            if timeline is None:
                return []
            threshold = after_seq if after_seq is not None else 0
            selected = [
                copy.deepcopy(event) for event in timeline if event.seq > threshold
            ]
        return selected if limit is None else selected[:limit]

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

    def add_signal(self, *, run_id: str, name: str, payload: Any = None) -> SignalRecord:
        try:
            self._codec.dumps(payload)
        except (TypeError, ValueError) as error:
            raise StateSerializationError(f"signal payload is not serializable: {error}") from error
        with self._lock:
            if run_id not in self._runs:
                raise RunNotFoundError(f"run {run_id!r} not found")
            record = SignalRecord(
                id=uuid.uuid4().hex,
                run_id=run_id,
                name=name,
                payload=copy.deepcopy(payload),
                created_at=self._clock(),
            )
            self._signals[record.id] = record
            return copy.deepcopy(record)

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


__all__ = ["InMemoryStateStore", "StateStore"]
