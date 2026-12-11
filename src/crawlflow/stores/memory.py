"""In-memory StateStore: the default backend, visible to a single process only."""

from __future__ import annotations

import copy
import threading
import time
import uuid
from collections.abc import Callable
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
                parent_run_id=found.parent_run_id,
            )

    def run_status(self, *, run_id: str) -> RunStatus | None:
        with self._lock:
            found = self._runs.get(run_id)
            return found.status if found is not None else None

    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int:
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
                data=dict(event.data),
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

    def runs(self, *, status: RunStatus | None = None, limit: int = 50) -> list[RunSummary]:
        with self._lock:
            found = [
                snapshot
                for snapshot in self._runs.values()
                if status is None or snapshot.status is status
            ]
        found.sort(key=lambda item: item.updated_at, reverse=True)
        return [snapshot.summary() for snapshot in found[:limit]]

    def children(self, *, run_id: str) -> list[RunSummary]:
        with self._lock:
            found = [
                snapshot
                for snapshot in self._runs.values()
                if snapshot.parent_run_id == run_id
            ]
        found.sort(key=lambda item: item.created_at)
        return [snapshot.summary() for snapshot in found]

    def enqueue_command(
        self,
        *,
        run_id: str,
        stage: str | None = None,
        kind: CommandKind = CommandKind.START,
    ) -> Command:
        with self._lock:
            if run_id not in self._runs:
                raise RunNotFoundError(f"run {run_id!r} not found")
            for existing in self._commands.values():
                if (
                    existing.run_id == run_id
                    and existing.stage == stage
                    and existing.kind is kind
                    and existing.status in (CommandStatus.PENDING, CommandStatus.CLAIMED)
                ):
                    return copy.deepcopy(existing)
            command = Command(
                id=uuid.uuid4().hex,
                run_id=run_id,
                stage=stage,
                status=CommandStatus.PENDING,
                created_at=self._clock(),
                kind=kind,
            )
            self._commands[command.id] = command
            return copy.deepcopy(command)

    def claim_command(self, *, worker_id: str) -> Command | None:
        with self._lock:
            self._reclaim_expired()
            pending = sorted(
                (item for item in self._commands.values() if item.status is CommandStatus.PENDING),
                key=lambda item: (item.created_at, item.id),
            )
            if not pending:
                return None
            command = pending[0]
            command.status = CommandStatus.CLAIMED
            command.claimed_at = self._clock()
            command.claimed_by = worker_id
            return copy.deepcopy(command)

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
