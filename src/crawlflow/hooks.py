"""In-process event observation for any StateStore backend."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from .state import (
    Command,
    CommandKind,
    EventPosition,
    EventType,
    ResourceLease,
    RunEvent,
    RunQuery,
    RunSnapshot,
    RunStatus,
    RunSummary,
    SignalRecord,
    StateStore,
)

logger = logging.getLogger("crawlflow.hooks")

RunEventListener = Callable[[RunEvent], None]


class EventHooks:
    """Wraps a StateStore and notifies listeners after every appended event.

    Hand the wrapper to engines, control planes and workers so every writer
    feeds the same listener set. By default a failing listener is logged and
    isolated: observers must never change engine semantics. Pass ``strict=True``
    to re-raise the first listener failure instead (useful in tests, unsafe for
    production because a broken observer can then fail a run).
    """

    def __init__(
        self,
        store: StateStore,
        *,
        on_event: RunEventListener | None = None,
        strict: bool = False,
    ) -> None:
        self._store = store
        self._strict = strict
        self._listeners: list[RunEventListener] = []
        self._named: dict[str, list[RunEventListener]] = {}
        self._lock = threading.Lock()
        if on_event is not None:
            self._listeners.append(on_event)

    @property
    def store(self) -> StateStore:
        return self._store

    @property
    def command_lease(self) -> float | None:
        return self._store.command_lease

    def add(self, listener: RunEventListener) -> None:
        with self._lock:
            self._listeners.append(listener)

    def remove(self, listener: RunEventListener) -> None:
        with self._lock:
            if listener in self._listeners:
                self._listeners.remove(listener)

    def subscribe(self, name: str, listener: RunEventListener) -> None:
        if not isinstance(name, str) or not name:
            raise ValueError("event name must be a non-empty string")
        if not callable(listener):
            raise TypeError("event listener must be callable")
        with self._lock:
            self._named.setdefault(name, []).append(listener)

    def unsubscribe(self, name: str, listener: RunEventListener) -> None:
        with self._lock:
            bucket = self._named.get(name)
            if bucket and listener in bucket:
                bucket.remove(listener)
            if bucket == []:
                self._named.pop(name, None)

    def create_run(self, *, snapshot: RunSnapshot) -> RunSnapshot:
        return self._store.create_run(snapshot=snapshot)

    def snapshot(self, *, run_id: str, include_state: bool = True) -> RunSnapshot | None:
        return self._store.snapshot(run_id=run_id, include_state=include_state)

    def run_status(self, *, run_id: str) -> RunStatus | None:
        return self._store.run_status(run_id=run_id)

    def check_state(self, *, state: dict[str, Any]) -> None:
        self._store.check_state(state=state)

    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int:
        return self._store.save_snapshot(
            snapshot=snapshot, expected_version=expected_version
        )

    def append_event(self, *, event: RunEvent) -> RunEvent:
        stored = self._store.append_event(event=event)
        raw_name = stored.data.get("name")
        event_name = (
            raw_name
            if stored.type is EventType.CUSTOM and isinstance(raw_name, str)
            else stored.type.value
        )
        with self._lock:
            listeners = (*self._listeners, *self._named.get(event_name, ()))
        failure: Exception | None = None
        for listener in listeners:
            try:
                listener(stored)
            except Exception as error:
                logger.exception("event listener failed for %s", stored.type.value)
                if failure is None:
                    failure = error
        if failure is not None and self._strict:
            raise failure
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
        return self._store.events(
            run_id=run_id,
            after_seq=after_seq,
            limit=limit,
            before_seq=before_seq,
            tail=tail,
        )

    def all_events(
        self,
        *,
        after: EventPosition | None = None,
        run_id: str | None = None,
        types: Sequence[EventType] | None = None,
        limit: int = 50,
    ) -> list[RunEvent]:
        return self._store.all_events(
            after=after, run_id=run_id, types=types, limit=limit
        )

    def runs(
        self,
        *,
        status: RunStatus | None = None,
        labels: Mapping[str, str] | None = None,
        limit: int = 50,
    ) -> list[RunSummary]:
        if labels is None:
            return self._store.runs(status=status, limit=limit)
        return self._store.runs(status=status, labels=labels, limit=limit)

    def query_runs(self, *, query: RunQuery) -> list[RunSummary]:
        return self._store.query_runs(query=query)

    def count_runs(self, *, query: RunQuery) -> int:
        return self._store.count_runs(query=query)

    def run_counts(self, *, query: RunQuery) -> dict[str, dict[str, int]]:
        return self._store.run_counts(query=query)

    def last_event_position(self) -> EventPosition | None:
        return self._store.last_event_position()

    def enqueue_command(
        self,
        *,
        run_id: str,
        stage: str | None = None,
        kind: CommandKind = CommandKind.START,
        due_at: float | None = None,
        priority: int = 0,
    ) -> Command:
        if due_at is None and priority == 0:
            return self._store.enqueue_command(run_id=run_id, stage=stage, kind=kind)
        return self._store.enqueue_command(
            run_id=run_id,
            stage=stage,
            kind=kind,
            due_at=due_at,
            priority=priority,
        )

    def claim_command(self, *, worker_id: str, now: float | None = None) -> Command | None:
        if now is None:
            return self._store.claim_command(worker_id=worker_id)
        return self._store.claim_command(worker_id=worker_id, now=now)

    def next_pending_due(self, *, run_id: str) -> float | None:
        return self._store.next_pending_due(run_id=run_id)

    def has_open_command(self, *, run_id: str) -> bool:
        return self._store.has_open_command(run_id=run_id)

    def commands(
        self, *, run_id: str | None = None, limit: int = 100
    ) -> list[Command]:
        return self._store.commands(run_id=run_id, limit=limit)

    def delete_run(
        self, *, run_id: str, expected_version: int | None = None
    ) -> None:
        self._store.delete_run(run_id=run_id, expected_version=expected_version)

    def try_admit_run(
        self,
        *,
        run_id: str,
        active_limit: int | None,
        label_limits: Mapping[str, int] | None,
        now: float | None = None,
    ) -> bool:
        return self._store.try_admit_run(
            run_id=run_id,
            active_limit=active_limit,
            label_limits=label_limits,
            now=now,
        )

    def add_signal(
        self,
        *,
        run_id: str,
        name: str,
        payload: Any = None,
        signal_id: str | None = None,
    ) -> tuple[SignalRecord, bool]:
        return self._store.add_signal(
            run_id=run_id, name=name, payload=payload, signal_id=signal_id
        )

    def signal_record(self, *, signal_id: str) -> SignalRecord | None:
        return self._store.signal_record(signal_id=signal_id)

    def pending_signals(
        self, *, run_id: str, name: str | None = None
    ) -> list[SignalRecord]:
        return self._store.pending_signals(run_id=run_id, name=name)

    def ack_signals(self, *, signal_ids: Sequence[str]) -> None:
        self._store.ack_signals(signal_ids=signal_ids)

    def renew_command(self, *, command_id: str, worker_id: str) -> bool:
        return self._store.renew_command(command_id=command_id, worker_id=worker_id)

    def complete_command(
        self, *, command_id: str, result: str, worker_id: str
    ) -> None:
        self._store.complete_command(
            command_id=command_id, result=result, worker_id=worker_id
        )

    def claim_run(self, *, run_id: str, owner: str, lease: float) -> bool:
        return self._store.claim_run(run_id=run_id, owner=owner, lease=lease)

    def renew_run(self, *, run_id: str, owner: str, lease: float) -> bool:
        return self._store.renew_run(run_id=run_id, owner=owner, lease=lease)

    def release_run(self, *, run_id: str, owner: str) -> None:
        self._store.release_run(run_id=run_id, owner=owner)

    def run_owner(self, *, run_id: str) -> str | None:
        return self._store.run_owner(run_id=run_id)

    def claim_resource(
        self, *, kind: str, id: str, owner: str, lease: float
    ) -> bool:
        return self._store.claim_resource(
            kind=kind, id=id, owner=owner, lease=lease
        )

    def renew_resource(
        self, *, kind: str, id: str, owner: str, lease: float
    ) -> bool:
        return self._store.renew_resource(
            kind=kind, id=id, owner=owner, lease=lease
        )

    def release_resource(self, *, kind: str, id: str, owner: str) -> None:
        self._store.release_resource(kind=kind, id=id, owner=owner)

    def resource_lease(self, *, kind: str, id: str) -> ResourceLease | None:
        return self._store.resource_lease(kind=kind, id=id)

    def resources(
        self, *, kind: str | None = None, limit: int = 50
    ) -> list[ResourceLease]:
        if kind is None:
            return self._store.resources(limit=limit)
        return self._store.resources(kind=kind, limit=limit)
