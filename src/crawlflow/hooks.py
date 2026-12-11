"""In-process event observation for any StateStore backend."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import Any

from .state import (
    Command,
    CommandKind,
    RunEvent,
    RunSnapshot,
    RunStatus,
    RunSummary,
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
        with self._lock:
            listeners = tuple(self._listeners)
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
    ) -> list[RunEvent]:
        return self._store.events(run_id=run_id, after_seq=after_seq, limit=limit)

    def runs(
        self, *, status: RunStatus | None = None, limit: int = 50
    ) -> list[RunSummary]:
        return self._store.runs(status=status, limit=limit)

    def children(self, *, run_id: str) -> list[RunSummary]:
        return self._store.children(run_id=run_id)

    def enqueue_command(
        self,
        *,
        run_id: str,
        stage: str | None = None,
        kind: CommandKind = CommandKind.START,
    ) -> Command:
        return self._store.enqueue_command(run_id=run_id, stage=stage, kind=kind)

    def claim_command(self, *, worker_id: str) -> Command | None:
        return self._store.claim_command(worker_id=worker_id)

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
