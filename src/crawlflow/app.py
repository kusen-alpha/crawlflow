"""Unified assembly for long-running hosts.

``App`` owns the executor, flow registry, worker pool and control plane so
hosts stop rebuilding that wiring themselves. Events, retries, starts, pause
and resume all go through the same object.
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
import uuid
from collections.abc import Mapping, Sequence
from typing import Any

from .control.core import ConflictError, ControlError, ControlPlane
from .errors import RunLockedError, RunNotFoundError
from .executor import Executor
from .flow import Flow
from .hooks import EventHooks, RunEventListener
from .log_context import install_log_context_filter
from .registry import FlowRegistry
from .state import (
    Command,
    CommandKind,
    EventType,
    RunEvent,
    RunSnapshot,
    RunStatus,
    StateStore,
)
from .worker import run_worker

logger = logging.getLogger("crawlflow.app")


class App:
    """One object to assemble crawlflow inside a long-running service."""

    def __init__(
        self,
        *,
        store: StateStore,
        flows: Sequence[Flow[Any]],
        workers: int = 4,
        poll_interval: float = 0.2,
        on_event: Sequence[RunEventListener] = (),
        executor: Executor | None = None,
        run_lease: float | None = 30.0,
        strict_events: bool = False,
        max_active_runs: int | None = None,
        label_limits: Mapping[str, int] | None = None,
        log_context: bool = False,
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be >= 1")
        if poll_interval <= 0:
            raise ValueError("poll_interval must be > 0")
        if run_lease is not None and run_lease <= 0:
            raise ValueError("run_lease must be > 0 or None")
        if max_active_runs is not None and max_active_runs < 1:
            raise ValueError("max_active_runs must be >= 1 or None")
        parsed_limits: dict[str, int] | None = None
        if label_limits:
            parsed_limits = {}
            for spec, limit in label_limits.items():
                key, sep, value = spec.partition(":")
                if not sep or not key or not value:
                    raise ValueError("label limits must use 'key:value' keys")
                if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
                    raise ValueError("label limits must be positive integers")
                parsed_limits[spec] = limit
        self._max_active_runs = max_active_runs
        self._label_limits = parsed_limits
        hooks = EventHooks(store, strict=strict_events)
        for listener in on_event:
            hooks.add(listener)
        self._store = hooks
        self._executor = executor if executor is not None else Executor()
        self._owns_executor = executor is None
        self._registry = FlowRegistry(
            store=hooks,
            executor=self._executor,
            run_lease=run_lease,
            defer_retries=True,
        )
        for flow in flows:
            self._registry.add(flow)
        self._control = ControlPlane(
            store=hooks,
            admit=self._admit_run,
            on_terminal=self._close_engine_scope,
        )
        self._workers = workers
        self._poll_interval = poll_interval
        self._recover_interval = max(poll_interval, 0.5)
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._lock = threading.Lock()
        self._active: set[str] = set()
        self._active_lock = threading.Lock()
        self._opened = False
        if log_context:
            install_log_context_filter()

    @property
    def store(self) -> StateStore:
        return self._store

    @property
    def control(self) -> ControlPlane:
        return self._control

    @property
    def executor(self) -> Executor:
        return self._executor

    def flows(self) -> list[str]:
        return self._registry.flows()

    def open(self) -> App:
        """Start the worker pool, scheduler and crash-recovery loops."""
        with self._lock:
            if self._opened:
                raise RuntimeError("App is already open")
            self._opened = True
        self._recover_running()
        reaper = threading.Thread(
            target=self._reap_orphans,
            name="crawlflow-scheduler",
            daemon=True,
        )
        reaper.start()
        self._threads.append(reaper)
        for index in range(self._workers):
            thread = threading.Thread(
                target=run_worker,
                kwargs={
                    "store": self._store,
                    "worker_id": f"crawlflow-worker-{index}",
                    "runner": self._execute,
                    "interval": self._poll_interval,
                    "stop": self._stop,
                },
                name=f"crawlflow-worker-{index}",
                daemon=True,
            )
            thread.start()
            self._threads.append(thread)
        return self

    def close(self) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join(timeout=5.0)
        self._threads.clear()
        self._registry.close()
        if self._owns_executor:
            self._executor.shutdown(wait=True)
        with self._lock:
            self._opened = False

    def __enter__(self) -> App:
        return self.open()

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    # ------------------------------------------------------------- lifecycle

    def start(
        self,
        *,
        flow: str,
        run_id: str | None = None,
        state: dict[str, Any] | None = None,
        labels: Mapping[str, str] | None = None,
        priority: int = 0,
        delay: float = 0.0,
    ) -> RunSnapshot:
        """Create a run and enqueue its execution; returns immediately."""
        self._require_open()
        if isinstance(priority, bool) or not isinstance(priority, int):
            raise ValueError("priority must be an integer")
        if delay < 0:
            raise ValueError("delay must be >= 0")
        normalized_labels = _normalize_labels(labels)
        resolved = run_id if run_id is not None else uuid.uuid4().hex[:12]
        engine = self._registry.engine(flow)
        use_admission = (
            self._max_active_runs is not None or self._label_limits is not None
        )
        initial_status = (
            RunStatus.QUEUED if (use_admission or delay > 0) else RunStatus.RUNNING
        )
        snapshot = engine.create(
            run_id=resolved,
            initial_state=state,
            status=initial_status,
            labels=normalized_labels,
            priority=priority,
        )
        due_at = None if delay <= 0 else time.time() + delay
        self._store.enqueue_command(
            run_id=resolved,
            kind=CommandKind.START,
            due_at=due_at,
            priority=priority,
        )
        if initial_status is RunStatus.QUEUED and delay <= 0:
            self._admit_run(resolved)
        latest = self._store.snapshot(run_id=resolved)
        return latest if latest is not None else snapshot

    def resume(self, *, run_id: str) -> RunSnapshot:
        """Re-queue a paused or cancelled run for execution."""
        self._require_open()
        snapshot = self._store.snapshot(run_id=run_id)
        if snapshot is None:
            raise RunNotFoundError(f"run {run_id!r} not found")
        if snapshot.status is RunStatus.SUCCEEDED:
            raise ConflictError(f"run {run_id!r} already succeeded")
        self._await_idle(run_id)
        self._control.resume(run_id=run_id)
        return self._store.snapshot(run_id=run_id) or snapshot

    def router(
        self, *, prefix: str = "/runs", ui_prefix: str | None = "/ui"
    ) -> Any:
        """FastAPI router with control-plane routes, start, flows and the console."""
        from .control.fastapi import build_app_router

        return build_app_router(app=self, prefix=prefix, ui_prefix=ui_prefix)

    # -------------------------------------------------------------- internals

    def _admit_run(self, run_id: str) -> bool:
        admitted = self._store.try_admit_run(
            run_id=run_id,
            active_limit=self._max_active_runs,
            label_limits=self._label_limits,
        )
        if not admitted:
            return False
        snapshot = self._store.snapshot(run_id=run_id, include_state=False)
        if snapshot is not None and not any(
            record.visits for record in snapshot.stages.values()
        ):
            self._store.append_event(
                event=RunEvent(
                    run_id=run_id,
                    seq=0,
                    type=EventType.RUN_STARTED,
                    at=time.time(),
                    stage=None,
                    data={},
                )
            )
        return True

    def _dispatch_queued(self) -> None:
        due_now = time.time()
        try:
            queued = self._store.runs(status=RunStatus.QUEUED, limit=1000)
        except Exception:
            logger.exception("failed to scan queued runs")
            return
        queued.sort(key=lambda item: (-item.priority, item.created_at))
        for summary in queued:
            try:
                due = self._store.next_pending_due(run_id=summary.run_id)
                if due is None or due > due_now:
                    continue
                self._admit_run(summary.run_id)
            except Exception:
                logger.exception("failed to admit queued run %s", summary.run_id)

    def _expire_waits(self) -> None:
        now = time.time()
        try:
            waiting = self._store.runs(status=RunStatus.WAITING, limit=1000)
        except Exception:
            logger.exception("failed to scan waiting runs")
            return
        for summary in waiting:
            try:
                snapshot = self._store.snapshot(run_id=summary.run_id)
                if snapshot is None:
                    continue
                for item in snapshot.waits:
                    if item.deadline is None or item.deadline > now:
                        continue
                    if self._store.pending_signals(
                        run_id=summary.run_id, name=item.name
                    ):
                        continue
                    with contextlib.suppress(ControlError, ConflictError):
                        self._control.expire_wait(
                            run_id=summary.run_id,
                            name=item.name,
                            deadline=item.deadline,
                        )
                    break
            except Exception:
                logger.exception("failed to expire waits for %s", summary.run_id)

    def _close_engine_scope(self, run_id: str) -> None:
        try:
            snapshot = self._store.snapshot(run_id=run_id, include_state=False)
            if snapshot is None:
                return
            self._registry.engine(snapshot.flow_name).close_run_scope(run_id)
        except Exception:
            logger.exception("could not close run scope for %s", run_id)

    def _recover_running(self) -> None:
        """Re-queue RUNNING runs whose owner vanished (lease expired or released)."""
        try:
            running = self._store.runs(status=RunStatus.RUNNING, limit=1000)
        except Exception:
            logger.exception("failed to scan running runs")
            return
        queued = 0
        for summary in running:
            try:
                if self._store.run_owner(run_id=summary.run_id) is not None:
                    continue
                if self._store.next_pending_due(run_id=summary.run_id) is not None:
                    continue
                self._store.enqueue_command(
                    run_id=summary.run_id, kind=CommandKind.START
                )
                queued += 1
            except Exception:
                logger.exception("failed to re-queue run %s", summary.run_id)
        if queued:
            logger.info("re-queued %d orphaned running run(s)", queued)

    def _reap_orphans(self) -> None:
        while not self._stop.wait(self._recover_interval):
            self._recover_running()
            self._dispatch_queued()
            self._expire_waits()

    def _execute(self, command: Command) -> None:
        with self._active_lock:
            self._active.add(command.run_id)
        try:
            snapshot = self._store.snapshot(run_id=command.run_id)
            if snapshot is None:
                raise RunNotFoundError(f"run {command.run_id!r} not found")
            if snapshot.status is not RunStatus.RUNNING:
                return
            try:
                self._registry.engine(snapshot.flow_name).resume(run_id=command.run_id)
            except RunLockedError:
                logger.info(
                    "run %s is owned by another driver; skipping duplicate command",
                    command.run_id,
                )
        finally:
            with self._active_lock:
                self._active.discard(command.run_id)

    def _await_idle(self, run_id: str, timeout: float = 5.0) -> None:
        """Wait for an executor of ``run_id`` in this process to stop.

        A cancelled run keeps executing until its next checkpoint, so
        re-queueing it earlier would put two writers on one run.
        """
        deadline = time.time() + timeout
        while True:
            with self._active_lock:
                if run_id not in self._active:
                    return
            if time.time() >= deadline:
                raise ConflictError(
                    f"run {run_id!r} is still being executed; retry once it stops"
                )
            time.sleep(0.02)

    def _require_open(self) -> None:
        if not self._opened:
            raise RuntimeError("App is not open; call open() first")


def _normalize_labels(labels: Mapping[str, str] | None) -> dict[str, str]:
    if labels is None:
        return {}
    if not isinstance(labels, Mapping):
        raise ValueError("labels must be a mapping of strings to strings")
    normalized: dict[str, str] = {}
    for key, value in labels.items():
        if not isinstance(key, str) or not key:
            raise ValueError("label keys must be non-empty strings")
        if not isinstance(value, str):
            raise ValueError("label values must be strings")
        normalized[key] = value
    return normalized
