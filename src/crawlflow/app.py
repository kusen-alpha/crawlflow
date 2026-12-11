"""Unified assembly for long-running hosts.

``App`` owns the executor, flow registry, worker pool and control plane so
hosts stop rebuilding that wiring themselves. Events, retries, starts, pause,
resume and sub-runs all go through the same object.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from collections.abc import Callable, Sequence
from typing import Any

from .control.core import ConflictError, ControlPlane
from .errors import FlowConfigError, RunLockedError, RunNotFoundError, SubRunError
from .executor import Executor
from .flow import Flow
from .hooks import EventHooks, RunEventListener
from .registry import FlowRegistry
from .state import Command, CommandKind, RunSnapshot, RunStatus, StateStore
from .worker import run_worker

logger = logging.getLogger("crawlflow.app")

_STOPPED = frozenset(
    {RunStatus.PAUSED, RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED}
)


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
        visible_stages: set[str] | None = None,
        executor: Executor | None = None,
        run_lease: float | None = 30.0,
        strict_events: bool = False,
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be >= 1")
        if poll_interval <= 0:
            raise ValueError("poll_interval must be > 0")
        if run_lease is not None and run_lease <= 0:
            raise ValueError("run_lease must be > 0 or None")
        hooks = EventHooks(store, strict=strict_events)
        for listener in on_event:
            hooks.add(listener)
        self._store = hooks
        self._executor = executor if executor is not None else Executor()
        self._owns_executor = executor is None
        self._registry = FlowRegistry(
            store=hooks,
            executor=self._executor,
            subrunner=_AppSubRunner(self),
            run_lease=run_lease,
        )
        for flow in flows:
            self._registry.add(flow)
        self._control = ControlPlane(
            store=hooks,
            visible_stages=visible_stages,
            descendants=self._stage_descendants,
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
        """Start the worker pool and re-queue runs left running by a crash."""
        with self._lock:
            if self._opened:
                raise RuntimeError("App is already open")
            self._opened = True
        self._recover_running()
        reaper = threading.Thread(
            target=self._reap_orphans,
            name="crawlflow-reaper",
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
        self, *, flow: str, run_id: str | None = None, state: dict[str, Any] | None = None
    ) -> RunSnapshot:
        """Create a run and enqueue its execution; returns immediately."""
        self._require_open()
        resolved = run_id if run_id is not None else uuid.uuid4().hex[:12]
        engine = self._registry.engine(flow)
        snapshot = engine.create(run_id=resolved, initial_state=state)
        self._store.enqueue_command(run_id=resolved, kind=CommandKind.START)
        return snapshot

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

    def router(self, *, prefix: str = "/runs") -> Any:
        """FastAPI router with control-plane routes, start and flow listing."""
        from .control.fastapi import build_app_router

        return build_app_router(app=self, prefix=prefix)

    # --------------------------------------------------------------- sub-runs

    def create_child(
        self,
        *,
        parent_run_id: str,
        flow: str,
        state: dict[str, Any],
        run_id: str | None,
    ) -> str:
        engine = self._registry.engine(flow)
        resolved = run_id if run_id is not None else uuid.uuid4().hex[:12]
        engine.create(run_id=resolved, initial_state=state, parent_run_id=parent_run_id)
        return resolved

    def execute_child(self, run_id: str) -> None:
        snapshot = self._store.snapshot(run_id=run_id)
        if snapshot is None:
            raise RunNotFoundError(f"run {run_id!r} not found")
        self._registry.engine(snapshot.flow_name).resume(run_id=run_id)

    def wait_for_children(
        self,
        *,
        run_ids: Sequence[str],
        abort: Callable[[], bool],
        timeout: float | None = None,
    ) -> None:
        deadline = None if timeout is None else time.monotonic() + timeout
        for run_id in run_ids:

            def poll(child_id: str = run_id) -> bool:
                status = self._store.run_status(run_id=child_id)
                return status is None or status in _STOPPED

            remaining = (
                None if deadline is None else max(0.0, deadline - time.monotonic())
            )
            if not self._executor.wait_stopped(
                run_id, poll, timeout=remaining, abort=abort
            ):
                if abort():
                    return
                raise SubRunError(
                    f"timed out after {timeout}s waiting for sub-runs {list(run_ids)}"
                )

    # -------------------------------------------------------------- internals

    def _stage_descendants(self, flow_name: str, stage: str) -> Sequence[str]:
        try:
            engine = self._registry.engine(flow_name)
        except FlowConfigError:
            return ()
        return tuple(engine.flow.descendants(stage))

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


class _AppSubRunner:
    """Adapts :class:`App` to the engine's ``SubRunner`` protocol."""

    def __init__(self, app: App) -> None:
        self._app = app

    def create_child(
        self,
        *,
        parent_run_id: str,
        flow: str,
        state: dict[str, Any],
        run_id: str | None,
    ) -> str:
        return self._app.create_child(
            parent_run_id=parent_run_id, flow=flow, state=state, run_id=run_id
        )

    def execute(self, run_id: str) -> None:
        self._app.execute_child(run_id)

    def wait(
        self,
        *,
        run_ids: Sequence[str],
        abort: Callable[[], bool],
        timeout: float | None = None,
    ) -> None:
        self._app.wait_for_children(run_ids=run_ids, abort=abort, timeout=timeout)
