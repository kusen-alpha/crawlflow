"""Event-flow engine: ordered stages, parallel job groups, retries and signals.

The engine never dedicates a thread to a run. ``resume`` submits the next
ready stage to the shared executor and the last job group to finish advances
the flow again, so a run only consumes threads while a stage is running.
"""

from __future__ import annotations

import asyncio
import copy
import inspect
import logging
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Generic, cast

from .context import Context, S
from .coordinator import Permit, Policy
from .errors import (
    CrawlflowError,
    ProcessExecutionError,
    ResourceError,
    ResourceLeaseError,
    RunExistsError,
    RunInterrupted,
    RunLockedError,
    RunNotFoundError,
    RunSuspended,
    SnapshotConflictError,
    StageTimeoutError,
    WaitTimeoutError,
)
from .executor import Executor
from .flow import Flow
from .log_context import (
    _reset_context,
    _set_context,
    current_log_context,
)
from .plan import group_stage_names
from .process_backend import ProcessPool, ProcessRequest, _ChildFlow  # noqa: F401
from .resources import (
    LeaseKeeper,
    ResourceRef,
    ResourceScope,
    release_resource,
    resolve_resource,
)
from .stage import (
    Backend,
    Hooks,
    Job,
    JobGroup,
    JobStep,
    OnError,
    Stage,
    StageGroup,
)
from .state import (
    CommandKind,
    EventType,
    JobSnapshot,
    RunEvent,
    RunSnapshot,
    RunStatus,
    SignalRecord,
    StageSnapshot,
    StageStatus,
    StateStore,
    WaitRecord,
)

logger = logging.getLogger("crawlflow.engine")

_STOPPED = frozenset(
    {
        RunStatus.QUEUED,
        RunStatus.WAITING,
        RunStatus.PAUSED,
        RunStatus.SUCCEEDED,
        RunStatus.FAILED,
        RunStatus.CANCELLED,
    }
)
_HALTED = frozenset({RunStatus.PAUSED, RunStatus.CANCELLED})
_REMOVED = object()


_RuntimeScope = ResourceScope


@dataclass
class _GroupPool:
    backend: Backend
    thread_pool: ThreadPoolExecutor
    process_pool: ProcessPool | None = None

    def shutdown(self) -> None:
        # May be called from one of the pool's own worker threads while a task
        # advances the run, so never join worker threads here.
        self.thread_pool.shutdown(wait=False)
        if self.process_pool is not None:
            self.process_pool.shutdown(wait=True)


@dataclass
class _RunState:
    lock: threading.RLock
    running: dict[str, object]
    scope: _RuntimeScope
    pools: dict[int, _GroupPool] = field(default_factory=dict)


@dataclass
class _StageAttempt:
    """Mutable state of one stage plan run (shared with parallel job threads)."""

    stage: Stage[Any]
    working: dict[str, Any]
    jobs: dict[str, JobSnapshot]
    interrupted: bool = False
    abort_failure: str | None = None
    abort_error: BaseException | None = None
    #: Keys written by on_error hooks; committed into the run state on failure.
    error_changes: dict[str, Any] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)
    suspended: RunSuspended | None = None
    deferred_at: float | None = None
    signal_reserved: set[str] = field(default_factory=set)
    signal_ack: dict[str, list[str]] = field(default_factory=dict)


class _ProcessJobError(CrawlflowError):
    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class _RunDeferred(Exception):
    def __init__(self, due_at: float) -> None:
        super().__init__(f"deferred until {due_at}")
        self.due_at = due_at


class _JobFailure(Exception):
    """A job with ``on_error="abort"`` failed after its own retries were exhausted."""


def _resume_summary(name: str, previous: JobSnapshot | None) -> JobSnapshot:
    if previous is None:
        return JobSnapshot(name=name)
    if previous.status in (StageStatus.SUCCEEDED, StageStatus.FAILED):
        return copy.deepcopy(previous)
    return JobSnapshot(
        name=name,
        attempts=previous.attempts,
        retry_at=previous.retry_at,
        retry_attempt=previous.retry_attempt,
    )


def _capacity(policy: Policy) -> float:
    capacity = policy.capacity
    return float("inf") if capacity is None else float(capacity)


def _listeners(
    hooks: Hooks[Any] | None, kind: str
) -> tuple[Callable[..., Any], ...]:
    return () if hooks is None else hooks._get(kind)


def _diff_dict(before: dict[str, Any], after: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    changed = {
        key: value
        for key, value in after.items()
        if key not in before or before[key] != value
    }
    removed = [key for key in before if key not in after]
    return changed, removed


def _apply_state_changes(
    target: dict[str, Any],
    changes: dict[str, Any],
    removed: list[str],
) -> None:
    target.update(changes)
    for key in removed:
        target.pop(key, None)


def _split_overlay(overlay: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    changes = {key: value for key, value in overlay.items() if value is not _REMOVED}
    removed = [key for key, value in overlay.items() if value is _REMOVED]
    return changes, removed


def _fresh_stage(stage: Stage[Any]) -> StageSnapshot:
    return StageSnapshot(
        name=stage.name,
        jobs={job.name: JobSnapshot(name=job.name) for job in stage.iter_jobs()},
    )


class Engine(Generic[S]):
    def __init__(
        self,
        *,
        flow: Flow[S],
        store: StateStore,
        executor: Executor | None = None,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] | None = None,
        run_lease: float | None = 30.0,
        defer_retries: bool = False,
        app_scope: ResourceScope | None = None,
    ) -> None:
        if run_lease is not None and run_lease <= 0:
            raise ValueError("run_lease must be > 0 or None")
        self._flow = flow
        self._store = store
        self._app_scope = app_scope
        self._lease_keeper = LeaseKeeper(store=store)
        self._executor = executor if executor is not None else Executor()
        self._owns_executor = executor is None
        self._sleep = sleep if sleep is not None else time.sleep
        self._clock = clock if clock is not None else time.time
        self._run_lease = run_lease
        self._owner_prefix = uuid.uuid4().hex
        self._states: dict[str, _RunState] = {}
        self._states_lock = threading.Lock()
        self._scopes: dict[str, _RuntimeScope] = {}
        self._scopes_lock = threading.Lock()
        self._coordination_enabled = True
        self._local_signals: Any = None
        self._defer_enabled = defer_retries

    @property
    def flow(self) -> Flow[S]:
        return self._flow

    @property
    def store(self) -> StateStore:
        return self._store

    @property
    def executor(self) -> Executor:
        return self._executor

    @property
    def app_scope(self) -> ResourceScope | None:
        return self._app_scope

    def close(self) -> None:
        """Finish in-flight stages, release the pool and close all run scopes."""
        if self._owns_executor:
            self._executor.shutdown(wait=True)
        with self._states_lock:
            states = list(self._states.values())
            self._states.clear()
        for state in states:
            pools = list(state.pools.values())
            state.pools.clear()
            for pool in pools:
                pool.shutdown()
        with self._scopes_lock:
            run_ids = list(self._scopes)
        for run_id in run_ids:
            self.close_run_scope(run_id)
        self._lease_keeper.close()

    def _scope_for(self, run_id: str) -> _RuntimeScope:
        with self._scopes_lock:
            scope = self._scopes.get(run_id)
            if scope is None:
                scope = _RuntimeScope()
                self._scopes[run_id] = scope
            return scope

    def close_run_scope(self, run_id: str, *, emit: bool = True) -> None:
        with self._scopes_lock:
            scope = self._scopes.pop(run_id, None)
        if scope is None:
            return
        for key, error in scope.close():
            logger.error("cleanup failed for run %s key %r: %s", run_id, key, error)
            if not emit:
                continue
            try:
                self._emit(
                    run_id=run_id,
                    type=EventType.CLEANUP_FAILED,
                    stage=None,
                    data={"key": key, "error": error},
                )
            except Exception:  # noqa: BLE001 - cleanup reporting is best effort
                logger.exception("could not record cleanup failure for run %s", run_id)

    def _close_task_scope(
        self,
        *,
        run_id: str,
        stage_name: str,
        job_name: str,
        scope: ResourceScope,
    ) -> None:
        for key, error in scope.close():
            logger.error(
                "cleanup failed for job %s/%s key %r: %s",
                stage_name,
                job_name,
                key,
                error,
            )
            try:
                self._emit(
                    run_id=run_id,
                    type=EventType.CLEANUP_FAILED,
                    stage=stage_name,
                    data={"key": key, "error": error, "job": job_name},
                )
            except Exception:  # noqa: BLE001 - cleanup reporting is best effort
                logger.exception(
                    "could not record cleanup failure for job %s/%s",
                    stage_name,
                    job_name,
                )

    def _resolve_resource(
        self,
        *,
        run_id: str,
        ref: ResourceRef,
        scope: ResourceScope,
        lease: float | None,
    ) -> Any:
        if lease is not None:
            if lease <= 0:
                raise ValueError("lease must be > 0")
            if not self._coordination_enabled:
                raise ResourceError(
                    "durable resource leases are not available in a process-backend child"
                )
        key = f"resource:{ref.kind}:{ref.id}"
        holder: dict[str, tuple[str, float]] = {}

        def factory() -> Any:
            value = resolve_resource(ref)
            if lease is None:
                return value
            owner = f"{self._owner_prefix}:{run_id}:{uuid.uuid4().hex[:12]}"
            if not self._lease_keeper.claim(
                kind=ref.kind, id=ref.id, owner=owner, lease=lease
            ):
                try:
                    release_resource(ref, value)
                except Exception:  # noqa: BLE001 - lease conflict wins
                    logger.exception(
                        "could not release unleased resource %s:%s",
                        ref.kind,
                        ref.id,
                    )
                raise ResourceLeaseError(
                    f"resource {ref.kind}:{ref.id} is already leased by another owner"
                )
            holder["lease"] = (owner, lease)
            return value

        def dispose(value: Any) -> None:
            errors: list[Exception] = []
            held = holder.get("lease")
            if held is not None:
                owner, _ = held
                try:
                    self._lease_keeper.release(
                        kind=ref.kind, id=ref.id, owner=owner
                    )
                except Exception as error:  # noqa: BLE001 - release the value too
                    errors.append(error)
            try:
                release_resource(ref, value)
            except Exception as error:  # noqa: BLE001 - collected below
                errors.append(error)
            if errors:
                raise ResourceError(
                    "; ".join(f"{type(error).__name__}: {error}" for error in errors)
                )

        return scope.acquire(key, factory, dispose)

    # ------------------------------------------------------------------ runs

    def create(
        self,
        *,
        run_id: str,
        initial_state: dict[str, Any] | None = None,
        status: RunStatus = RunStatus.RUNNING,
        labels: Mapping[str, str] | None = None,
        priority: int = 0,
    ) -> RunSnapshot:
        """Create the run record without executing it."""
        if self._store.snapshot(run_id=run_id) is not None:
            raise RunExistsError(f"run {run_id!r} already exists")
        now = self._clock()
        snapshot = RunSnapshot(
            run_id=run_id,
            flow_name=self._flow.name,
            status=status,
            version=0,
            created_at=now,
            updated_at=now,
            stages={stage.name: _fresh_stage(stage) for stage in self._flow.stages},
            state=dict(initial_state or {}),
            labels=dict(labels or {}),
            priority=priority,
        )
        stored = self._store.create_run(snapshot=snapshot)
        self._executor.reset(run_id)
        self._emit(
            run_id=run_id,
            type=(
                EventType.RUN_QUEUED
                if status is RunStatus.QUEUED
                else EventType.RUN_STARTED
            ),
            stage=None,
        )
        return stored

    def run(
        self,
        *,
        run_id: str,
        initial_state: dict[str, Any] | None = None,
    ) -> RunSnapshot:
        """Create and execute a run, blocking until it stops."""
        self.create(run_id=run_id, initial_state=initial_state)
        return self._drive(run_id)

    def resume(self, *, run_id: str) -> RunSnapshot:
        """Continue a paused or interrupted run, blocking until it stops again."""
        snapshot = self._load(run_id)
        if snapshot.status in (RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED):
            return snapshot
        first_run = snapshot.status is RunStatus.RUNNING and not self._flow_started(
            snapshot
        )
        run_state = self._run_state(run_id)
        with run_state.lock:
            if not run_state.running:
                def rearm(current: RunSnapshot) -> None:
                    for record in current.stages.values():
                        if record.status is StageStatus.RUNNING:
                            record.status = StageStatus.PENDING
                            record.finished_at = None
                    if current.status is RunStatus.PAUSED:
                        current.status = RunStatus.RUNNING

                self._executor.reset(run_id)
                snapshot = self._commit(run_id, rearm)
                if any(record.visits for record in snapshot.stages.values()):
                    self._emit(
                        run_id=run_id,
                        type=EventType.RUN_RESUMED,
                        stage=None,
                        data={"reason": "manual"},
                    )
        return self._drive(run_id, first_run=first_run)

    def checkpoint(self, run_id: str) -> None:
        """Raise ``RunInterrupted`` when the run was paused or cancelled."""
        status = self._store.run_status(run_id=run_id)
        if status is None:
            raise RunNotFoundError(f"run {run_id!r} not found")
        if status is RunStatus.PAUSED:
            raise RunInterrupted(f"run {run_id!r} is paused")
        if status is RunStatus.CANCELLED:
            raise RunInterrupted(f"run {run_id!r} is cancelled")

    # ------------------------------------------------------------- scheduling

    def _drive(self, run_id: str, *, first_run: bool | None = None) -> RunSnapshot:
        label = f"flow {self._flow.name!r}"
        with self._lease_guard(run_id):
            snapshot = self._load(run_id)
            should_start = (
                first_run
                if first_run is not None
                else not self._flow_started(snapshot)
            )
            if (
                snapshot.status is RunStatus.RUNNING
                and should_start
                and not self._run_flow_start(run_id, label, snapshot)
            ):
                return self._load(run_id)
            if self._advance(run_id):
                run_state = self._states.get(run_id)
                if run_state is not None:
                    self._wait_stopped(run_id, run_state)
            return self._load(run_id)

    def _flow_started(self, snapshot: RunSnapshot) -> bool:
        return any(record.visits for record in snapshot.stages.values())

    def _run_flow_start(
        self, run_id: str, label: str, snapshot: RunSnapshot
    ) -> bool:
        if not self._flow.hooks._get("start"):
            return True
        original = copy.deepcopy(snapshot.state)
        try:
            self._run_hook(self._flow.hooks, "start", label, snapshot)
        except Exception as error:
            message = f"{type(error).__name__}: {error}"
            logger.exception("on_start hook failed for %s", label)
            run_state = self._run_state(run_id)
            with run_state.lock:
                self._finalize_flow_failed(run_id, run_state, None, message)
            return False
        changes, removed = _diff_dict(original, snapshot.state)
        if changes or removed:
            def mutate(current: RunSnapshot) -> None:
                _apply_state_changes(current.state, changes, removed)

            self._commit(run_id, mutate)
        return True

    @contextmanager
    def _lease_guard(self, run_id: str) -> Iterator[None]:
        lease = self._run_lease
        if lease is None:
            yield
            return
        owner = f"{self._owner_prefix}:{uuid.uuid4().hex[:12]}"
        if not self._store.claim_run(run_id=run_id, owner=owner, lease=lease):
            held_by = self._store.run_owner(run_id=run_id)
            raise RunLockedError(
                f"run {run_id!r} is already being driven by {held_by!r}"
            )
        stop = threading.Event()
        heartbeat = threading.Thread(
            target=self._heartbeat,
            args=(run_id, owner, lease, max(lease / 3.0, 0.05), stop),
            name=f"crawlflow-lease-{run_id}",
            daemon=True,
        )
        heartbeat.start()
        try:
            yield
        finally:
            stop.set()
            heartbeat.join()
            self._store.release_run(run_id=run_id, owner=owner)

    def _heartbeat(
        self,
        run_id: str,
        owner: str,
        lease: float,
        interval: float,
        stop: threading.Event,
    ) -> None:
        while not stop.wait(interval):
            try:
                if not self._store.renew_run(run_id=run_id, owner=owner, lease=lease):
                    logger.warning("lost the run lease for %s", run_id)
                    return
            except Exception:
                logger.exception("could not renew the run lease for %s", run_id)

    def _advance(self, run_id: str) -> bool:
        """Advance the run once; return whether in-flight work must be awaited."""
        while True:
            run_state = self._run_state(run_id)
            with run_state.lock:
                # A resume can delete this run state and build a fresh one while
                # an old task is still in flight. Never schedule against a state
                # that is no longer registered: re-fetch the current one instead,
                # otherwise two states with independent locks both submit a stage.
                if self._states.get(run_id) is not run_state:
                    continue
                snapshot = self._load(run_id, include_state=False)
                if snapshot.status in _STOPPED:
                    if not run_state.running:
                        self._settle(run_id, run_state)
                        return False
                    return True
                now = self._clock()
                if any(
                    record.status is StageStatus.FAILED
                    for record in snapshot.stages.values()
                ):
                    if not run_state.running:
                        self._finalize(run_id, snapshot, run_state)
                        return False
                    return True
                ready = self._flow.plan.ready(snapshot, run_state.running)
                if ready:
                    for pending, _group in ready:
                        if self._stage_waiting(snapshot, pending, now):
                            def mark_waiting(current: RunSnapshot) -> None:
                                if current.status is RunStatus.RUNNING:
                                    current.status = RunStatus.WAITING

                            changed = self._commit(run_id, mark_waiting)
                            if changed.status is RunStatus.WAITING:
                                if not self._stage_waiting(changed, pending, now):
                                    def wake(current: RunSnapshot) -> None:
                                        current.status = RunStatus.RUNNING

                                    self._commit(run_id, wake)
                                    self._emit(
                                        run_id=run_id,
                                        type=EventType.RUN_RESUMED,
                                        stage=None,
                                        data={"reason": "signal"},
                                    )
                                    continue
                                self._emit(
                                    run_id=run_id,
                                    type=EventType.RUN_WAITING,
                                    stage=None,
                                    data={},
                                )
                            self._settle(run_id, run_state)
                            return False
                    for pending, group in ready:
                        token = object()
                        run_state.running[pending] = token
                        if group is None:
                            self._executor.submit(
                                partial(self._run_task, run_id, pending, token)
                            )
                        else:
                            pool = self._stage_group_pool(run_state, group)
                            pool.thread_pool.submit(
                                partial(
                                    self._run_task,
                                    run_id,
                                    pending,
                                    token,
                                    process_pool=pool.process_pool,
                                )
                            )
                    return True
                if run_state.running:
                    return True
                self._finalize(run_id, snapshot, run_state)
                return False

    def _stage_group_pool(
        self, run_state: _RunState, group: StageGroup
    ) -> _GroupPool:
        key = id(group)
        pool = run_state.pools.get(key)
        if pool is not None:
            return pool
        backend = group.executor
        capacity = group.max_workers
        if capacity is None:
            capacity = max(1, len(group_stage_names(group)))
        process_pool = (
            self._executor.new_process_pool(capacity)
            if backend == Backend.PROCESS
            else None
        )
        pool = _GroupPool(
            backend=backend,
            thread_pool=ThreadPoolExecutor(
                max_workers=capacity,
                thread_name_prefix="crawlflow-stage-group",
            ),
            process_pool=process_pool,
        )
        run_state.pools[key] = pool
        return pool

    def _stage_waiting(
        self, snapshot: RunSnapshot, stage_name: str, now: float
    ) -> bool:
        waits = [
            item
            for item in snapshot.waits
            if item.stage == stage_name
            and (item.deadline is None or item.deadline > now)
        ]
        if not waits:
            return False
        names = {item.name for item in waits}
        return not any(
            signal.name in names
            for signal in self._store.pending_signals(run_id=snapshot.run_id)
        )

    def _finalize(self, run_id: str, snapshot: RunSnapshot, run_state: _RunState) -> None:
        failed = next(
            (
                name
                for name, record in snapshot.stages.items()
                if record.status is StageStatus.FAILED
            ),
            None,
        )
        if failed is not None:
            self._finalize_flow_failed(
                run_id,
                run_state,
                failed,
                snapshot.stages[failed].error or "stage failed",
            )
            return
        self._finalize_flow_succeeded(run_id, run_state)

    def _finalize_flow_succeeded(self, run_id: str, run_state: _RunState) -> None:
        label = f"flow {self._flow.name!r}"
        candidate = self._load(run_id)
        candidate.status = RunStatus.SUCCEEDED
        candidate.error = None
        original = copy.deepcopy(candidate.state)
        if self._flow.hooks._get("end"):
            try:
                self._run_hook(self._flow.hooks, "end", label, candidate)
            except Exception as error:
                message = f"{type(error).__name__}: {error}"
                logger.exception("on_end hook failed for %s", label)
                self._finalize_flow_failed(run_id, run_state, None, message)
                return
        changes, removed = _diff_dict(original, candidate.state)

        def mutate(current: RunSnapshot) -> None:
            current.status = RunStatus.SUCCEEDED
            current.error = None
            _apply_state_changes(current.state, changes, removed)

        self._commit(run_id, mutate)
        self._emit(
            run_id=run_id,
            type=EventType.RUN_SUCCEEDED,
            stage=None,
            data={},
        )
        self.close_run_scope(run_id)
        self._settle(run_id, run_state)

    def _finalize_flow_failed(
        self,
        run_id: str,
        run_state: _RunState,
        stage_name: str | None,
        error: str,
    ) -> None:
        label = f"flow {self._flow.name!r}"
        candidate = self._load(run_id)
        candidate.status = RunStatus.FAILED
        candidate.error = error
        original = copy.deepcopy(candidate.state)
        if self._flow.hooks._get("error"):
            try:
                self._run_hook(self._flow.hooks, "error", label, candidate, error)
            except Exception:
                logger.exception("on_error hook failed for %s", label)
                candidate.state.clear()
                candidate.state.update(copy.deepcopy(original))
        changes, removed = _diff_dict(original, candidate.state)

        def mutate(current: RunSnapshot) -> None:
            current.status = RunStatus.FAILED
            current.error = error
            _apply_state_changes(current.state, changes, removed)

        self._commit(run_id, mutate)
        self._emit(
            run_id=run_id,
            type=EventType.RUN_FAILED,
            stage=stage_name,
            data={"error": error},
        )
        self.close_run_scope(run_id)
        self._settle(run_id, run_state)

    def _settle(self, run_id: str, run_state: _RunState) -> None:
        self._executor.notify_stopped(run_id)
        with self._states_lock:
            if self._states.get(run_id) is run_state:
                del self._states[run_id]
        self._executor.forget(run_id)
        pools = list(run_state.pools.values())
        run_state.pools.clear()
        for pool in pools:
            pool.shutdown()

    def _wait_stopped(self, run_id: str, run_state: _RunState) -> None:
        def poll() -> bool:
            if self._states.get(run_id) is not run_state:
                return True
            status = self._store.run_status(run_id=run_id)
            if status is None or status not in _STOPPED:
                return False
            return not run_state.running

        self._executor.wait_stopped(run_id, poll)

    # ---------------------------------------------------------- stage runner

    def _run_task(
        self,
        run_id: str,
        name: str,
        token: object,
        *,
        process_pool: ProcessPool | None = None,
    ) -> None:
        context_token = _set_context(
            {
                **current_log_context(),
                "run_id": run_id,
                "stage": name,
                "job": None,
                "attempt": None,
            }
        )
        try:
            self._execute_stage(run_id, name, process_pool=process_pool)
        except Exception:
            logger.exception("stage task %s/%s crashed", run_id, name)
            try:
                self._fail(
                    run_id,
                    self._flow.stage(name),
                    "internal error while running stage",
                    notify=False,
                )
            except Exception:
                logger.exception("could not record crash of stage %s/%s", run_id, name)
        finally:
            run_state = self._run_state(run_id)
            with run_state.lock:
                if run_state.running.get(name) is token:
                    del run_state.running[name]
            self._advance(run_id)
            _reset_context(context_token)

    def _execute_stage(
        self,
        run_id: str,
        name: str,
        *,
        _prepared: bool = False,
        process_pool: ProcessPool | None = None,
    ) -> None:
        # The stage may have been submitted before the run was paused or
        # cancelled and only now got a worker; never start new work then.
        if not _prepared and self._interrupted(run_id):
            return
        stage = self._flow.stage(name)
        entry_process = (
            name == self._flow.stages[0].name
            and getattr(self._flow, "entry_executor", Backend.THREAD)
            == Backend.PROCESS
        )
        if not _prepared and (process_pool is not None or entry_process):
            self._execute_stage_process(run_id, name, process_pool=process_pool)
            return
        run_state = self._run_state(run_id)

        def start(current: RunSnapshot) -> None:
            record = current.stages[name]
            record.visits += 1
            record.status = StageStatus.RUNNING
            if record.started_at is None:
                record.started_at = self._clock()
            record.finished_at = None
            record.error = None
            if record.partial_state is not None:
                previous = dict(record.jobs)
                record.jobs = {
                    job.name: _resume_summary(job.name, previous.get(job.name))
                    for job in stage.iter_jobs()
                }
            else:
                previous = dict(record.jobs)
                record.jobs = {
                    job.name: JobSnapshot(
                        name=job.name,
                        retry_at=(
                            previous[job.name].retry_at
                            if job.name in previous
                            else None
                        ),
                        retry_attempt=(
                            previous[job.name].retry_attempt
                            if job.name in previous
                            else 0
                        ),
                    )
                    for job in stage.iter_jobs()
                }

        snapshot = self._load(run_id) if _prepared else self._commit(run_id, start)
        original: dict[str, Any] = snapshot.state
        partial = snapshot.stages[name].partial_state
        # The run state may have changed while the stage was interrupted (for
        # example via ``inject``), so the partial copy is overlaid, not used
        # wholesale: keys written before the pause win only where both know them.
        working: dict[str, Any] = copy.deepcopy(original)
        if partial is not None:
            working.update(copy.deepcopy(partial))
        attempt_state = _StageAttempt(
            stage=stage,
            working=working,
            jobs=copy.deepcopy(snapshot.stages[name].jobs),
        )
        values = {**working, "run_id": run_id, "stage": name, "flow": self._flow.name}
        services = _Services(self, run_id, stage, run_state.scope, attempt_state)
        visit = snapshot.stages[name].visits
        stage_label = f"stage {name!r}"
        has_start = bool(_listeners(stage.hooks, "start"))
        has_end = bool(_listeners(stage.hooks, "end"))
        permits = self._acquire(run_id, stage, values)
        if permits is None:
            self._reset_stage(run_id, attempt_state)
            return
        try:
            if has_start:
                start_state = copy.deepcopy(attempt_state.working)
                self._run_hook(
                    stage.hooks,
                    "start",
                    stage_label,
                    Context[Any](
                        run_id=run_id,
                        stage=name,
                        attempt=visit,
                        state=start_state,
                        runtime=run_state.scope.values,
                        services=services,
                    ),
                )
                attempt_state.working = start_state
            self._emit(
                run_id=run_id,
                type=EventType.STAGE_STARTED,
                stage=name,
                data={"visit": visit},
            )
            self._run_plan(
                run_id=run_id,
                state=attempt_state,
                services=services,
                runtime=run_state.scope.values,
                attempt=visit,
            )
            if has_end:
                end_state = copy.deepcopy(attempt_state.working)
                self._run_hook(
                    stage.hooks,
                    "end",
                    stage_label,
                    Context[Any](
                        run_id=run_id,
                        stage=name,
                        attempt=visit,
                        state=end_state,
                        runtime=run_state.scope.values,
                        services=services,
                    ),
                )
                attempt_state.working = end_state
        except RunSuspended as error:
            self._suspend_stage(run_id, name, error, attempt_state, services=services)
        except _RunDeferred as deferred:
            self._defer_run(run_id, name, deferred.due_at, attempt_state)
        except RunInterrupted as error:
            self._run_stage_error_hook(
                run_id=run_id,
                stage=stage,
                attempt=visit,
                error=error,
                attempt_state=attempt_state,
                services=services,
                runtime=run_state.scope.values,
            )
            self._reset_stage(run_id, attempt_state)
        except Exception as error:  # noqa: BLE001 - stage failure is data
            last_exception: BaseException = error
            if isinstance(error, _JobFailure) and attempt_state.abort_error is not None:
                last_exception = attempt_state.abort_error
            last_error = (
                str(error)
                if isinstance(error, _JobFailure)
                else f"{type(error).__name__}: {error}"
            )
            logger.warning("stage %s failed: %s", name, last_error)
            self._fail(
                run_id,
                stage,
                last_error,
                attempt=visit,
                attempt_state=attempt_state,
                error=last_exception,
            )
        else:
            self._succeed(
                run_id,
                attempt_state,
                original,
                visit,
                services=services,
            )
        finally:
            for permit in reversed(permits):
                permit.release()

    def _suspend_stage(
        self,
        run_id: str,
        name: str,
        suspended: RunSuspended,
        attempt_state: _StageAttempt,
        *,
        services: _Services,
    ) -> None:
        job_name = getattr(suspended, "job", None)
        services.release_job_signals(job_name or "")
        now = self._clock()
        deadline = None if suspended.timeout is None else now + suspended.timeout

        def mutate(current: RunSnapshot) -> None:
            record = current.stages[name]
            record.status = StageStatus.PENDING
            record.finished_at = None
            record.error = None
            record.jobs = copy.deepcopy(attempt_state.jobs)
            record.partial_state = copy.deepcopy(attempt_state.working)
            current.waits = [
                item
                for item in current.waits
                if not (
                    item.stage == name
                    and item.job == job_name
                    and item.name == suspended.name
                )
            ]
            current.waits.append(
                WaitRecord(
                    stage=name,
                    job=job_name,
                    name=suspended.name,
                    deadline=deadline,
                    created_at=now,
                )
            )

        self._commit(run_id, mutate)

    def _defer_run(
        self,
        run_id: str,
        name: str,
        due_at: float,
        attempt_state: _StageAttempt,
    ) -> None:
        def mutate(current: RunSnapshot) -> None:
            record = current.stages[name]
            record.status = StageStatus.PENDING
            record.finished_at = None
            record.error = None
            record.jobs = copy.deepcopy(attempt_state.jobs)
            record.partial_state = copy.deepcopy(attempt_state.working)
            current.status = RunStatus.QUEUED
            current.error = None

        snapshot = self._commit(run_id, mutate)
        command = self._store.enqueue_command(
            run_id=run_id,
            stage=name,
            kind=CommandKind.START,
            due_at=due_at,
            priority=snapshot.priority,
        )
        self._emit(
            run_id=run_id,
            type=EventType.COMMAND_ENQUEUED,
            stage=name,
            data={"command_id": command.id, "due_at": due_at},
        )

    def _start_stage_commit(self, run_id: str, name: str, stage: Stage[Any]) -> RunSnapshot:
        def start(current: RunSnapshot) -> None:
            record = current.stages[name]
            record.visits += 1
            record.status = StageStatus.RUNNING
            if record.started_at is None:
                record.started_at = self._clock()
            record.finished_at = None
            record.error = None
            if record.partial_state is not None:
                previous = dict(record.jobs)
                record.jobs = {
                    job.name: _resume_summary(job.name, previous.get(job.name))
                    for job in stage.iter_jobs()
                }
            else:
                previous_jobs = dict(record.jobs)
                record.jobs = {
                    job.name: JobSnapshot(
                        name=job.name,
                        retry_at=(
                            previous_jobs[job.name].retry_at
                            if job.name in previous_jobs
                            else None
                        ),
                        retry_attempt=(
                            previous_jobs[job.name].retry_attempt
                            if job.name in previous_jobs
                            else 0
                        ),
                    )
                    for job in stage.iter_jobs()
                }

        return self._commit(run_id, start)

    def _execute_stage_process(
        self,
        run_id: str,
        name: str,
        *,
        process_pool: ProcessPool | None = None,
    ) -> None:
        stage = self._flow.stage(name)
        snapshot = self._start_stage_commit(run_id, name, stage)
        values = {**snapshot.state, "run_id": run_id, "stage": name, "flow": self._flow.name}
        permits = self._acquire(run_id, stage, values)
        if permits is None:
            prepared = self._load(run_id)
            record = prepared.stages[name]
            working = copy.deepcopy(prepared.state)
            if record.partial_state is not None:
                working.update(copy.deepcopy(record.partial_state))
            attempt_state = _StageAttempt(
                stage=stage,
                working=working,
                jobs=copy.deepcopy(record.jobs),
            )
            self._reset_stage(run_id, attempt_state)
            return
        try:
            prepared = self._load(run_id)
            stage_snapshot = prepared.stages[name]
            request = ProcessRequest(
                kind="stage",
                flow_name=self._flow.name,
                run_id=run_id,
                stage=stage,
                stage_snapshot=stage_snapshot,
                state=prepared.state,
                waits=prepared.waits,
                signals=self._store.pending_signals(run_id=run_id),
                log_context=current_log_context(),
            )
            runner = (
                self._executor.run_process if process_pool is None else process_pool.run
            )
            try:
                result = runner(
                    request,
                    timeout=None,
                    status=lambda: self._store.run_status(run_id=run_id),
                )
            except RunInterrupted:
                current = self._load(run_id)
                record = current.stages[name]
                working = copy.deepcopy(current.state)
                if record.partial_state is not None:
                    working.update(copy.deepcopy(record.partial_state))
                attempt_state = _StageAttempt(
                    stage=stage,
                    working=working,
                    jobs=copy.deepcopy(record.jobs),
                )
                self._reset_stage(run_id, attempt_state)
                return
            except ProcessExecutionError as error:
                self._fail_process_stage(run_id, stage, error)
                return
            if not result.ok:
                self._fail_process_stage(
                    run_id,
                    stage,
                    ProcessExecutionError(
                        result.error_message or "process worker failed"
                    ),
                )
                return
            self._apply_process_stage_result(run_id, name, request, result)
        finally:
            for permit in reversed(permits):
                permit.release()

    def _apply_process_stage_result(
        self, run_id: str, name: str, request: ProcessRequest, result: Any
    ) -> None:
        for item in result.events:
            self._append_child_event(run_id, item)
        self._ack_signal_ids(result.acked_signals)
        child_stage = result.stage
        if child_stage is None:
            return
        changes, removed = _diff_dict(request.state, result.state)

        def mutate(current: RunSnapshot) -> None:
            _apply_state_changes(current.state, changes, removed)
            record = current.stages[name]
            record.status = child_stage.status
            record.visits = child_stage.visits
            record.started_at = child_stage.started_at
            record.finished_at = child_stage.finished_at
            record.error = child_stage.error
            record.jobs = copy.deepcopy(child_stage.jobs)
            record.partial_state = copy.deepcopy(child_stage.partial_state)
            current.waits = [
                item for item in current.waits if item.stage != name
            ] + [item for item in result.waits if item.stage == name]

        self._commit(run_id, mutate)

    def _fail_process_stage(
        self, run_id: str, stage: Stage[Any], error: BaseException
    ) -> None:
        snapshot = self._load(run_id)
        record = snapshot.stages[stage.name]
        working = copy.deepcopy(snapshot.state)
        if record.partial_state is not None:
            working.update(copy.deepcopy(record.partial_state))
        attempt_state = _StageAttempt(
            stage=stage,
            working=working,
            jobs=copy.deepcopy(record.jobs),
        )
        message = f"{type(error).__name__}: {error}"
        self._fail(
            run_id,
            stage,
            message,
            attempt=record.visits,
            attempt_state=attempt_state,
            error=error,
        )

    def _append_child_event(self, run_id: str, item: dict[str, Any]) -> None:
        self._store.append_event(
            event=RunEvent(
                run_id=run_id,
                seq=0,
                type=EventType(item["type"]),
                at=float(item["at"]),
                stage=item.get("stage"),
                data=dict(item.get("data") or {}),
            )
        )

    def _run_job_process(
        self,
        *,
        run_id: str,
        state: _StageAttempt,
        job: Job[Any],
        base: dict[str, Any],
        context: Context[Any],
        timeout: float | None,
        job_attempt: int,
        pool: ProcessPool,
    ) -> dict[str, Any]:
        from .stage import Hooks, RetryPolicy

        def clean_hooks() -> Hooks[Any] | None:
            starts = job.hooks._get("start")
            ends = job.hooks._get("end")
            if not starts and not ends:
                return None
            return Hooks(
                on_start=starts if starts else None,
                on_end=ends if ends else None,
            )

        child_job = Job(
            job._fn if not job._static else staticmethod(job._fn),
            name=job.name,
            timeout=None,
            retry=RetryPolicy(max_attempts=1),
            on_error=job.on_error,
            hooks=clean_hooks(),
        )
        synthetic: Stage[Any] = Stage(
            name=state.stage.name,
            jobs=(child_job,),
        )
        now = self._clock()
        stage_snapshot = StageSnapshot(
            name=state.stage.name,
            status=StageStatus.RUNNING,
            started_at=now,
            jobs={
                job.name: JobSnapshot(
                    name=job.name,
                    status=StageStatus.PENDING,
                    retry_attempt=max(job_attempt - 1, 0),
                )
            },
        )
        request = ProcessRequest(
            kind="job",
            flow_name=self._flow.name,
            run_id=run_id,
            stage=synthetic,
            stage_snapshot=stage_snapshot,
            state=copy.deepcopy(base),
            waits=[],
            signals=self._store.pending_signals(run_id=run_id),
            log_context=current_log_context(),
            job_attempt=job_attempt,
            job_name=job.name,
            job_base=copy.deepcopy(base),
        )
        try:
            result = pool.run(
                request,
                timeout=timeout,
                status=lambda: self._store.run_status(run_id=run_id),
            )
        except (RunInterrupted, StageTimeoutError, ProcessExecutionError) as error:
            if isinstance(error, RunInterrupted):
                raise RunSuspended(
                    "__interrupted__", None, job=job.name
                ) from error
            return {
                "ok": False,
                "started": False,
                "events": [],
                "error": error,
                "acked": [],
                "state": copy.deepcopy(base),
            }
        if not result.ok:
            return {
                "ok": False,
                "started": False,
                "events": [],
                "error": ProcessExecutionError(
                    result.error_message or "process worker failed"
                ),
                "acked": [],
                "state": copy.deepcopy(base),
            }
        raw_events = [EventType(item["type"]) for item in result.events]
        started = EventType.JOB_STARTED in raw_events
        custom_events = [
            item
            for item in result.events
            if EventType(item["type"]) in (EventType.CUSTOM, EventType.CLEANUP_FAILED)
        ]
        job_snapshot = (
            result.stage.jobs.get(job.name)
            if result.stage is not None
            else None
        )
        if result.stage is not None and result.stage.status is StageStatus.PENDING:
            suspended = next(
                (item for item in result.waits if item.stage == state.stage.name),
                None,
            )
            remaining: float | None = None
            if suspended is not None and suspended.deadline is not None:
                remaining = max(0.001, suspended.deadline - self._clock())
            return {
                "ok": False,
                "started": started,
                "events": custom_events,
                "error": RunSuspended(
                    suspended.name if suspended is not None else "wait",
                    remaining,
                    job=job.name,
                ),
                "acked": [],
                "state": result.state,
                "suspended": True,
            }
        succeeded = job_snapshot is not None and job_snapshot.status is StageStatus.SUCCEEDED
        message = (
            job_snapshot.error
            if job_snapshot is not None and job_snapshot.error
            else (result.stage.error if result.stage is not None else "job failed")
        )
        return {
            "ok": succeeded,
            "started": started,
            "events": custom_events,
            "error": None if succeeded else _ProcessJobError(message or "job failed"),
            "acked": list(result.acked_signals),
            "state": result.state,
        }

    # ------------------------------------------------------------- job plan

    def _run_plan(
        self,
        *,
        run_id: str,
        state: _StageAttempt,
        services: _Services,
        runtime: dict[str, Any],
        attempt: int,
    ) -> None:
        state.interrupted = False
        state.suspended = None
        state.deferred_at = None
        state.abort_failure = None
        state.abort_error = None
        for step in cast("tuple[JobStep, ...]", state.stage.jobs):
            self.checkpoint(run_id)
            if isinstance(step, JobGroup):
                self._run_group(
                    run_id=run_id,
                    state=state,
                    group=step,
                    services=services,
                    runtime=runtime,
                    attempt=attempt,
                )
            else:
                self._run_job(
                    run_id=run_id,
                    state=state,
                    job=step,
                    services=services,
                    runtime=runtime,
                    attempt=attempt,
                )
            if (
                state.interrupted
                or state.suspended is not None
                or state.deferred_at is not None
                or state.abort_failure is not None
            ):
                break
        if state.abort_failure is None and not (
            state.interrupted
            or state.suspended is not None
            or state.deferred_at is not None
        ):
            for job in state.stage.iter_jobs():
                summary = state.jobs.get(job.name)
                if (
                    summary is not None
                    and summary.status is StageStatus.FAILED
                    and job.on_error is OnError.ABORT
                ):
                    reason = summary.error or "job failed"
                    state.abort_failure = (
                        f"job {job.name!r} of stage {state.stage.name!r} failed: "
                        f"{reason}"
                    )
                    break
        if state.interrupted:
            raise RunInterrupted(f"stage {state.stage.name!r} was interrupted")
        if state.suspended is not None:
            raise state.suspended
        if state.deferred_at is not None:
            raise _RunDeferred(state.deferred_at)
        if state.abort_failure is not None:
            raise _JobFailure(state.abort_failure)

    def _run_group(
        self,
        *,
        run_id: str,
        state: _StageAttempt,
        group: JobGroup,
        services: _Services,
        runtime: dict[str, Any],
        attempt: int,
    ) -> None:
        pending = [
            job
            for job in group.items
            if state.jobs[job.name].status
            not in (StageStatus.SUCCEEDED, StageStatus.FAILED)
        ]
        if not pending:
            return
        capacity = (
            len(pending)
            if group.max_workers is None
            else min(group.max_workers, len(pending))
        )
        backend = group.executor
        process_pool = (
            self._executor.new_process_pool(capacity)
            if backend == Backend.PROCESS
            else None
        )
        workers: ThreadPoolExecutor | None = None
        try:
            if capacity == 1:
                for job in pending:
                    if (
                        state.suspended is not None
                        or state.deferred_at is not None
                        or state.abort_failure is not None
                    ):
                        return
                    self.checkpoint(run_id)
                    self._run_job(
                        run_id=run_id,
                        state=state,
                        job=job,
                        services=services,
                        runtime=runtime,
                        attempt=attempt,
                        process_pool=process_pool,
                    )
                return

            queue: deque[Job[Any]] = deque(pending)
            lock = threading.Lock()
            errors: list[BaseException] = []

            parent_context = current_log_context()

            def worker() -> None:
                _set_context(
                    {**parent_context, "run_id": run_id, "stage": state.stage.name}
                )
                while True:
                    with lock:
                        if (
                            state.interrupted
                            or state.suspended is not None
                            or state.deferred_at is not None
                            or state.abort_failure is not None
                            or errors
                            or not queue
                        ):
                            return
                        if self._interrupted(run_id):
                            state.interrupted = True
                            return
                        job = queue.popleft()
                    try:
                        self._run_job(
                            run_id=run_id,
                            state=state,
                            job=job,
                            services=services,
                            runtime=runtime,
                            attempt=attempt,
                            process_pool=process_pool,
                        )
                    except BaseException as error:  # noqa: BLE001 - re-raised below
                        with lock:
                            errors.append(error)
                        return

            prefix = (
                f"crawlflow-process-group-{state.stage.name}"
                if backend == Backend.PROCESS
                else f"crawlflow-job-{state.stage.name}"
            )
            workers = ThreadPoolExecutor(max_workers=capacity, thread_name_prefix=prefix)
            futures = [workers.submit(worker) for _ in range(capacity)]
            unexpected: list[BaseException] = []
            for future in futures:
                try:
                    future.result()
                except BaseException as error:  # noqa: BLE001 - re-raised below
                    unexpected.append(error)
            if errors:
                raise errors[0]
            if unexpected:
                raise unexpected[0]
        finally:
            if workers is not None:
                workers.shutdown(wait=True)
            if process_pool is not None:
                process_pool.shutdown(wait=True)

    def _run_job(
        self,
        *,
        run_id: str,
        state: _StageAttempt,
        job: Job[Any],
        services: _Services,
        runtime: dict[str, Any],
        attempt: int,
        process_pool: ProcessPool | None = None,
    ) -> None:
        context_token = _set_context(
            {**current_log_context(), "job": job.name, "attempt": 0}
        )
        try:
            self._run_job_inner(
                run_id=run_id,
                state=state,
                job=job,
                services=services,
                runtime=runtime,
                attempt=attempt,
                process_pool=process_pool,
            )
        finally:
            _reset_context(context_token)

    def _run_job_inner(
        self,
        *,
        run_id: str,
        state: _StageAttempt,
        job: Job[Any],
        services: _Services,
        runtime: dict[str, Any],
        attempt: int,
        process_pool: ProcessPool | None = None,
    ) -> None:
        summary = state.jobs[job.name]
        if summary.status in (StageStatus.SUCCEEDED, StageStatus.FAILED):
            return
        base = copy.deepcopy(state.working)
        steps = cast("tuple[JobStep, ...]", state.stage.jobs)
        label = (
            state.stage.name
            if len(steps) == 1 and isinstance(steps[0], Job)
            else f"{state.stage.name}.{job.name}"
        )
        context = Context[Any](
            run_id=run_id,
            stage=state.stage.name,
            attempt=attempt,
            state=base,
            runtime=runtime,
            services=services,
        )
        max_attempts = job.retry.max_attempts
        job_attempt = summary.retry_attempt
        job_label = f"job {label!r}"
        while True:
            job_attempt += 1
            timeout = job.timeout
            summary.status = StageStatus.RUNNING
            summary.retry_at = None
            summary.attempts += 1
            if summary.started_at is None:
                summary.started_at = self._clock()
            context.job = job.name
            context.job_attempt = job_attempt
            context.state = copy.deepcopy(base)
            _set_context({**current_log_context(), "job": job.name, "attempt": job_attempt})
            task_scope = ResourceScope()
            context.services = services.for_task(task_scope)
            try:
                if process_pool is not None:
                    outcome = self._run_job_process(
                        run_id=run_id,
                        state=state,
                        job=job,
                        base=base,
                        context=context,
                        timeout=timeout,
                        job_attempt=job_attempt,
                        pool=process_pool,
                    )
                    if outcome["started"]:
                        self._emit(
                            run_id=run_id,
                            type=EventType.JOB_STARTED,
                            stage=state.stage.name,
                            data={
                                "job": job.name,
                                "attempt": job_attempt,
                                "on_error": job.on_error.value,
                            },
                        )
                    for item in outcome.get("events", []):
                        self._append_child_event(run_id, item)
                    for signal_id in outcome.get("acked", []):
                        state.signal_ack.setdefault(job.name, []).append(signal_id)
                    if not outcome["ok"]:
                        raise outcome["error"]
                    context.state = outcome["state"]
                else:
                    self._run_hook(job.hooks, "start", job_label, context)
                    self._emit(
                        run_id=run_id,
                        type=EventType.JOB_STARTED,
                        stage=state.stage.name,
                        data={
                            "job": job.name,
                            "attempt": job_attempt,
                            "on_error": job.on_error.value,
                        },
                    )
                    self._invoke_job(
                        job=job, ctx=context, timeout=timeout, label=label
                    )
                    self._run_hook(job.hooks, "end", job_label, context)
            except RunSuspended as error:
                services.release_job_signals(job.name)
                summary.status = StageStatus.PENDING
                summary.error = None
                summary.finished_at = None
                summary.retry_at = None
                summary.retry_attempt = max(job_attempt - 1, 0)
                state.suspended = error
                self._persist(run_id, state)
                return
            except RunInterrupted as error:
                services.release_job_signals(job.name)
                summary.status = StageStatus.PENDING
                summary.error = None
                summary.finished_at = None
                state.interrupted = True
                self._run_job_error_hook(
                    job=job,
                    label=job_label,
                    context=context,
                    error=error,
                    state=state,
                )
                self._persist(run_id, state)
                self._emit(
                    run_id=run_id,
                    type=EventType.JOB_FAILED,
                    stage=state.stage.name,
                    data={
                        "job": job.name,
                        "attempt": job_attempt,
                        "on_error": job.on_error.value,
                        "error": str(error),
                        "interrupted": True,
                    },
                )
                return
            except Exception as error:  # noqa: BLE001 - job failure is data
                services.release_job_signals(job.name)
                if isinstance(error, _ProcessJobError):
                    message = error.message
                else:
                    message = f"{type(error).__name__}: {error}"
                logger.warning(
                    "job %s/%s attempt %s failed: %s",
                    state.stage.name,
                    job.name,
                    job_attempt,
                    message,
                )
                if job_attempt < max_attempts:
                    summary.status = StageStatus.PENDING
                    summary.error = None
                    summary.retry_attempt = job_attempt
                    if job.retry.backoff > 0 and self._defer_enabled:
                        due = self._clock() + job.retry.backoff
                        summary.retry_at = due
                        self._persist(run_id, state)
                        self._emit(
                            run_id=run_id,
                            type=EventType.JOB_RETRY_SCHEDULED,
                            stage=state.stage.name,
                            data={
                                "job": job.name,
                                "attempt": job_attempt,
                                "on_error": job.on_error.value,
                                "error": message,
                                "backoff": job.retry.backoff,
                            },
                        )
                        if state.deferred_at is None or due < state.deferred_at:
                            state.deferred_at = due
                        return
                    summary.retry_at = None
                    self._persist(run_id, state)
                    self._emit(
                        run_id=run_id,
                        type=EventType.JOB_RETRY_SCHEDULED,
                        stage=state.stage.name,
                        data={
                            "job": job.name,
                            "attempt": job_attempt,
                            "on_error": job.on_error.value,
                            "error": message,
                            "backoff": job.retry.backoff,
                        },
                    )
                    if job.retry.backoff > 0:
                        self._sleep(job.retry.backoff)
                    continue
                summary.status = StageStatus.FAILED
                summary.error = message
                summary.finished_at = self._clock()
                summary.retry_at = None
                summary.retry_attempt = 0
                self._run_job_error_hook(
                    job=job,
                    label=job_label,
                    context=context,
                    error=error,
                    state=state,
                )
                self._persist(run_id, state)
                self._emit(
                    run_id=run_id,
                    type=EventType.JOB_FAILED,
                    stage=state.stage.name,
                    data={
                        "job": job.name,
                        "attempt": job_attempt,
                        "on_error": job.on_error.value,
                        "error": message,
                    },
                )
                if job.on_error is OnError.ABORT:
                    state.abort_failure = (
                        f"job {job.name!r} of stage {state.stage.name!r} "
                        f"failed: {message}"
                    )
                    state.abort_error = error
                return
            else:
                self._merge(state, base, context.state)
                summary.status = StageStatus.SUCCEEDED
                summary.error = None
                summary.finished_at = self._clock()
                summary.retry_at = None
                summary.retry_attempt = 0
                self._persist(run_id, state)
                services.ack_job_signals(job.name)
                self._emit(
                    run_id=run_id,
                    type=EventType.JOB_FINISHED,
                    stage=state.stage.name,
                    data={
                        "job": job.name,
                        "attempt": job_attempt,
                        "on_error": job.on_error.value,
                    },
                )
                return
            finally:
                self._close_task_scope(
                    run_id=run_id,
                    stage_name=state.stage.name,
                    job_name=job.name,
                    scope=task_scope,
                )

    def _run_job_error_hook(
        self,
        *,
        job: Job[Any],
        label: str,
        context: Context[Any],
        error: BaseException,
        state: _StageAttempt,
    ) -> None:
        if not job.hooks._get("error"):
            return
        before = copy.deepcopy(context.state)
        try:
            self._run_hook(job.hooks, "error", label, context, error)
        except Exception:
            logger.exception("on_error hook failed for %s", label)
            return
        changes, removed = _diff_dict(before, context.state)
        with state.lock:
            _apply_state_changes(state.working, changes, removed)
            for key, value in changes.items():
                state.error_changes[key] = value
            for key in removed:
                state.error_changes[key] = _REMOVED

    def _run_stage_error_hook(
        self,
        *,
        run_id: str,
        stage: Stage[Any],
        attempt: int,
        error: BaseException,
        attempt_state: _StageAttempt,
        services: _Services,
        runtime: dict[str, Any],
    ) -> None:
        if not _listeners(stage.hooks, "error"):
            return
        label = f"stage {stage.name!r}"
        before = copy.deepcopy(attempt_state.working)
        context = Context[Any](
            run_id=run_id,
            stage=stage.name,
            attempt=attempt,
            state=attempt_state.working,
            runtime=runtime,
            services=services,
        )
        try:
            self._run_hook(stage.hooks, "error", label, context, error)
        except Exception:
            logger.exception("on_error hook failed for %s", label)
            attempt_state.working.clear()
            attempt_state.working.update(before)
            return
        changes, removed = _diff_dict(before, attempt_state.working)
        with attempt_state.lock:
            for key, value in changes.items():
                attempt_state.error_changes[key] = value
            for key in removed:
                attempt_state.error_changes[key] = _REMOVED

    def _merge(
        self,
        state: _StageAttempt,
        base: dict[str, Any],
        result: dict[str, Any],
    ) -> None:
        changed = {
            key: value
            for key, value in result.items()
            if key not in base or base[key] != value
        }
        removed = [key for key in base if key not in result]
        with state.lock:
            state.working.update(changed)
            for key in removed:
                state.working.pop(key, None)

    def _persist(self, run_id: str, state: _StageAttempt) -> None:
        with state.lock:
            jobs = copy.deepcopy(state.jobs)
            partial = copy.deepcopy(state.working)

        def mutate(current: RunSnapshot) -> None:
            record = current.stages[state.stage.name]
            record.jobs = jobs
            record.partial_state = partial

        self._commit(run_id, mutate)

    def _succeed(
        self,
        run_id: str,
        state: _StageAttempt,
        original: dict[str, Any],
        attempt: int,
        *,
        services: _Services,
    ) -> None:
        working = state.working
        jobs = copy.deepcopy(state.jobs)

        def mutate(current: RunSnapshot) -> None:
            for key, value in working.items():
                if key not in original or original[key] != value:
                    current.state[key] = value
            for key in original:
                if key not in working:
                    current.state.pop(key, None)
            record = current.stages[state.stage.name]
            record.status = StageStatus.SUCCEEDED
            record.finished_at = self._clock()
            record.error = None
            record.jobs = jobs
            record.partial_state = None
            current.waits = [
                item for item in current.waits if item.stage != state.stage.name
            ]

        self._commit(run_id, mutate)
        services.ack_job_signals("")
        self._emit(
            run_id=run_id,
            type=EventType.STAGE_SUCCEEDED,
            stage=state.stage.name,
            data={"visit": attempt},
        )

    def _reset_stage(self, run_id: str, state: _StageAttempt) -> None:
        jobs = copy.deepcopy(state.jobs)
        partial = copy.deepcopy(state.working)
        error_changes = dict(state.error_changes)

        def mutate(current: RunSnapshot) -> None:
            record = current.stages[state.stage.name]
            record.status = StageStatus.PENDING
            record.finished_at = None
            record.error = None
            record.jobs = jobs
            record.partial_state = partial
            current.waits = [
                item for item in current.waits if item.stage != state.stage.name
            ]
            changed, removed = _split_overlay(error_changes)
            _apply_state_changes(current.state, changed, removed)

        self._commit(run_id, mutate)

    def _fail(
        self,
        run_id: str,
        stage: Stage[Any],
        message: str,
        *,
        attempt: int = 0,
        attempt_state: _StageAttempt | None = None,
        error: BaseException | None = None,
        notify: bool = True,
    ) -> None:
        if notify and attempt_state is not None:
            scope = self._scope_for(run_id)
            self._run_stage_error_hook(
                run_id=run_id,
                stage=stage,
                attempt=attempt,
                error=error if error is not None else CrawlflowError(message),
                attempt_state=attempt_state,
                services=_Services(self, run_id, stage, scope, attempt_state),
                runtime=scope.values,
            )
        jobs = copy.deepcopy(attempt_state.jobs) if attempt_state is not None else None
        partial = (
            copy.deepcopy(attempt_state.working) if attempt_state is not None else None
        )
        error_changes = (
            dict(attempt_state.error_changes) if attempt_state is not None else {}
        )

        def mutate(current: RunSnapshot) -> None:
            record = current.stages[stage.name]
            record.status = StageStatus.FAILED
            record.finished_at = self._clock()
            record.error = message
            if jobs is not None:
                record.jobs = jobs
                record.partial_state = partial
            current.waits = [
                item for item in current.waits if item.stage != stage.name
            ]
            changed, removed = _split_overlay(error_changes)
            _apply_state_changes(current.state, changed, removed)

        self._commit(run_id, mutate)
        self._emit(
            run_id=run_id,
            type=EventType.STAGE_FAILED,
            stage=stage.name,
            data={"error": message},
        )

    # ------------------------------------------------------------ completion

    def _invoke_job(
        self, *, job: Job[Any], ctx: Context[Any], timeout: float | None, label: str
    ) -> Any:
        if job.is_async:
            return self._run_async(job.run(ctx), timeout=timeout, stage_name=label)
        if timeout is None:
            result = job.run(ctx)
            if inspect.isawaitable(result):
                return self._run_async(result, timeout=None, stage_name=label)
            return result
        result = self._run_sync_timed(
            fn=lambda: job.run(ctx), timeout=timeout, stage_name=label
        )
        if inspect.isawaitable(result):
            return self._run_async(result, timeout=timeout, stage_name=label)
        return result

    def _run_async(self, awaitable: Any, *, timeout: float | None, stage_name: str) -> Any:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            _discard(awaitable)
            raise CrawlflowError(
                f"cannot execute async stage {stage_name!r} from inside a running asyncio "
                "loop; use a sync stage or run the engine in a worker thread"
            )
        loop = asyncio.new_event_loop()
        try:
            coroutine = _as_coroutine(awaitable)
            if timeout is None:
                return loop.run_until_complete(coroutine)
            try:
                return loop.run_until_complete(asyncio.wait_for(coroutine, timeout))
            except asyncio.TimeoutError as error:
                raise StageTimeoutError(
                    f"stage {stage_name!r} timed out after {timeout}s"
                ) from error
        finally:
            loop.close()

    def _run_sync_timed(
        self, *, fn: Callable[[], Any], timeout: float, stage_name: str
    ) -> Any:
        box: dict[str, Any] = {}

        def target() -> None:
            try:
                box["result"] = fn()
            except BaseException as error:  # noqa: BLE001 - handed back to the caller
                box["error"] = error

        thread = threading.Thread(
            target=target, name=f"crawlflow-stage-{stage_name}", daemon=True
        )
        thread.start()
        thread.join(timeout)
        if thread.is_alive():
            raise StageTimeoutError(f"stage {stage_name!r} timed out after {timeout}s")
        if "error" in box:
            raise box["error"]
        return box.get("result")

    # ----------------------------------------------------------------- state

    def _commit(self, run_id: str, mutate: Callable[[RunSnapshot], None]) -> RunSnapshot:
        run_state = self._run_state(run_id)
        with run_state.lock:
            for attempt in range(3):
                snapshot = self._load(run_id)
                mutate(snapshot)
                snapshot.updated_at = self._clock()
                try:
                    snapshot.version = self._store.save_snapshot(
                        snapshot=snapshot, expected_version=snapshot.version
                    )
                    return snapshot
                except SnapshotConflictError:
                    if attempt == 2:
                        raise
            raise AssertionError("unreachable")  # pragma: no cover - mypy needs a return path

    def _load(self, run_id: str, *, include_state: bool = True) -> RunSnapshot:
        snapshot = self._store.snapshot(run_id=run_id, include_state=include_state)
        if snapshot is None:
            raise RunNotFoundError(f"run {run_id!r} not found")
        if snapshot.flow_name != self._flow.name:
            raise CrawlflowError(
                f"run {run_id!r} belongs to flow {snapshot.flow_name!r}, "
                f"not {self._flow.name!r}"
            )
        return snapshot

    def _run_state(self, run_id: str) -> _RunState:
        with self._states_lock:
            state = self._states.get(run_id)
            if state is None:
                state = _RunState(
                    lock=threading.RLock(), running={}, scope=self._scope_for(run_id)
                )
                self._states[run_id] = state
            return state

    def _acquire(
        self, run_id: str, stage: Stage[Any], values: dict[str, Any]
    ) -> list[Permit] | None:
        if not self._coordination_enabled:
            return []
        policies = (
            *self._flow.policies,
            *stage.policies,
        )
        if not policies:
            return []
        by_key: dict[str, Policy] = {}
        for policy in policies:
            key = policy.resolve(values)
            current = by_key.get(key)
            if current is None or _capacity(policy) < _capacity(current):
                by_key[key] = policy
        permits: list[Permit] = []
        # A single global key order keeps multi-policy waiters deadlock-free.
        for key in sorted(by_key):
            permit = self._executor.coordinator.acquire(
                by_key[key],
                key=key,
                abort=lambda: self._interrupted(run_id),
            )
            if permit is None:
                for held in reversed(permits):
                    held.release()
                return None
            permits.append(permit)
        return permits

    def _pending_signals_for(self, run_id: str, name: str) -> list[SignalRecord]:
        if self._local_signals is not None:
            local: list[SignalRecord] = self._local_signals.pending(name)
            return local
        return self._store.pending_signals(run_id=run_id, name=name)

    def _ack_signal_ids(self, signal_ids: Sequence[str]) -> None:
        if not signal_ids:
            return
        if self._local_signals is not None:
            self._local_signals.ack(signal_ids)
        else:
            self._store.ack_signals(signal_ids=signal_ids)

    def _wait_for_signal(
        self,
        *,
        run_id: str,
        stage: Stage[Any],
        scope: _RuntimeScope,
        name: str,
        timeout: float | None,
        job: str | None,
        attempt_state: _StageAttempt | None,
    ) -> Any:
        if attempt_state is None:
            attempt_state = _StageAttempt(
                stage=stage, working={}, jobs={}
            )
        for record in self._pending_signals_for(run_id, name):
            if record.id in attempt_state.signal_reserved:
                continue
            attempt_state.signal_reserved.add(record.id)
            attempt_state.signal_ack.setdefault(job or "", []).append(record.id)
            return record.payload
        snapshot = self._load(run_id)
        now = self._clock()
        expired = any(
            item.stage == stage.name
            and item.job == job
            and item.name == name
            and item.deadline is not None
            and now >= item.deadline
            for item in snapshot.waits
        )
        if expired:
            def remove(current: RunSnapshot) -> None:
                current.waits = [
                    item
                    for item in current.waits
                    if not (
                        item.stage == stage.name
                        and item.job == job
                        and item.name == name
                        and item.deadline is not None
                        and now >= item.deadline
                    )
                ]

            self._commit(run_id, remove)
            raise WaitTimeoutError(f"wait {name!r} timed out")
        raise RunSuspended(name, timeout, job)

    def _interrupted(self, run_id: str) -> bool:
        status = self._store.run_status(run_id=run_id)
        return status is None or status in _HALTED

    def _run_hook(
        self,
        hooks: Hooks[Any] | None,
        kind: str,
        label: str,
        *args: Any,
    ) -> None:
        for fn in _listeners(hooks, kind):
            result = fn(*args)
            if inspect.isawaitable(result):
                self._run_async(result, timeout=None, stage_name=label)

    def _emit(
        self,
        *,
        run_id: str,
        type: EventType,
        stage: str | None,
        data: dict[str, Any] | None = None,
    ) -> None:
        self._store.append_event(
            event=RunEvent(
                run_id=run_id,
                seq=0,
                type=type,
                at=self._clock(),
                stage=stage,
                data=dict(data) if data else {},
            )
        )

    def _emit_custom(
        self,
        *,
        run_id: str,
        stage: str,
        name: str,
        data: dict[str, Any],
    ) -> None:
        payload = {"name": name, "payload": data}
        self._store.check_state(state=payload)
        self._emit(
            run_id=run_id,
            type=EventType.CUSTOM,
            stage=stage,
            data=payload,
        )


class LocalSignalSource:
    """In-process mailbox snapshot used by process-backend child engines."""

    def __init__(self, records: Sequence[SignalRecord]) -> None:
        self._records = [copy.deepcopy(item) for item in records if item.status == "pending"]
        self.acked: list[str] = []

    def pending(self, name: str) -> list[SignalRecord]:
        return [
            item
            for item in self._records
            if item.name == name and item.status == "pending"
        ]

    def ack(self, signal_ids: Sequence[str]) -> None:
        wanted = set(signal_ids)
        for item in self._records:
            if item.id in wanted and item.status == "pending":
                item.status = "acked"
                self.acked.append(item.id)


class _Services:
    """Engine-backed implementation of :class:`context.RunServices`."""

    def __init__(
        self,
        engine: Engine[Any],
        run_id: str,
        stage: Stage[Any],
        scope: ResourceScope,
        attempt_state: _StageAttempt | None = None,
        task_scope: ResourceScope | None = None,
    ) -> None:
        self._engine = engine
        self._run_id = run_id
        self._stage = stage
        self._scope = scope
        self._attempt_state = attempt_state
        self._task_scope = task_scope

    def for_task(self, task_scope: ResourceScope) -> _Services:
        return _Services(
            self._engine,
            self._run_id,
            self._stage,
            self._scope,
            self._attempt_state,
            task_scope=task_scope,
        )

    def checkpoint(self) -> None:
        self._engine.checkpoint(self._run_id)

    def acquire(
        self,
        key: str,
        factory: Callable[[], Any],
        dispose: Callable[[Any], Any] | None = None,
    ) -> Any:
        return self._scope.acquire(key, factory, dispose)

    def acquire_scoped(
        self,
        scope: str,
        key: str,
        factory: Callable[[], Any],
        dispose: Callable[[Any], Any] | None,
    ) -> Any:
        target = self._target_scope(scope)
        return target.acquire(key, factory, dispose)

    def resolve(
        self,
        ref: ResourceRef,
        *,
        scope: str = "run",
        lease: float | None = None,
    ) -> Any:
        return self._engine._resolve_resource(
            run_id=self._run_id,
            ref=ref,
            scope=self._target_scope(scope),
            lease=lease,
        )

    def _target_scope(self, scope: str) -> ResourceScope:
        if scope == "task":
            if self._task_scope is None:
                raise ResourceError("task scope is only available inside a job")
            return self._task_scope
        if scope == "app":
            app_scope = self._engine.app_scope
            if app_scope is None:
                raise ResourceError("app scope is not available for this engine")
            return app_scope
        return self._scope

    def on_cleanup(self, fn: Callable[[], Any]) -> None:
        self._scope.on_cleanup(fn)

    def emit(self, name: str, data: dict[str, Any]) -> None:
        self._engine._emit_custom(
            run_id=self._run_id,
            stage=self._stage.name,
            name=name,
            data=data,
        )

    def wait(
        self, name: str, timeout: float | None = None, *, job: str | None = None
    ) -> Any:
        return self._engine._wait_for_signal(
            run_id=self._run_id,
            stage=self._stage,
            scope=self._scope,
            name=name,
            timeout=timeout,
            job=job,
            attempt_state=self._attempt_state,
        )

    def ack_job_signals(self, key: str) -> None:
        if self._attempt_state is None:
            return
        ids = self._attempt_state.signal_ack.pop(key, [])
        if not ids:
            return
        self._engine._ack_signal_ids(ids)
        for signal_id in ids:
            self._attempt_state.signal_reserved.discard(signal_id)

    def release_job_signals(self, key: str) -> None:
        if self._attempt_state is None:
            return
        ids = self._attempt_state.signal_ack.pop(key, [])
        for signal_id in ids:
            self._attempt_state.signal_reserved.discard(signal_id)


async def _as_coroutine(awaitable: Any) -> Any:
    return await awaitable


def _discard(awaitable: Any) -> None:
    """Close a refused coroutine so it does not warn about never being awaited."""
    if inspect.iscoroutine(awaitable):
        awaitable.close()
