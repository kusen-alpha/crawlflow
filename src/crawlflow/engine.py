"""Event-driven DAG engine: parallel scheduling, retries, pause/cancel and sub-runs.

The engine never dedicates a thread to a run. ``resume`` submits every ready
stage to the shared executor and the last stage to finish advances the DAG
again, so a run only consumes threads while stages are running (plus one per
parent stage blocked in ``ctx.join``).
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
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Generic, cast

from .context import Context, S
from .coordinator import Permit, Policy
from .errors import (
    ContractError,
    CrawlflowError,
    FlowConfigError,
    RunExistsError,
    RunInterrupted,
    RunLockedError,
    RunNotFoundError,
    SnapshotConflictError,
    StageTimeoutError,
    SubRunError,
)
from .executor import Executor
from .flow import Flow
from .stage import Hooks, Job, JobStep, OnError, ParallelGroup, Stage
from .state import (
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
from .subrunner import SubRunner

logger = logging.getLogger("crawlflow.engine")

_STOPPED = frozenset({RunStatus.PAUSED, RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED})
_HALTED = frozenset({RunStatus.PAUSED, RunStatus.CANCELLED})
_SATISFIED = frozenset({StageStatus.SUCCEEDED, StageStatus.SKIPPED})


class _RuntimeScope:
    """Per-run runtime dict shared by its stages, with per-key build locks."""

    def __init__(self) -> None:
        self.values: dict[str, Any] = {}
        self._lock = threading.Lock()
        self._key_locks: dict[str, threading.Lock] = {}

    def acquire(self, key: str, factory: Callable[[], Any]) -> Any:
        with self._lock:
            key_lock = self._key_locks.setdefault(key, threading.Lock())
        with key_lock:
            with self._lock:
                if key in self.values:
                    return self.values[key]
            value = factory()
            with self._lock:
                self.values[key] = value
            return value


@dataclass
class _RunState:
    lock: threading.RLock
    running: dict[str, object]
    scope: _RuntimeScope
    child_tasks: dict[str, Future[None]] = field(default_factory=dict)


@dataclass
class _StageAttempt:
    """Mutable state of one stage plan run (shared with parallel job threads)."""

    stage: Stage[Any]
    working: dict[str, Any]
    jobs: dict[str, JobSnapshot]
    resumable: bool
    branches: list[str] = field(default_factory=list)
    interrupted: bool = False
    required_failure: str | None = None
    required_error: BaseException | None = None
    lock: threading.Lock = field(default_factory=threading.Lock)


class _JobFailure(Exception):
    """A required job failed after its own retries were exhausted."""


def _resume_summary(name: str, previous: JobSnapshot | None) -> JobSnapshot:
    if previous is None:
        return JobSnapshot(name=name)
    if previous.status is StageStatus.SUCCEEDED:
        return copy.deepcopy(previous)
    return JobSnapshot(name=name, attempts=previous.attempts)


def _capacity(policy: Policy) -> float:
    capacity = policy.capacity
    return float("inf") if capacity is None else float(capacity)


def _fresh_stage(stage: Stage[Any], *, unused: bool = False) -> StageSnapshot:
    snapshot = StageSnapshot(
        name=stage.name,
        jobs={job.name: JobSnapshot(name=job.name) for job in stage.iter_jobs()},
    )
    if unused:
        snapshot.status = StageStatus.SKIPPED
        snapshot.error = "unused: not reachable from entry"
    return snapshot


class Engine(Generic[S]):
    def __init__(
        self,
        *,
        flow: Flow[S],
        store: StateStore,
        executor: Executor | None = None,
        subrunner: SubRunner | None = None,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] | None = None,
        run_lease: float | None = 30.0,
    ) -> None:
        if run_lease is not None and run_lease <= 0:
            raise ValueError("run_lease must be > 0 or None")
        self._flow = flow
        self._store = store
        self._executor = executor if executor is not None else Executor()
        self._owns_executor = executor is None
        self._subrunner = subrunner
        self._sleep = sleep if sleep is not None else time.sleep
        self._clock = clock if clock is not None else time.time
        self._run_lease = run_lease
        self._owner_prefix = uuid.uuid4().hex
        self._states: dict[str, _RunState] = {}
        self._states_lock = threading.Lock()

    @property
    def flow(self) -> Flow[S]:
        return self._flow

    @property
    def store(self) -> StateStore:
        return self._store

    @property
    def executor(self) -> Executor:
        return self._executor

    def close(self) -> None:
        """Finish in-flight stages and release the pool when this engine owns it."""
        if self._owns_executor:
            self._executor.shutdown(wait=True)
        with self._states_lock:
            self._states.clear()

    # ------------------------------------------------------------------ runs

    def create(
        self,
        *,
        run_id: str,
        initial_state: dict[str, Any] | None = None,
        parent_run_id: str | None = None,
    ) -> RunSnapshot:
        """Create the run record without executing it."""
        if self._store.snapshot(run_id=run_id) is not None:
            raise RunExistsError(f"run {run_id!r} already exists")
        now = self._clock()
        snapshot = RunSnapshot(
            run_id=run_id,
            flow_name=self._flow.name,
            status=RunStatus.RUNNING,
            version=0,
            created_at=now,
            updated_at=now,
            stages={
                stage.name: _fresh_stage(
                    stage, unused=stage.name in self._flow.unused
                )
                for stage in self._flow.stages
            },
            state=dict(initial_state or {}),
            parent_run_id=parent_run_id,
        )
        stored = self._store.create_run(snapshot=snapshot)
        self._executor.reset(run_id)
        self._emit(run_id=run_id, type=EventType.RUN_STARTED, stage=None)
        return stored

    def run(
        self,
        *,
        run_id: str,
        initial_state: dict[str, Any] | None = None,
        parent_run_id: str | None = None,
    ) -> RunSnapshot:
        """Create and execute a run, blocking until it stops."""
        self.create(run_id=run_id, initial_state=initial_state, parent_run_id=parent_run_id)
        return self._drive(run_id)

    def resume(self, *, run_id: str) -> RunSnapshot:
        """Continue a paused or interrupted run, blocking until it stops again."""
        snapshot = self._load(run_id)
        if snapshot.status in (RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED):
            return snapshot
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
                if any(record.attempts or record.visits for record in snapshot.stages.values()):
                    self._emit(run_id=run_id, type=EventType.RUN_RESUMED, stage=None)
        return self._drive(run_id)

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

    def _drive(self, run_id: str) -> RunSnapshot:
        label = f"flow {self._flow.name!r}"
        with self._lease_guard(run_id):
            self._run_hook(self._flow.hooks, "start", label, self._load(run_id))
            self._advance(run_id)
            self._wait_stopped(run_id)
            snapshot = self._load(run_id)
            if snapshot.status is RunStatus.SUCCEEDED:
                self._run_hook(self._flow.hooks, "end", label, snapshot)
            elif snapshot.status is RunStatus.FAILED:
                self._run_hook(
                    self._flow.hooks, "error", label, snapshot, snapshot.error or ""
                )
            elif snapshot.status is RunStatus.CANCELLED:
                self._run_hook(self._flow.hooks, "end", label, snapshot)
            return snapshot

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

    def _advance(self, run_id: str) -> None:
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
                    return
                ready = [
                    stage.name
                    for stage in self._flow.stages
                    if snapshot.stages[stage.name].status is StageStatus.PENDING
                    and stage.name not in run_state.running
                    and self._dependencies_met(snapshot, stage.name)
                ]
                if ready:
                    for name in ready:
                        token = object()
                        run_state.running[name] = token
                        self._executor.submit(partial(self._run_task, run_id, name, token))
                    return
                if run_state.running:
                    return
                self._finalize(run_id, snapshot, run_state)
                return

    def _dependencies_met(self, snapshot: RunSnapshot, name: str) -> bool:
        return all(
            snapshot.stages[dep].status in _SATISFIED
            for dep in self._flow.dependencies(name)
        )

    def _finalize(self, run_id: str, snapshot: RunSnapshot, run_state: _RunState) -> None:
        failed = [
            name for name, record in snapshot.stages.items() if record.status is StageStatus.FAILED
        ]
        unfinished = [
            name
            for name, record in snapshot.stages.items()
            if record.status is not StageStatus.FAILED and record.status not in _SATISFIED
        ]
        if failed:
            stage_name: str | None = failed[0]
            error = snapshot.stages[failed[0]].error or "stage failed"
            status = RunStatus.FAILED
            event = EventType.RUN_FAILED
        elif unfinished:
            stage_name = unfinished[0]
            error = f"stages cannot run (unsatisfiable dependencies): {sorted(unfinished)}"
            status = RunStatus.FAILED
            event = EventType.RUN_FAILED
        else:
            stage_name = None
            error = None
            status = RunStatus.SUCCEEDED
            event = EventType.RUN_SUCCEEDED

        def mutate(current: RunSnapshot) -> None:
            current.status = status
            current.error = error

        self._commit(run_id, mutate)
        self._emit(
            run_id=run_id,
            type=event,
            stage=stage_name,
            data={"error": error} if error is not None else {},
        )
        self._settle(run_id, run_state)

    def _settle(self, run_id: str, run_state: _RunState) -> None:
        self._executor.notify_stopped(run_id)
        with self._states_lock:
            if self._states.get(run_id) is run_state:
                del self._states[run_id]
        self._executor.forget(run_id)

    def _wait_stopped(self, run_id: str) -> None:
        def poll() -> bool:
            status = self._store.run_status(run_id=run_id)
            if status is None or status not in _STOPPED:
                return False
            run_state = self._states.get(run_id)
            return run_state is None or not run_state.running

        self._executor.wait_stopped(run_id, poll)

    # ---------------------------------------------------------- stage runner

    def _run_task(self, run_id: str, name: str, token: object) -> None:
        try:
            self._execute_stage(run_id, name)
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

    def _execute_stage(self, run_id: str, name: str) -> None:
        # The stage may have been submitted before the run was paused or
        # cancelled and only now got a worker; never start new work then.
        if self._interrupted(run_id):
            return
        stage = self._flow.stage(name)
        run_state = self._run_state(run_id)

        def start(current: RunSnapshot) -> None:
            record = current.stages[name]
            record.visits += 1
            record.status = StageStatus.RUNNING
            if record.started_at is None:
                record.started_at = self._clock()
            record.finished_at = None
            record.error = None
            if record.partial_state is not None and stage.retry_unfinished:
                previous = dict(record.jobs)
                record.jobs = {
                    job.name: _resume_summary(job.name, previous.get(job.name))
                    for job in stage.iter_jobs()
                }
            else:
                record.partial_state = None
                record.jobs = {
                    job.name: JobSnapshot(name=job.name) for job in stage.iter_jobs()
                }

        snapshot = self._commit(run_id, start)
        original: dict[str, Any] = snapshot.state
        partial = snapshot.stages[name].partial_state
        resuming = partial is not None and stage.retry_unfinished
        # The run state may have changed while the stage was interrupted (for
        # example via ``inject``), so the partial copy is overlaid, not used
        # wholesale: keys written before the pause win only where both know them.
        working: dict[str, Any] = copy.deepcopy(original)
        if resuming and partial is not None:
            working.update(copy.deepcopy(partial))
        attempt_state = _StageAttempt(
            stage=stage,
            working=working,
            jobs=copy.deepcopy(snapshot.stages[name].jobs),
            resumable=stage.retry_unfinished,
        )
        values = {**working, "run_id": run_id, "stage": name, "flow": self._flow.name}
        services = _Services(self, run_id, stage, run_state.scope)
        policy = stage.retry
        attempt = 0
        last_error: str | None = None
        last_exception: BaseException | None = None
        interrupted = False
        interrupted_error: RunInterrupted | None = None
        contract_error: str | None = None
        contract_exception: ContractError | None = None
        stage_context: Context[Any] | None = None
        stage_label = f"stage {name!r}"
        attempt_hook_failed = False

        while True:
            attempt += 1
            if attempt > 1 and not stage.retry_unfinished:
                self._restart_attempt(attempt_state, original)
            permits = self._acquire(run_id, stage, values)
            if permits is None:
                interrupted = True
                break
            deadline = (
                None if stage.timeout is None else time.monotonic() + stage.timeout
            )
            stage_context = Context[Any](
                run_id=run_id,
                stage=name,
                attempt=attempt,
                state=attempt_state.working,
                runtime=run_state.scope.values,
                services=services,
            )
            attempt_hook_failed = False
            try:
                self._emit(
                    run_id=run_id,
                    type=EventType.STAGE_STARTED,
                    stage=name,
                    data={"attempt": attempt, "visit": snapshot.stages[name].visits},
                )
                try:
                    self._run_hook(stage.hooks, "start", stage_label, stage_context)
                except Exception:
                    attempt_hook_failed = True
                    raise
                self._run_plan(
                    run_id=run_id,
                    state=attempt_state,
                    services=services,
                    runtime=run_state.scope.values,
                    attempt=attempt,
                    deadline=deadline,
                )
                target = self._branch_target(
                    stage=stage, state=attempt_state
                )
            except RunInterrupted as error:
                interrupted = True
                interrupted_error = error
                break
            except ContractError as error:
                contract_error = str(error)
                contract_exception = error
                break
            except Exception as error:  # noqa: BLE001 - stage failure is data
                last_exception = error
                if isinstance(error, _JobFailure) and attempt_state.required_error is not None:
                    last_exception = attempt_state.required_error
                last_error = (
                    str(error)
                    if isinstance(error, _JobFailure)
                    else f"{type(error).__name__}: {error}"
                )
                logger.warning("stage %s attempt %s failed: %s", name, attempt, last_error)
                if attempt < policy.max_attempts:
                    self._emit(
                        run_id=run_id,
                        type=EventType.STAGE_RETRY_SCHEDULED,
                        stage=name,
                        data={"attempt": attempt, "error": last_error, "backoff": policy.backoff},
                    )
                    if not attempt_hook_failed:
                        self._run_hook(
                            stage.hooks, "error", stage_label, stage_context, last_exception
                        )
                    if policy.backoff > 0:
                        self._sleep(policy.backoff)
                    continue
                break
            else:
                self._succeed(
                    run_id,
                    attempt_state,
                    original,
                    target,
                    attempt,
                    services=services,
                    runtime=run_state.scope.values,
                )
                return
            finally:
                for permit in reversed(permits):
                    permit.release()

        if interrupted:
            self._reset_stage(run_id, attempt_state)
            if (
                interrupted_error is not None
                and stage_context is not None
                and not attempt_hook_failed
            ):
                self._run_hook(
                    stage.hooks, "error", stage_label, stage_context, interrupted_error
                )
        elif contract_error is not None:
            self._fail(
                run_id,
                stage,
                contract_error,
                contract=True,
                attempt=attempt,
                attempt_state=attempt_state,
                error=contract_exception,
                services=services,
                runtime=run_state.scope.values,
                notify=not attempt_hook_failed,
            )
        else:
            self._fail(
                run_id,
                stage,
                last_error or "stage failed",
                attempt=attempt,
                attempt_state=attempt_state,
                error=last_exception,
                services=services,
                runtime=run_state.scope.values,
                notify=not attempt_hook_failed,
            )

    def _restart_attempt(
        self, state: _StageAttempt, original: dict[str, Any]
    ) -> None:
        state.working.clear()
        state.working.update(copy.deepcopy(original))
        state.jobs.clear()
        for job in state.stage.iter_jobs():
            state.jobs[job.name] = JobSnapshot(name=job.name)
        state.branches.clear()
        state.interrupted = False
        state.required_failure = None
        state.required_error = None

    # ------------------------------------------------------------- job plan

    def _run_plan(
        self,
        *,
        run_id: str,
        state: _StageAttempt,
        services: _Services,
        runtime: dict[str, Any],
        attempt: int,
        deadline: float | None,
    ) -> None:
        state.interrupted = False
        state.required_failure = None
        state.required_error = None
        state.branches.clear()
        for step in cast("tuple[JobStep, ...]", state.stage.jobs):
            self.checkpoint(run_id)
            if isinstance(step, ParallelGroup):
                self._run_group(
                    run_id=run_id,
                    state=state,
                    group=step,
                    services=services,
                    runtime=runtime,
                    attempt=attempt,
                    deadline=deadline,
                )
            else:
                self._run_job(
                    run_id=run_id,
                    state=state,
                    job=step,
                    services=services,
                    runtime=runtime,
                    attempt=attempt,
                    deadline=deadline,
                )
            if state.interrupted or state.required_failure is not None:
                break
        if state.interrupted:
            raise RunInterrupted(f"stage {state.stage.name!r} was interrupted")
        if state.required_failure is not None:
            raise _JobFailure(state.required_failure)

    def _run_group(
        self,
        *,
        run_id: str,
        state: _StageAttempt,
        group: ParallelGroup,
        services: _Services,
        runtime: dict[str, Any],
        attempt: int,
        deadline: float | None,
    ) -> None:
        pending = [
            job
            for job in group.jobs
            if state.jobs[job.name].status is not StageStatus.SUCCEEDED
        ]
        if not pending:
            return
        capacity = min(state.stage.concurrency, len(pending))
        if capacity == 1:
            for job in pending:
                self.checkpoint(run_id)
                self._run_job(
                    run_id=run_id,
                    state=state,
                    job=job,
                    services=services,
                    runtime=runtime,
                    attempt=attempt,
                    deadline=deadline,
                )
            return

        queue: deque[Job[Any]] = deque(pending)
        lock = threading.Lock()
        errors: list[BaseException] = []

        def worker() -> None:
            while True:
                with lock:
                    if state.interrupted or errors or not queue:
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
                        deadline=deadline,
                    )
                except BaseException as error:  # noqa: BLE001 - re-raised below
                    with lock:
                        errors.append(error)
                    return

        threads = [
            threading.Thread(
                target=worker,
                name=f"crawlflow-job-{state.stage.name}",
                daemon=True,
            )
            for _ in range(capacity)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        if errors:
            raise errors[0]

    def _run_job(
        self,
        *,
        run_id: str,
        state: _StageAttempt,
        job: Job[Any],
        services: _Services,
        runtime: dict[str, Any],
        attempt: int,
        deadline: float | None,
    ) -> None:
        summary = state.jobs[job.name]
        if summary.status is StageStatus.SUCCEEDED:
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
        job_attempt = 0
        job_label = f"job {label!r}"
        while True:
            job_attempt += 1
            timeout = self._job_timeout(
                state=state, job=job, deadline=deadline
            )
            summary.status = StageStatus.RUNNING
            summary.attempts += 1
            if summary.started_at is None:
                summary.started_at = self._clock()
            context.job = job.name
            context.job_attempt = job_attempt
            self._emit(
                run_id=run_id,
                type=EventType.JOB_STARTED,
                stage=state.stage.name,
                data={
                    "job": job.name,
                    "attempt": job_attempt,
                    "required": job.required,
                },
            )
            context.state = copy.deepcopy(base)
            hook_failed = False
            try:
                try:
                    self._run_hook(job.hooks, "start", job_label, context)
                except Exception:
                    hook_failed = True
                    raise
                result = self._invoke_job(
                    job=job, ctx=context, timeout=timeout, label=label
                )
            except RunInterrupted as error:
                summary.status = StageStatus.PENDING
                summary.error = None
                summary.finished_at = None
                state.interrupted = True
                self._persist(run_id, state)
                self._emit(
                    run_id=run_id,
                    type=EventType.JOB_FAILED,
                    stage=state.stage.name,
                    data={
                        "job": job.name,
                        "attempt": job_attempt,
                        "required": job.required,
                        "error": str(error),
                        "interrupted": True,
                    },
                )
                if not hook_failed:
                    self._run_hook(job.hooks, "error", job_label, context, error)
                return
            except Exception as error:  # noqa: BLE001 - job failure is data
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
                    self._persist(run_id, state)
                    self._emit(
                        run_id=run_id,
                        type=EventType.JOB_RETRY_SCHEDULED,
                        stage=state.stage.name,
                        data={
                            "job": job.name,
                            "attempt": job_attempt,
                            "required": job.required,
                            "error": message,
                            "backoff": job.retry.backoff,
                        },
                    )
                    if not hook_failed:
                        self._run_hook(job.hooks, "error", job_label, context, error)
                    if job.retry.backoff > 0:
                        self._sleep(job.retry.backoff)
                    continue
                summary.status = StageStatus.FAILED
                summary.error = message
                summary.finished_at = self._clock()
                self._persist(run_id, state)
                self._emit(
                    run_id=run_id,
                    type=EventType.JOB_FAILED,
                    stage=state.stage.name,
                    data={
                        "job": job.name,
                        "attempt": job_attempt,
                        "required": job.required,
                        "error": message,
                    },
                )
                if not hook_failed:
                    self._run_hook(job.hooks, "error", job_label, context, error)
                if job.required:
                    state.required_failure = (
                        f"job {job.name!r} of stage {state.stage.name!r} "
                        f"failed: {message}"
                    )
                    state.required_error = error
                return
            else:
                self._merge(state, base, context.state)
                summary.status = StageStatus.SUCCEEDED
                summary.error = None
                summary.finished_at = self._clock()
                self._persist(run_id, state)
                self._emit(
                    run_id=run_id,
                    type=EventType.JOB_FINISHED,
                    stage=state.stage.name,
                    data={
                        "job": job.name,
                        "attempt": job_attempt,
                        "required": job.required,
                    },
                )
                self._run_hook(job.hooks, "end", job_label, context)
                if isinstance(result, str):
                    state.branches.append(result)
                return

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
            partial = copy.deepcopy(state.working) if state.resumable else None

        def mutate(current: RunSnapshot) -> None:
            record = current.stages[state.stage.name]
            record.jobs = jobs
            record.partial_state = partial

        self._commit(run_id, mutate)

    def _job_timeout(
        self, *, state: _StageAttempt, job: Job[Any], deadline: float | None
    ) -> float | None:
        if deadline is None:
            return job.timeout
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise StageTimeoutError(
                f"stage {state.stage.name!r} timed out after {state.stage.timeout}s"
            )
        if job.timeout is None:
            return remaining
        return min(job.timeout, remaining)

    def _succeed(
        self,
        run_id: str,
        state: _StageAttempt,
        original: dict[str, Any],
        target: str | None,
        attempt: int,
        *,
        services: _Services,
        runtime: dict[str, Any],
    ) -> None:
        looping = self._flow.descendants(target) if target is not None else frozenset()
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
            record.attempts += attempt
            record.finished_at = self._clock()
            record.error = None
            record.jobs = jobs
            record.partial_state = None
            for dependent in looping:
                other = current.stages[dependent]
                if other.status is StageStatus.RUNNING:
                    continue
                other.status = StageStatus.PENDING
                other.finished_at = None
                other.error = None

        snapshot = self._commit(run_id, mutate)
        data: dict[str, Any] = {"attempt": attempt}
        if target is not None:
            data["loop_to"] = target
        self._emit(
            run_id=run_id,
            type=EventType.STAGE_SUCCEEDED,
            stage=state.stage.name,
            data=data,
        )
        self._run_hook(
            state.stage.hooks,
            "end",
            f"stage {state.stage.name!r}",
            Context[Any](
                run_id=run_id,
                stage=state.stage.name,
                attempt=attempt,
                state=snapshot.state,
                runtime=runtime,
                services=services,
            ),
        )

    def _reset_stage(self, run_id: str, state: _StageAttempt) -> None:
        jobs = copy.deepcopy(state.jobs)
        partial = copy.deepcopy(state.working) if state.resumable else None

        def mutate(current: RunSnapshot) -> None:
            record = current.stages[state.stage.name]
            record.status = StageStatus.PENDING
            record.finished_at = None
            record.error = None
            record.jobs = jobs
            record.partial_state = partial

        self._commit(run_id, mutate)

    def _fail(
        self,
        run_id: str,
        stage: Stage[Any],
        message: str,
        *,
        contract: bool = False,
        attempt: int = 0,
        attempt_state: _StageAttempt | None = None,
        error: BaseException | None = None,
        services: _Services | None = None,
        runtime: dict[str, Any] | None = None,
        notify: bool = True,
    ) -> None:
        skipped = not contract and stage.on_error is OnError.SKIP
        status = StageStatus.SKIPPED if skipped else StageStatus.FAILED
        jobs = copy.deepcopy(attempt_state.jobs) if attempt_state is not None else None
        partial = (
            copy.deepcopy(attempt_state.working)
            if attempt_state is not None
            and attempt_state.resumable
            and not skipped
            and not contract
            else None
        )

        def mutate(current: RunSnapshot) -> None:
            record = current.stages[stage.name]
            record.status = status
            record.attempts += attempt
            record.finished_at = self._clock()
            record.error = message
            if jobs is not None:
                record.jobs = jobs
                record.partial_state = partial

        self._commit(run_id, mutate)
        data: dict[str, Any] = {"error": message}
        if contract:
            data["contract"] = True
        self._emit(
            run_id=run_id,
            type=EventType.STAGE_SKIPPED if skipped else EventType.STAGE_FAILED,
            stage=stage.name,
            data=data,
        )
        if notify and attempt_state is not None:
            self._run_hook(
                stage.hooks,
                "error",
                f"stage {stage.name!r}",
                Context[Any](
                    run_id=run_id,
                    stage=stage.name,
                    attempt=attempt,
                    state=attempt_state.working,
                    runtime=runtime if runtime is not None else {},
                    services=services,
                ),
                error if error is not None else CrawlflowError(message),
            )

    # -------------------------------------------------------------- branching

    def _branch_target(
        self, *, stage: Stage[Any], state: _StageAttempt
    ) -> str | None:
        if not state.branches:
            return None
        if len(state.branches) > 1:
            raise ContractError(
                f"stage {stage.name!r} returned multiple next stages: "
                f"{sorted(state.branches)}"
            )
        target = state.branches[0]
        try:
            self._flow.stage(target)
        except FlowConfigError:
            raise ContractError(
                f"stage {stage.name!r} returned unknown next stage {target!r}"
            ) from None
        if target in self._flow.unused:
            raise ContractError(
                f"stage {stage.name!r} returned unused next stage {target!r}"
            )
        return target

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
        if _gevent_patched():
            _discard(awaitable)
            raise CrawlflowError(
                f"async stage {stage_name!r} cannot run under gevent monkey-patching; "
                "use a sync stage that drives its own I/O"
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

    # --------------------------------------------------------------- sub-runs

    def _spawn(
        self,
        *,
        parent_run_id: str,
        stage: Stage[Any],
        flow: str,
        state: dict[str, Any],
        run_id: str | None,
    ) -> str:
        if self._subrunner is None:
            raise CrawlflowError(
                "sub-runs need a host SubRunner; build the engine through an App"
            )
        child_id = self._subrunner.create_child(
            parent_run_id=parent_run_id, flow=flow, state=state, run_id=run_id
        )
        self._emit(
            run_id=parent_run_id,
            type=EventType.SUB_RUN_STARTED,
            stage=stage.name,
            data={"sub_run_id": child_id, "flow": flow},
        )
        snapshot = self._load(parent_run_id)
        values = {
            **snapshot.state,
            "run_id": parent_run_id,
            "stage": stage.name,
            "flow": self._flow.name,
        }
        policies = (*self._flow.policies, *stage.sub_run_policies)
        subrunner = self._subrunner
        future = self._executor.submit(
            lambda: self._run_child(
                subrunner, parent_run_id, stage.name, child_id, policies, values
            )
        )
        run_state = self._run_state(parent_run_id)
        with run_state.lock:
            run_state.child_tasks[child_id] = future
        return child_id

    def _run_child(
        self,
        subrunner: SubRunner,
        parent_run_id: str,
        stage_name: str,
        child_id: str,
        policies: tuple[Policy, ...],
        values: dict[str, Any],
    ) -> None:
        permits: list[Permit] = []
        started = False
        try:
            for policy in policies:
                permit = self._executor.coordinator.acquire(
                    policy,
                    key=policy.resolve(values),
                    abort=lambda: self._interrupted(parent_run_id),
                )
                if permit is None:
                    break
                permits.append(permit)
            else:
                started = True
                subrunner.execute(child_id)
            if not started:
                self._abandon_child(child_id)
        except Exception:
            logger.exception("sub-run %s crashed", child_id)
        finally:
            for permit in reversed(permits):
                permit.release()
            child = self._store.snapshot(run_id=child_id)
            self._emit(
                run_id=parent_run_id,
                type=EventType.SUB_RUN_FINISHED,
                stage=stage_name,
                data={
                    "sub_run_id": child_id,
                    "status": child.status.value if child is not None else "missing",
                },
            )

    def _join(
        self,
        *,
        parent_run_id: str,
        run_ids: Sequence[str],
        timeout: float | None = None,
    ) -> list[RunSummary]:
        if self._subrunner is None:
            raise CrawlflowError(
                "sub-runs need a host SubRunner; build the engine through an App"
            )
        if not run_ids:
            self.checkpoint(parent_run_id)
            return []
        if not self._executor.begin_join():
            raise SubRunError(
                f"executor join capacity exhausted (max_workers="
                f"{self._executor.max_workers}); every other worker is already waiting "
                "in ctx.join, so queued sub-runs could never start"
            )
        try:
            self._subrunner.wait(
                run_ids=list(run_ids),
                abort=lambda: self._interrupted(parent_run_id),
                timeout=timeout,
            )
        finally:
            self._executor.end_join()
        self.checkpoint(parent_run_id)
        run_state = self._run_state(parent_run_id)
        for run_id in run_ids:
            with run_state.lock:
                task = run_state.child_tasks.pop(run_id, None)
            if task is not None:
                # The child status turns terminal inside its drive, before the
                # wrapper records SUB_RUN_FINISHED; wait for the wrapper so
                # join observers cannot see a finished run without its event.
                task.result()
        summaries: list[RunSummary] = []
        for run_id in run_ids:
            snapshot = self._store.snapshot(run_id=run_id)
            if snapshot is None:
                raise SubRunError(f"sub-run {run_id!r} disappeared")
            summaries.append(snapshot.summary())
        return summaries

    def _abandon_child(self, child_id: str) -> None:
        snapshot = self._store.snapshot(run_id=child_id)
        if snapshot is None or snapshot.status in _STOPPED:
            return
        snapshot.status = RunStatus.CANCELLED
        snapshot.error = "parent run stopped before the sub-run started"
        snapshot.updated_at = self._clock()
        try:
            self._store.save_snapshot(snapshot=snapshot, expected_version=snapshot.version)
        except SnapshotConflictError:
            logger.warning("could not cancel unstarted sub-run %s", child_id)
            return
        self._emit(
            run_id=child_id,
            type=EventType.RUN_CANCELLED,
            stage=None,
            data={"reason": "parent stopped"},
        )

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
                    lock=threading.RLock(), running={}, scope=_RuntimeScope()
                )
                self._states[run_id] = state
            return state

    def _acquire(
        self, run_id: str, stage: Stage[Any], values: dict[str, Any]
    ) -> list[Permit] | None:
        policies = (
            *self._flow.policies,
            *stage.policies,
            *self._flow.group_policies(stage.name),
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
        if hooks is None:
            return
        fn = hooks._get(kind)
        if fn is None:
            return
        try:
            result = fn(*args)
            if inspect.isawaitable(result):
                self._run_async(result, timeout=None, stage_name=label)
        except Exception:
            if hooks.strict:
                raise
            logger.exception("on_%s hook failed for %s", kind, label)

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


class _Services:
    """Engine-backed implementation of :class:`context.RunServices`."""

    def __init__(
        self, engine: Engine[Any], run_id: str, stage: Stage[Any], scope: _RuntimeScope
    ) -> None:
        self._engine = engine
        self._run_id = run_id
        self._stage = stage
        self._scope = scope

    def checkpoint(self) -> None:
        self._engine.checkpoint(self._run_id)

    def acquire(self, key: str, factory: Callable[[], Any]) -> Any:
        return self._scope.acquire(key, factory)

    def spawn(
        self,
        *,
        flow: str,
        state: dict[str, Any] | None = None,
        run_id: str | None = None,
    ) -> str:
        return self._engine._spawn(
            parent_run_id=self._run_id,
            stage=self._stage,
            flow=flow,
            state=dict(state or {}),
            run_id=run_id,
        )

    def join(
        self, run_ids: Sequence[str], *, timeout: float | None = None
    ) -> list[RunSummary]:
        return self._engine._join(
            parent_run_id=self._run_id, run_ids=list(run_ids), timeout=timeout
        )


async def _as_coroutine(awaitable: Any) -> Any:
    return await awaitable


def _discard(awaitable: Any) -> None:
    """Close a refused coroutine so it does not warn about never being awaited."""
    if inspect.iscoroutine(awaitable):
        awaitable.close()


def _gevent_patched() -> bool:
    try:
        import gevent.monkey  # type: ignore[import-untyped]
    except ImportError:
        return False
    return bool(
        gevent.monkey.is_module_patched("threading")
        or gevent.monkey.is_module_patched("socket")
    )
