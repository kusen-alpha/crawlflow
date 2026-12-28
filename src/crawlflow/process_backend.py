"""Spawn-based process pool and child-side execution for Stage/Job process backend."""

from __future__ import annotations

import contextlib
import copy
import multiprocessing as mp
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from .errors import (
    FlowConfigError,
    ProcessExecutionError,
    RunInterrupted,
    StageTimeoutError,
)
from .log_context import _reset_context, _set_context
from .state import (
    EventType,
    RunSnapshot,
    RunStatus,
    SignalRecord,
    StageSnapshot,
    WaitRecord,
)


@dataclass
class ProcessRequest:
    kind: str
    flow_name: str
    run_id: str
    stage: Any
    stage_snapshot: StageSnapshot
    state: dict[str, Any]
    waits: list[WaitRecord]
    signals: list[SignalRecord]
    log_context: dict[str, Any] = field(default_factory=dict)
    job_attempt: int = 1
    job_name: str | None = None
    job_base: dict[str, Any] | None = None


@dataclass
class ProcessResult:
    ok: bool
    state: dict[str, Any] = field(default_factory=dict)
    stage: StageSnapshot | None = None
    waits: list[WaitRecord] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)
    acked_signals: list[str] = field(default_factory=list)
    cleanup_failures: list[tuple[str | None, str]] = field(default_factory=list)
    error_kind: str | None = None
    error_message: str | None = None


class _ChildFlow:
    """Minimal Flow view used by a child Engine for one prepared stage."""

    def __init__(self, name: str, stage: Any) -> None:
        self.name = name
        self._stage = stage

    @property
    def stages(self) -> tuple[Any, ...]:
        return (self._stage,)

    @property
    def policies(self) -> tuple[Any, ...]:
        return ()

    @property
    def hooks(self) -> Any:
        from .stage import Hooks

        return Hooks()

    def stage(self, name: str) -> Any:
        if name == self._stage.name:
            return self._stage
        raise FlowConfigError(f"flow {self.name!r} has no stage {name!r}")


def _execute_request(
    request: ProcessRequest, cancel_event: Any = None
) -> ProcessResult:
    from .engine import Engine, LocalSignalSource
    from .executor import Executor
    from .stores.memory import InMemoryStateStore

    class _CancelStore(InMemoryStateStore):
        def run_status(self, *, run_id: str) -> RunStatus | None:
            if cancel_event is not None and cancel_event.is_set():
                return RunStatus.PAUSED
            return super().run_status(run_id=run_id)

    token = _set_context(
        {
            **request.log_context,
            "run_id": request.run_id,
            "stage": request.stage.name,
            "job": None,
            "attempt": None,
        }
    )
    engine: Any = None
    executor: Any = None
    try:
        store = _CancelStore()
        executor = Executor(max_workers=1)
        engine = Engine(
            flow=_ChildFlow(request.flow_name, request.stage),  # type: ignore[arg-type]
            store=store,
            executor=executor,
            run_lease=None,
        )
        engine._coordination_enabled = False
        engine._local_signals = LocalSignalSource(request.signals)
        snapshot = RunSnapshot(
            run_id=request.run_id,
            flow_name=request.flow_name,
            status=RunStatus.RUNNING,
            version=0,
            created_at=time.time(),
            updated_at=time.time(),
            stages={request.stage.name: copy.deepcopy(request.stage_snapshot)},
            state=copy.deepcopy(request.state),
            waits=copy.deepcopy(request.waits),
        )
        store.create_run(snapshot=snapshot)
        engine._run_state(request.run_id)
        engine._execute_stage(request.run_id, request.stage.name, _prepared=True)
        cleanup_failures: list[tuple[str | None, str]] = []
        scope = engine._scopes.pop(request.run_id, None)
        if scope is not None:
            for key, error in scope.close():
                cleanup_failures.append((key, error))
                with contextlib.suppress(Exception):
                    engine._emit(
                        run_id=request.run_id,
                        type=EventType.CLEANUP_FAILED,
                        stage=None,
                        data={"key": key, "error": error},
                    )
        final = store.snapshot(run_id=request.run_id)
        assert final is not None
        events = [
            {
                "type": event.type.value,
                "at": event.at,
                "stage": event.stage,
                "data": event.data,
            }
            for event in store.events(run_id=request.run_id)
        ]
        acked = list(getattr(engine._local_signals, "acked", []))
        return ProcessResult(
            ok=True,
            state=copy.deepcopy(final.state),
            stage=copy.deepcopy(final.stages[request.stage.name]),
            waits=copy.deepcopy(final.waits),
            events=events,
            acked_signals=acked,
            cleanup_failures=cleanup_failures,
        )
    except BaseException as error:  # noqa: BLE001 - returned to parent
        cleanup_failures = []
        if engine is not None:
            scope = engine._scopes.pop(request.run_id, None)
            if scope is not None:
                cleanup_failures = scope.close()
        return ProcessResult(
            ok=False,
            cleanup_failures=cleanup_failures,
            error_kind="internal",
            error_message=f"{type(error).__name__}: {error}",
        )
    finally:
        if executor is not None:
            with contextlib.suppress(Exception):
                executor.shutdown(wait=True)
        _reset_context(token)


def _worker_main(
    connection: Any, cancel_event: Any, max_tasks: int | None
) -> None:
    completed = 0
    while True:
        try:
            request = connection.recv()
        except EOFError:
            break
        except Exception:
            break
        if request is None:
            break
        try:
            result = _execute_request(request, cancel_event)
        except BaseException as error:  # noqa: BLE001 - reported to parent
            result = ProcessResult(
                ok=False,
                error_kind="internal",
                error_message=f"{type(error).__name__}: {error}",
            )
        try:
            connection.send(result)
        except Exception:
            break
        completed += 1
        if max_tasks is not None and completed >= max_tasks:
            break
    with contextlib.suppress(Exception):
        connection.close()


@dataclass
class _Worker:
    process: Any
    connection: Any
    cancel_event: Any
    busy: bool = False
    tasks: int = 0


class ProcessPool:
    """Fixed-size spawn pool where each worker runs one request at a time."""

    def __init__(
        self,
        *,
        max_workers: int = 1,
        max_tasks_per_child: int | None = None,
        cancel_grace: float = 5.0,
    ) -> None:
        if max_workers < 1:
            raise ValueError("process_workers must be >= 1")
        if max_tasks_per_child is not None and max_tasks_per_child < 1:
            raise ValueError("max_tasks_per_child must be >= 1 or None")
        if cancel_grace < 0:
            raise ValueError("cancel_grace must be >= 0")
        self._max_workers = max_workers
        self._max_tasks = max_tasks_per_child
        self._cancel_grace = cancel_grace
        self._context = mp.get_context("spawn")
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._workers: list[_Worker] = []
        self._closed = False

    def _spawn_locked(self) -> _Worker:
        parent_connection, child_connection = self._context.Pipe()
        cancel_event = self._context.Event()
        process = self._context.Process(
            target=_worker_main,
            args=(child_connection, cancel_event, self._max_tasks),
            daemon=True,
        )
        process.start()
        child_connection.close()
        worker = _Worker(
            process=process, connection=parent_connection, cancel_event=cancel_event
        )
        self._workers.append(worker)
        return worker

    def _acquire_worker(self) -> _Worker:
        with self._cond:
            while True:
                if self._closed:
                    raise ProcessExecutionError("process pool is closed")
                self._workers = [
                    worker for worker in self._workers if worker.process.is_alive() or worker.busy
                ]
                free = [worker for worker in self._workers if not worker.busy]
                if free:
                    worker = free[0]
                    worker.busy = True
                    worker.cancel_event.clear()
                    return worker
                alive = [worker for worker in self._workers if worker.process.is_alive()]
                if len(alive) < self._max_workers:
                    worker = self._spawn_locked()
                    worker.busy = True
                    worker.cancel_event.clear()
                    return worker
                self._cond.wait(0.05)

    def _drop_locked(self, worker: _Worker, *, terminate: bool) -> None:
        if worker in self._workers:
            self._workers.remove(worker)
        with contextlib.suppress(Exception):
            worker.connection.close()
        if terminate and worker.process.is_alive():
            with contextlib.suppress(OSError):
                worker.process.terminate()
            worker.process.join(1.0)
            if worker.process.is_alive():
                with contextlib.suppress(OSError):
                    worker.process.kill()
                worker.process.join(1.0)
        else:
            worker.process.join(0.5)
            if worker.process.is_alive():
                with contextlib.suppress(OSError):
                    worker.process.terminate()
                worker.process.join(0.5)
        self._cond.notify_all()

    def run(
        self,
        request: ProcessRequest,
        *,
        timeout: float | None,
        status: Callable[[], RunStatus | None] | None = None,
    ) -> ProcessResult:
        worker = self._acquire_worker()
        started = time.monotonic()
        deadline = None if timeout is None else started + timeout
        cancel_deadline: float | None = None
        cancel_signaled = False
        try:
            worker.connection.send(request)
        except Exception as error:
            with self._cond:
                self._drop_locked(worker, terminate=True)
            raise ProcessExecutionError(
                f"could not dispatch process task: {error}"
            ) from error
        result: ProcessResult | None = None
        while True:
            try:
                if worker.connection.poll(0.05):
                    result = worker.connection.recv()
                    break
            except (EOFError, OSError):
                break
            if not worker.process.is_alive():
                break
            now = time.monotonic()
            if timeout is not None and deadline is not None and now >= deadline:
                with self._cond:
                    self._drop_locked(worker, terminate=True)
                raise StageTimeoutError(f"process task timed out after {timeout}s")
            if status is not None and not cancel_signaled:
                current = status()
                if current is RunStatus.PAUSED:
                    worker.cancel_event.set()
                    cancel_signaled = True
                elif current is RunStatus.CANCELLED:
                    worker.cancel_event.set()
                    cancel_signaled = True
                    cancel_deadline = now + self._cancel_grace
            if cancel_deadline is not None and now >= cancel_deadline:
                with self._cond:
                    self._drop_locked(worker, terminate=True)
                raise RunInterrupted("run was cancelled; process worker terminated")
        if result is None:
            with self._cond:
                self._drop_locked(worker, terminate=True)
            raise ProcessExecutionError("process worker exited without a result")
        worker.tasks += 1
        with self._cond:
            if self._closed or (
                self._max_tasks is not None and worker.tasks >= self._max_tasks
            ):
                self._drop_locked(worker, terminate=False)
            else:
                worker.busy = False
                self._cond.notify_all()
        return result

    def shutdown(self, *, wait: bool = True) -> None:
        with self._cond:
            self._closed = True
            workers = list(self._workers)
            self._workers.clear()
            for worker in workers:
                with contextlib.suppress(Exception):
                    worker.connection.send(None)
            self._cond.notify_all()
        for worker in workers:
            if wait:
                worker.process.join(0.2)
            with contextlib.suppress(Exception):
                worker.connection.close()
            if worker.process.is_alive():
                with contextlib.suppress(OSError):
                    worker.process.terminate()
                worker.process.join(1.0)
            if worker.process.is_alive():
                with contextlib.suppress(OSError):
                    worker.process.kill()
                worker.process.join(1.0)
