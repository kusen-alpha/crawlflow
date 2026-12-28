from __future__ import annotations

import os
import threading
import time
from typing import Any

import pytest

from crawlflow import (
    App,
    EventType,
    Executor,
    Flow,
    FlowConfigError,
    Hooks,
    InMemoryStateStore,
    Job,
    RetryPolicy,
    RunStatus,
    SQLiteStateStore,
    Stage,
    StageSnapshot,
    StageStatus,
    parallel,
)
from crawlflow.errors import (
    ProcessExecutionError,
    RunInterrupted,
    StageTimeoutError,
)
from crawlflow.log_context import current_log_context
from crawlflow.process_backend import (
    ProcessPool,
    ProcessRequest,
    ProcessResult,
    _ChildFlow,
    _execute_request,
    _Worker,
    _worker_main,
)
from crawlflow.state import JobSnapshot, SignalRecord, WaitRecord

# --------------------------------------------------------------- stage helpers


def stage_fn(ctx: Any) -> None:
    ctx.state["pid"] = os.getpid()
    ctx.state["x"] = ctx.state.get("x", 0) + 1


def job_fn(ctx: Any) -> None:
    ctx.state["job_pid"] = os.getpid()


def _proc_acquire_and_event(ctx: Any) -> None:
    class Res:
        pass

    path = ctx.state["logfile"]

    def dispose(_r: Any) -> None:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write("disposed")

    ctx.acquire("r", Res, dispose=dispose)
    ctx.on_cleanup(lambda: None)
    ctx.emit("proc.event", {"pid": os.getpid()})
    ctx.state["pid"] = os.getpid()


def _proc_wait(ctx: Any) -> None:
    ctx.state["answer"] = ctx.wait("go", timeout=5.0)


def _proc_sleep_forever(ctx: Any) -> None:
    while True:
        time.sleep(0.05)
        ctx.checkpoint()


def _proc_until_file(ctx: Any) -> None:
    path = ctx.state["stopfile"]
    while not os.path.exists(path):
        time.sleep(0.02)
        ctx.checkpoint()
    ctx.state["stopped"] = True


def _proc_cleanup_fail(ctx: Any) -> None:
    ctx.acquire("bad", object, dispose=_raise_dispose)
    ctx.on_cleanup(_raise_cleanup)
    ctx.state["ran"] = True


def _raise_dispose(_obj: Any) -> None:
    raise RuntimeError("dispose boom")


def _raise_cleanup() -> None:
    raise ValueError("cleanup boom")


def _proc_hook_start(ctx: Any) -> None:
    ctx.state["hook_start"] = True


def _proc_hook_end(ctx: Any) -> None:
    ctx.state["hook_end"] = True


def _proc_emit_and_context(ctx: Any) -> None:
    ctx.emit("invoice.uploaded", {"n": 1})
    ctx.state["pid"] = os.getpid()
    ctx.state["log_context"] = current_log_context()


def job_process_fn(ctx: Any) -> None:
    ctx.state["job_pid"] = os.getpid()
    ctx.emit("job.event", {"n": 1})
    ctx.state["job_log_context"] = current_log_context()


def _job_wait(ctx: Any) -> None:
    ctx.state["job_answer"] = ctx.wait("job-go", timeout=5.0)


def _job_wait_no_timeout(ctx: Any) -> None:
    ctx.state["job_answer"] = ctx.wait("job-go")


def _job_hook_start(ctx: Any) -> None:
    ctx.state["job_hook_start"] = True


def _job_hook_end(ctx: Any) -> None:
    ctx.state["job_hook_end"] = True


def _job_sleep_forever(ctx: Any) -> None:
    while True:
        time.sleep(0.05)
        ctx.checkpoint()


def _job_block_without_checkpoint(ctx: Any) -> None:
    time.sleep(15.0)


def _job_fail(ctx: Any) -> None:
    raise RuntimeError("boom job")


def _job_flaky(ctx: Any) -> None:
    marker = ctx.state["marker"]
    if not os.path.exists(marker):
        with open(marker, "w", encoding="utf-8") as handle:
            handle.write("x")
        raise RuntimeError("first job attempt")
    ctx.state["retried"] = True


def _job_exit(ctx: Any) -> None:
    os._exit(7)


def _stage_snapshot(stage: Stage[Any]) -> StageSnapshot:
    return StageSnapshot(
        name=stage.name,
        status=StageStatus.PENDING,
        jobs={
            job.name: JobSnapshot(name=job.name, status=StageStatus.PENDING)
            for job in stage.iter_jobs()
        },
    )


def _request(
    stage: Stage[Any],
    *,
    run_id: str = "c1",
    state: dict[str, Any] | None = None,
    waits: list[WaitRecord] | None = None,
    signals: list[SignalRecord] | None = None,
    log_context: dict[str, Any] | None = None,
) -> ProcessRequest:
    return ProcessRequest(
        kind="stage",
        flow_name="pf",
        run_id=run_id,
        stage=stage,
        stage_snapshot=_stage_snapshot(stage),
        state=dict(state or {}),
        waits=list(waits or []),
        signals=list(signals or []),
        log_context=dict(log_context or {}),
    )


def _wait_for_status(
    store: Any, run_id: str, status: RunStatus, timeout: float = 8.0
) -> Any:
    deadline = time.time() + timeout
    while time.time() < deadline:
        snap = store.snapshot(run_id=run_id)
        if snap is not None and snap.status is status:
            return snap
        time.sleep(0.03)
    raise AssertionError(f"run {run_id} never reached {status}")


# --------------------------------------------------------------- real process tests


def test_stage_process(tmp_path: Any) -> None:
    stage = Stage(name="p", jobs=(Job(stage_fn, name="s"),))
    flow = Flow(name="f", entry=stage, entry_executor="process")
    store = SQLiteStateStore(str(tmp_path / "db.sqlite"))
    executor = Executor(max_workers=2, process_workers=1)
    try:
        snap = flow.build(store=store, executor=executor).run(
            run_id="r1", initial_state={"x": 1}
        )
        assert snap.status.value == "succeeded", snap.error
        assert snap.state["x"] == 2
        assert snap.state["pid"] != os.getpid()
    finally:
        executor.shutdown()


def test_job_process(tmp_path: Any) -> None:
    stage = Stage(
        name="p",
        jobs=(parallel(Job(job_fn, name="j"), executor="process"),),
    )
    flow = Flow(name="f", entry=stage)
    store = SQLiteStateStore(str(tmp_path / "db.sqlite"))
    executor = Executor(max_workers=2, process_workers=1)
    try:
        snap = flow.build(store=store, executor=executor).run(run_id="r1")
        assert snap.status.value == "succeeded", snap.error
        assert snap.state["job_pid"] != os.getpid()
    finally:
        executor.shutdown()


def test_process_stage_events_cleanup_wait(tmp_path: Any) -> None:
    stage_obj = Stage(
        name="p",
        jobs=(
            Job(_proc_acquire_and_event, name="j"),
            Job(_proc_wait, name="w"),
        ),
    )
    flow = Flow(name="pflow", entry=stage_obj, entry_executor="process")
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    app = App(
        store=store,
        flows=[flow],
        workers=1,
        poll_interval=0.02,
        executor=executor,
    )
    app.open()
    try:
        log_file = tmp_path / "cleanup.txt"
        app.start(flow="pflow", run_id="r1", state={"logfile": str(log_file)})
        deadline = time.time() + 8
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.status.value == "waiting":
                break
            time.sleep(0.03)
        snap = store.snapshot(run_id="r1")
        assert snap is not None and snap.status.value == "waiting", snap
        assert any(
            e.type is EventType.CUSTOM and e.data["name"] == "proc.event"
            for e in store.events(run_id="r1")
        )
        # The child scope closes (and disposes) before the suspended child exits.
        assert log_file.read_text(encoding="utf-8") == "disposed"
        app.control.signal_receipt(run_id="r1", name="go", payload={"x": 1})
        deadline = time.time() + 8
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.status.value == "succeeded":
                break
            time.sleep(0.03)
        snap = store.snapshot(run_id="r1")
        assert snap is not None and snap.status.value == "succeeded", snap
        assert snap.state["answer"] == {"x": 1}
        assert log_file.read_text(encoding="utf-8") == "disposed"
    finally:
        app.close()
        executor.shutdown()


def test_process_stage_hooks_events_and_log_context() -> None:
    stage = Stage(
        name="p",
        jobs=(Job(_proc_emit_and_context, name="j"),),
        hooks=Hooks(on_start=_proc_hook_start, on_end=_proc_hook_end),
    )
    flow = Flow(name="pflow", entry=stage, entry_executor="process")
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    try:
        snap = flow.build(store=store, executor=executor).run(run_id="r1")
        assert snap.status.value == "succeeded", snap.error
        assert snap.state["hook_start"] is True
        assert snap.state["hook_end"] is True
        assert snap.state["pid"] != os.getpid()
        assert snap.state["log_context"] == {
            "run_id": "r1",
            "stage": "p",
            "job": "j",
            "attempt": 1,
        }
        custom = [
            e
            for e in store.events(run_id="r1")
            if e.type is EventType.CUSTOM and e.data["name"] == "invoice.uploaded"
        ]
        assert len(custom) == 1
        assert custom[0].data["payload"] == {"n": 1}
    finally:
        executor.shutdown()


def test_process_stage_cleanup_failure_events() -> None:
    stage = Stage(
        name="p",
        jobs=(Job(_proc_cleanup_fail, name="j"),),
    )
    flow = Flow(name="pflow", entry=stage, entry_executor="process")
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    try:
        snap = flow.build(store=store, executor=executor).run(run_id="r1")
        assert snap.status.value == "succeeded", snap.error
        cleanup_events = [
            e for e in store.events(run_id="r1") if e.type is EventType.CLEANUP_FAILED
        ]
        assert len(cleanup_events) == 2
        keys = {e.data["key"] for e in cleanup_events}
        assert keys == {"bad", None}
    finally:
        executor.shutdown()


def test_process_timeout_kills_and_fails() -> None:
    stage_obj = Stage(
        name="p",
        jobs=(Job(_proc_sleep_forever, name="j", timeout=0.3),),
    )
    flow = Flow(name="pflow", entry=stage_obj, entry_executor="process")
    store = InMemoryStateStore()
    engine = flow.build(store=store)
    try:
        snap = engine.run(run_id="r1")
        assert snap.status.value == "failed"
        assert "StageTimeoutError" in (snap.error or "")
    finally:
        engine.close()


def test_process_cancel_grace_kills() -> None:
    stage_obj = Stage(
        name="p",
        jobs=(Job(_proc_sleep_forever, name="j"),),
    )
    flow = Flow(name="pflow", entry=stage_obj, entry_executor="process")
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1, cancel_grace=0.2)
    app = App(
        store=store,
        flows=[flow],
        workers=1,
        poll_interval=0.02,
        executor=executor,
    )
    app.open()
    try:
        app.start(flow="pflow", run_id="r1")
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and any(st.status.value == "running" for st in snap.stages.values()):
                break
            time.sleep(0.03)
        time.sleep(0.2)
        app.control.cancel(run_id="r1")
        deadline = time.time() + 3
        while time.time() < deadline:
            owner = store.run_owner(run_id="r1")
            if owner is None:
                break
            time.sleep(0.03)
        assert store.snapshot(run_id="r1").status.value == "cancelled"
    finally:
        app.close()
        executor.shutdown()


def test_process_pause_then_resume(tmp_path: Any) -> None:
    stop_file = tmp_path / "stop"
    stage = Stage(
        name="p",
        jobs=(Job(_proc_until_file, name="j"),),
    )
    flow = Flow(name="pflow", entry=stage, entry_executor="process")
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    app = App(
        store=store,
        flows=[flow],
        workers=1,
        poll_interval=0.02,
        executor=executor,
    )
    app.open()
    try:
        app.start(flow="pflow", run_id="r1", state={"stopfile": str(stop_file)})
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.stages["p"].status.value == "running":
                break
            time.sleep(0.02)
        app.control.pause(run_id="r1")
        _wait_for_status(store, "r1", RunStatus.PAUSED)
        # Let the worker observe the pause and release the stage.
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.stages["p"].status.value == "pending":
                break
            time.sleep(0.02)
        assert store.snapshot(run_id="r1").stages["p"].status.value == "pending"  # type: ignore[union-attr]
        stop_file.write_text("go", encoding="utf-8")
        app.resume(run_id="r1")
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.status is RunStatus.SUCCEEDED:
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state["stopped"] is True
    finally:
        app.close()
        executor.shutdown()


def test_process_job_wait_and_events() -> None:
    stage = Stage(
        name="p",
        jobs=(parallel(Job(_job_wait, name="w"), executor="process"),),
    )
    flow = Flow(name="pflow", entry=stage)
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    app = App(
        store=store,
        flows=[flow],
        workers=1,
        poll_interval=0.02,
        executor=executor,
    )
    app.open()
    try:
        app.start(flow="pflow", run_id="r1")
        deadline = time.time() + 8
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.status is RunStatus.WAITING:
                break
            time.sleep(0.02)
        assert store.snapshot(run_id="r1").status is RunStatus.WAITING  # type: ignore[union-attr]
        app.control.signal_receipt(run_id="r1", name="job-go", payload="ok")
        deadline = time.time() + 8
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.status is RunStatus.SUCCEEDED:
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state["job_answer"] == "ok"
        assert store.pending_signals(run_id="r1") == []
    finally:
        app.close()
        executor.shutdown()


def test_process_job_retry() -> None:
    marker_holder: dict[str, Any] = {}

    def body_for_flow(ctx: Any) -> None:
        _job_flaky(ctx)

    # State must be serializable; create the marker path in tmp via env-like state
    # supplied at run start, so use a module-level path based on cwd temp.
    import tempfile
    from pathlib import Path

    marker = Path(tempfile.mkdtemp()) / "marker"
    marker_holder["path"] = marker

    stage = Stage(
        name="p",
        jobs=(
            parallel(
                Job(
                    _job_flaky,
                    name="j",
                    retry=RetryPolicy(max_attempts=2),
                ),
                executor="process",
            ),
        ),
    )
    flow = Flow(name="pflow", entry=stage)
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    try:
        snap = flow.build(store=store, executor=executor).run(
            run_id="r1", initial_state={"marker": str(marker)}
        )
        assert snap.status.value == "succeeded", snap.error
        assert snap.state["retried"] is True
        assert snap.stages["p"].jobs["j"].attempts == 2
        del body_for_flow
    finally:
        executor.shutdown()


def test_process_job_failure_and_timeout() -> None:
    fail_stage = Stage(
        name="p",
        jobs=(parallel(Job(_job_fail, name="j"), executor="process"),),
    )
    fail_flow = Flow(name="fail", entry=fail_stage)
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    try:
        snap = fail_flow.build(store=store, executor=executor).run(run_id="r1")
        assert snap.status.value == "failed"
        assert "boom job" in (snap.error or "")

        timeout_stage = Stage(
            name="p",
            jobs=(
                parallel(
                    Job(
                        _job_sleep_forever,
                        name="j",
                        timeout=0.3,
                    ),
                    executor="process",
                ),
            ),
        )
        timeout_flow = Flow(name="timeout", entry=timeout_stage)
        snap2 = timeout_flow.build(store=store, executor=executor).run(run_id="r2")
        assert snap2.status.value == "failed"
        assert "StageTimeoutError" in (snap2.error or "")
    finally:
        executor.shutdown()


def test_process_job_crash_replaces_worker() -> None:
    crash_stage = Stage(
        name="p",
        jobs=(parallel(Job(_job_exit, name="j"), executor="process"),),
    )
    crash_flow = Flow(name="crash", entry=crash_stage)
    good_stage = Stage(
        name="p",
        jobs=(parallel(Job(job_process_fn, name="j"), executor="process"),),
    )
    good_flow = Flow(name="good", entry=good_stage)
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    try:
        crashed = crash_flow.build(store=store, executor=executor).run(run_id="r1")
        assert crashed.status.value == "failed"
        assert "ProcessExecutionError" in (crashed.error or "")
        good = good_flow.build(store=store, executor=executor).run(run_id="r2")
        assert good.status.value == "succeeded", good.error
        assert good.state["job_pid"] != os.getpid()
        assert good.state["job_log_context"] == {
            "run_id": "r2",
            "stage": "p",
            "job": "j",
            "attempt": 1,
        }
        custom = [
            e
            for e in store.events(run_id="r2")
            if e.type is EventType.CUSTOM and e.data["name"] == "job.event"
        ]
        assert len(custom) == 1
    finally:
        executor.shutdown()


def test_max_tasks_per_child_recycles_worker() -> None:
    flow = Flow(
        name="pid",
        entry=Stage(name="p", jobs=(Job(stage_fn, name="j"),)),
        entry_executor="process",
    )
    store = InMemoryStateStore()
    executor = Executor(
        max_workers=2, process_workers=1, max_tasks_per_child=1
    )
    try:
        engine = flow.build(store=store, executor=executor)
        first = engine.run(run_id="r1")
        second = engine.run(run_id="r2")
        assert first.status.value == "succeeded", first.error
        assert second.status.value == "succeeded", second.error
        assert first.state["pid"] != second.state["pid"]
    finally:
        executor.shutdown()


# --------------------------------------------------------------- config validation


def test_process_flow_validation() -> None:
    with pytest.raises(FlowConfigError, match="executor"):
        Flow(
            name="bad",
            entry=Stage(name="s", jobs=(Job(stage_fn, name="j"),)),
            entry_executor="remote",
        )
    with pytest.raises(FlowConfigError, match="executor"):
        parallel(Job(stage_fn, name="j"), executor="remote")
    with pytest.raises(FlowConfigError, match="nested process"):
        Flow(
            name="bad",
            entry=Stage(
                name="s",
                jobs=(parallel(Job(stage_fn, name="j"), executor="process"),),
            ),
            entry_executor="process",
        )
    with pytest.raises(FlowConfigError, match="not picklable"):
        Flow(
            name="bad",
            entry=Stage(
                name="s",
                jobs=(parallel(Job(lambda ctx: None, name="j"), executor="process"),),
            ),
        )

    def local_hook(ctx: Any) -> None:
        pass

    with pytest.raises(FlowConfigError, match="not picklable"):
        Flow(
            name="bad",
            entry=Stage(
                name="s",
                jobs=(Job(stage_fn, name="j"),),
                hooks=Hooks(on_start=local_hook),
            ),
            entry_executor="process",
        )
    # A process Job group in a thread stage with a local callable is rejected too.
    with pytest.raises(FlowConfigError, match="not picklable"):
        Flow(
            name="bad",
            entry=Stage(
                name="s",
                jobs=(parallel(Job(local_hook, name="j"), executor="process"),),
            ),
        )
    # A process successor group containing a process Job group is nested.
    root = Stage(name="root", jobs=(Job(stage_fn, name="root"),))
    inner = Stage(
        name="inner",
        jobs=(parallel(Job(stage_fn, name="inner"), executor="process"),),
    )
    root.next_stages = parallel(inner, executor="process")
    with pytest.raises(FlowConfigError, match="nested process"):
        Flow(name="bad", entry=root)


# --------------------------------------------------------------- child internals


def test_child_flow_adapter_methods() -> None:
    stage = Stage(name="s", jobs=(Job(stage_fn, name="j"),))
    child = _ChildFlow("f", stage)
    assert child.name == "f"
    assert child.stages == (stage,)
    assert child.policies == ()
    assert isinstance(child.hooks, Hooks)
    assert child.stage("s") is stage
    with pytest.raises(FlowConfigError, match="no stage"):
        child.stage("missing")


def test_execute_request_in_process_success_and_cleanup_failures() -> None:
    stage = Stage(name="s", jobs=(Job(_proc_cleanup_fail, name="j"),))
    result = _execute_request(_request(stage))
    assert result.ok is True
    assert result.state["ran"] is True
    assert result.cleanup_failures == [
        ("bad", "RuntimeError: dispose boom"),
        (None, "ValueError: cleanup boom"),
    ] or {item[0] for item in result.cleanup_failures} == {"bad", None}
    assert result.acked_signals == []
    cleanup_events = [
        item for item in result.events if item["type"] == EventType.CLEANUP_FAILED.value
    ]
    assert len(cleanup_events) == 2


def test_execute_request_in_process_with_signal() -> None:
    stage = Stage(name="s", jobs=(Job(_proc_wait, name="j"),))
    signal = SignalRecord(
        id="sig-1",
        run_id="c1",
        name="go",
        payload={"yes": True},
        created_at=1.0,
    )
    result = _execute_request(_request(stage, signals=[signal]))
    assert result.ok is True
    assert result.state["answer"] == {"yes": True}
    assert result.acked_signals == ["sig-1"]


def test_execute_request_in_process_wait_suspends() -> None:
    stage = Stage(name="s", jobs=(Job(_proc_wait, name="j"),))
    result = _execute_request(_request(stage))
    assert result.ok is True
    assert result.stage is not None
    assert result.stage.status is StageStatus.PENDING
    assert len(result.waits) == 1
    assert result.waits[0].name == "go"


def test_execute_request_in_process_cancelled() -> None:
    class _Event:
        def is_set(self) -> bool:
            return True

    stage = Stage(name="s", jobs=(Job(_proc_sleep_forever, name="j"),))
    result = _execute_request(_request(stage), cancel_event=_Event())
    assert result.ok is True
    assert result.stage is not None
    assert result.stage.status is StageStatus.PENDING


def test_execute_request_internal_error() -> None:
    stage = Stage(name="s", jobs=(Job(stage_fn, name="j"),))
    result = _execute_request(_request(stage, state={"bad": object()}))
    assert result.ok is False
    assert result.error_kind == "internal"
    assert "StateSerializationError" in (result.error_message or "")


def test_execute_request_error_closes_run_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from crawlflow.engine import Engine

    stage = Stage(name="s", jobs=(Job(stage_fn, name="j"),))

    def explode(self: Any, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError("child exploded")

    monkeypatch.setattr(Engine, "_execute_stage", explode)
    result = _execute_request(_request(stage))
    assert result.ok is False
    assert result.error_kind == "internal"
    assert "RuntimeError: child exploded" in (result.error_message or "")
    assert result.cleanup_failures == []


class _FakeConnection:
    def __init__(
        self,
        incoming: list[Any] | None = None,
        *,
        recv_error: BaseException | None = None,
        send_error: BaseException | None = None,
        poll_values: list[Any] | None = None,
    ) -> None:
        self.incoming = list(incoming or [])
        self.recv_error = recv_error
        self.send_error = send_error
        self.poll_values = list(poll_values or [])
        self.sent: list[Any] = []
        self.closed = False

    def recv(self) -> Any:
        if self.recv_error is not None:
            raise self.recv_error
        if not self.incoming:
            raise EOFError
        return self.incoming.pop(0)

    def send(self, value: Any) -> None:
        if self.send_error is not None:
            raise self.send_error
        self.sent.append(value)

    def poll(self, timeout: float | None = None) -> bool:
        if self.poll_values:
            value = self.poll_values.pop(0)
            if isinstance(value, BaseException):
                raise value
            return bool(value)
        return False

    def close(self) -> None:
        self.closed = True


def test_worker_main_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    stage = Stage(name="s", jobs=(Job(stage_fn, name="j"),))
    request = _request(stage)
    connection = _FakeConnection([request, None])
    cancel_event = threading.Event()
    _worker_main(connection, cancel_event, None)
    assert len(connection.sent) == 1
    assert connection.sent[0].ok is True
    assert connection.closed is True

    # max_tasks_per_child stops after N tasks.
    connection = _FakeConnection([request, request])
    _worker_main(connection, cancel_event, 1)
    assert len(connection.sent) == 1

    # EOF/invalid recv ends cleanly.
    _worker_main(_FakeConnection(recv_error=EOFError()), cancel_event, None)
    _worker_main(_FakeConnection(recv_error=RuntimeError("pipe")), cancel_event, None)

    # send exception breaks after execution.
    broken = _FakeConnection([request], send_error=OSError("closed"))
    _worker_main(broken, cancel_event, None)
    assert broken.closed is True

    # unexpected worker exception is converted into an error result.
    def explode(request: Any, cancel_event: Any = None) -> ProcessResult:
        raise RuntimeError("worker exploded")

    import crawlflow.process_backend as backend

    monkeypatch.setattr(backend, "_execute_request", explode)
    failed = _FakeConnection([request, None])
    _worker_main(failed, cancel_event, None)
    assert failed.sent[0].ok is False
    assert "worker exploded" in (failed.sent[0].error_message or "")


# --------------------------------------------------------------- ProcessPool unit paths


class _FakeCancelEvent:
    def __init__(self) -> None:
        self.value = False
        self.set_calls = 0
        self.clear_calls = 0

    def set(self) -> None:
        self.value = True
        self.set_calls += 1

    def clear(self) -> None:
        self.value = False
        self.clear_calls += 1

    def is_set(self) -> bool:
        return self.value


class _FakeProcess:
    def __init__(
        self,
        *,
        alive: bool = True,
        terminate_effect: bool = True,
        kill_effect: bool = True,
    ) -> None:
        self.alive = alive
        self.terminate_effect = terminate_effect
        self.kill_effect = kill_effect
        self.terminate_calls = 0
        self.kill_calls = 0
        self.join_calls: list[float | None] = []

    def is_alive(self) -> bool:
        return self.alive

    def join(self, timeout: float | None = None) -> None:
        self.join_calls.append(timeout)

    def terminate(self) -> None:
        self.terminate_calls += 1
        if self.terminate_effect:
            self.alive = False

    def kill(self) -> None:
        self.kill_calls += 1
        if self.kill_effect:
            self.alive = False


class _PoolFakeConnection(_FakeConnection):
    def __init__(
        self,
        *,
        process: _FakeProcess | None = None,
        die_on_send: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.process = process
        self.die_on_send = die_on_send

    def send(self, value: Any) -> None:
        if self.send_error is not None:
            raise self.send_error
        self.sent.append(value)
        if self.die_on_send and self.process is not None:
            self.process.alive = False


def _fake_worker(
    connection: _PoolFakeConnection,
    process: _FakeProcess,
    cancel_event: _FakeCancelEvent | None = None,
) -> _Worker:
    return _Worker(
        process=process,
        connection=connection,
        cancel_event=cancel_event or _FakeCancelEvent(),
    )


def _pool_request() -> ProcessRequest:
    stage = Stage(name="s", jobs=(Job(stage_fn, name="j"),))
    return _request(stage)


def test_process_pool_validation_and_closed() -> None:
    with pytest.raises(ValueError, match="process_workers"):
        ProcessPool(max_workers=0)
    with pytest.raises(ValueError, match="max_tasks_per_child"):
        ProcessPool(max_tasks_per_child=0)
    with pytest.raises(ValueError, match="cancel_grace"):
        ProcessPool(cancel_grace=-1)
    pool = ProcessPool()
    pool._closed = True
    with pytest.raises(ProcessExecutionError, match="closed"):
        pool._acquire_worker()


def test_process_pool_run_paths() -> None:
    request = _pool_request()

    # dispatch failure drops the worker and raises ProcessExecutionError
    process = _FakeProcess()
    conn = _PoolFakeConnection(process=process, send_error=OSError("broken pipe"))
    pool = ProcessPool()
    pool._workers.append(_fake_worker(conn, process))
    with pytest.raises(ProcessExecutionError, match="could not dispatch"):
        pool.run(request, timeout=None)
    assert pool._workers == []
    assert conn.closed

    # process dies without a result
    process = _FakeProcess(alive=True)
    conn = _PoolFakeConnection(process=process, die_on_send=True, poll_values=[False])
    pool = ProcessPool()
    pool._workers.append(_fake_worker(conn, process))
    with pytest.raises(ProcessExecutionError, match="without a result"):
        pool.run(request, timeout=None)

    # poll raises EOFError -> no result
    process = _FakeProcess(alive=True)
    conn = _PoolFakeConnection(process=process, poll_values=[EOFError()])
    pool = ProcessPool()
    pool._workers.append(_fake_worker(conn, process))
    with pytest.raises(ProcessExecutionError, match="without a result"):
        pool.run(request, timeout=None)

    # timeout kills the worker and raises StageTimeoutError
    process = _FakeProcess(alive=True)
    conn = _PoolFakeConnection(process=process, poll_values=[False, False, False])
    pool = ProcessPool()
    pool._workers.append(_fake_worker(conn, process))
    with pytest.raises(StageTimeoutError):
        pool.run(request, timeout=0.01)
    assert process.terminate_calls >= 1

    # status PAUSED signals cancel_event but lets the result through
    process = _FakeProcess(alive=True)
    cancel_event = _FakeCancelEvent()
    conn = _PoolFakeConnection(
        process=process,
        poll_values=[False, False, True],
    )
    conn.incoming = [ProcessResult(ok=True)]
    pool = ProcessPool()
    pool._workers.append(_fake_worker(conn, process, cancel_event))
    result = pool.run(
        request, timeout=None, status=lambda: RunStatus.PAUSED
    )
    assert result.ok is True
    assert cancel_event.set_calls == 1
    assert pool._workers[0].busy is False

    # status CANCELLED with zero grace kills immediately and raises RunInterrupted
    process = _FakeProcess(alive=True)
    cancel_event = _FakeCancelEvent()
    conn = _PoolFakeConnection(process=process, poll_values=[False])
    pool = ProcessPool(cancel_grace=0.0)
    pool._workers.append(_fake_worker(conn, process, cancel_event))
    with pytest.raises(RunInterrupted):
        pool.run(request, timeout=None, status=lambda: RunStatus.CANCELLED)
    assert cancel_event.set_calls == 1
    assert pool._workers == []

    # max_tasks_per_child drops the worker after the result
    process = _FakeProcess(alive=True)
    conn = _PoolFakeConnection(poll_values=[True])
    conn.incoming = [ProcessResult(ok=True)]
    pool = ProcessPool(max_tasks_per_child=1)
    pool._workers.append(_fake_worker(conn, process))
    result = pool.run(request, timeout=None)
    assert result.ok is True
    assert pool._workers == []
    assert process.terminate_calls >= 1

    # drop with terminate=False when the process is already dead
    dead = _FakeProcess(alive=False)
    conn = _PoolFakeConnection(poll_values=[True])
    conn.incoming = [ProcessResult(ok=True)]
    pool = ProcessPool(max_tasks_per_child=1)
    pool._workers.append(_fake_worker(conn, dead))
    assert pool.run(request, timeout=None).ok is True
    assert pool._workers == []

    # _drop_locked terminate=True forces kill if terminate does not stop it
    stubborn = _FakeProcess(alive=True, terminate_effect=False)
    pool = ProcessPool()
    pool._workers.append(_fake_worker(_PoolFakeConnection(), stubborn))
    with pool._cond:
        pool._drop_locked(pool._workers[0], terminate=True)
    assert stubborn.terminate_calls == 1
    assert stubborn.kill_calls == 1
    assert stubborn.alive is False


def test_process_pool_shutdown_paths() -> None:
    # wait=True: one worker terminates normally, one needs kill, one is dead
    alive_one = _FakeProcess(alive=True)
    conn_one = _FakeConnection()
    stubborn = _FakeProcess(alive=True, terminate_effect=False)
    conn_stubborn = _FakeConnection(send_error=OSError("gone"))
    dead = _FakeProcess(alive=False)
    conn_dead = _FakeConnection()
    pool = ProcessPool()
    pool._workers = [
        _fake_worker(conn_one, alive_one),  # type: ignore[arg-type]
        _fake_worker(conn_stubborn, stubborn),  # type: ignore[arg-type]
        _fake_worker(conn_dead, dead),  # type: ignore[arg-type]
    ]
    pool.shutdown(wait=True)
    assert pool._closed is True
    assert pool._workers == []
    assert alive_one.terminate_calls == 1
    assert stubborn.kill_calls == 1
    assert conn_one.closed and conn_dead.closed
    assert conn_one.sent == [None]

    # wait=False skips the initial join and leaves dead processes alone
    process = _FakeProcess(alive=False)
    conn = _FakeConnection()
    pool = ProcessPool()
    pool._workers = [_fake_worker(conn, process)]  # type: ignore[arg-type]
    pool.shutdown(wait=False)
    assert process.join_calls == []
    assert process.terminate_calls == 0
    assert conn.closed


def test_execute_request_without_scope_and_hook_pickle() -> None:
    import pickle

    import crawlflow.engine as engine_module

    stage = Stage(name="s", jobs=(Job(stage_fn, name="j"),))
    original = engine_module.Engine._execute_stage

    def skip_execute(self: Any, run_id: str, name: str, _prepared: bool = False) -> None:
        self._scopes.pop(run_id, None)

    engine_module.Engine._execute_stage = skip_execute  # type: ignore[method-assign]
    try:
        result = _execute_request(_request(stage))
    finally:
        engine_module.Engine._execute_stage = original  # type: ignore[method-assign]
    assert result.ok is True
    assert result.cleanup_failures == []
    assert result.stage is not None and result.stage.status is StageStatus.PENDING

    hooks = Hooks(on_start=_proc_hook_start, on_end=_proc_hook_end)
    restored = pickle.loads(pickle.dumps(hooks))
    assert restored._get("start") == (_proc_hook_start,)
    assert restored._get("end") == (_proc_hook_end,)


def test_process_pool_acquire_waits_for_free_worker() -> None:
    pool = ProcessPool(max_workers=1)
    process = _FakeProcess(alive=True)
    conn = _PoolFakeConnection(process=process, poll_values=[True])
    conn.incoming = [ProcessResult(ok=True)]
    worker = _fake_worker(conn, process)
    worker.busy = True
    pool._workers.append(worker)
    outcomes: list[Any] = []

    def runner() -> None:
        try:
            outcomes.append(pool.run(_pool_request(), timeout=None))
        except BaseException as error:  # noqa: BLE001
            outcomes.append(error)

    thread = threading.Thread(target=runner)
    thread.start()
    time.sleep(0.08)
    with pool._cond:
        worker.busy = False
        pool._cond.notify_all()
    thread.join(2.0)
    assert not thread.is_alive()
    assert len(outcomes) == 1 and outcomes[0].ok is True


def test_process_pool_drop_unknown_worker() -> None:
    pool = ProcessPool()
    stray = _fake_worker(_PoolFakeConnection(), _FakeProcess(alive=False))
    with pool._cond:
        pool._drop_locked(stray, terminate=False)
    assert pool._workers == []


def test_process_job_hooks_and_no_timeout_wait() -> None:
    hooked = Stage(
        name="p",
        jobs=(
            parallel(
                Job(
                    job_process_fn,
                    name="j",
                    hooks=Hooks(on_start=_job_hook_start, on_end=_job_hook_end),
                ),
                executor="process",
            ),
        ),
    )
    hooked_flow = Flow(name="hooked", entry=hooked)
    wait_stage = Stage(
        name="p",
        jobs=(parallel(Job(_job_wait_no_timeout, name="w"), executor="process"),),
    )
    wait_flow = Flow(name="nowait-timeout", entry=wait_stage)
    store = InMemoryStateStore()
    executor = Executor(max_workers=3, process_workers=2)
    app = App(
        store=store,
        flows=[hooked_flow, wait_flow],
        workers=2,
        poll_interval=0.02,
        executor=executor,
    )
    app.open()
    try:
        hooked_snap = hooked_flow.build(store=store, executor=executor).run(run_id="h1")
        assert hooked_snap.status.value == "succeeded", hooked_snap.error
        assert hooked_snap.state["job_hook_start"] is True
        assert hooked_snap.state["job_hook_end"] is True

        app.start(flow="nowait-timeout", run_id="w1")
        deadline = time.time() + 8
        while time.time() < deadline:
            snap = store.snapshot(run_id="w1")
            if snap and snap.status is RunStatus.WAITING:
                break
            time.sleep(0.02)
        waiting = store.snapshot(run_id="w1")
        assert waiting is not None and waiting.status is RunStatus.WAITING, waiting
        assert waiting.waits and waiting.waits[0].deadline is None
        app.control.signal_receipt(run_id="w1", name="job-go", payload="late")
        deadline = time.time() + 8
        while time.time() < deadline:
            snap = store.snapshot(run_id="w1")
            if snap and snap.status is RunStatus.SUCCEEDED:
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="w1")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state["job_answer"] == "late"
    finally:
        app.close()
        executor.shutdown()


def test_process_job_cancel_grace() -> None:
    stage = Stage(
        name="p",
        jobs=(parallel(Job(_job_sleep_forever, name="j"), executor="process"),),
    )
    flow = Flow(name="job-cancel", entry=stage)
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1, cancel_grace=0.2)
    app = App(
        store=store,
        flows=[flow],
        workers=1,
        poll_interval=0.02,
        executor=executor,
    )
    app.open()
    try:
        app.start(flow="job-cancel", run_id="r1")
        deadline = time.time() + 6
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.stages["p"].jobs["j"].status.value == "running":
                break
            time.sleep(0.02)
        time.sleep(0.15)
        app.control.cancel(run_id="r1")
        deadline = time.time() + 4
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.status is RunStatus.CANCELLED:
                break
            time.sleep(0.02)
        assert store.snapshot(run_id="r1").status is RunStatus.CANCELLED  # type: ignore[union-attr]
    finally:
        app.close()
        executor.shutdown()


def test_process_job_cancel_grace_kills_unresponsive_job() -> None:
    stage = Stage(
        name="p",
        jobs=(
            parallel(
                Job(_job_block_without_checkpoint, name="j"),
                executor="process",
            ),
        ),
    )
    flow = Flow(name="job-kill", entry=stage)
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1, cancel_grace=0.2)
    app = App(
        store=store,
        flows=[flow],
        workers=1,
        poll_interval=0.02,
        executor=executor,
    )
    app.open()
    try:
        app.start(flow="job-kill", run_id="r1")
        deadline = time.time() + 6
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.stages["p"].jobs["j"].status.value == "running":
                break
            time.sleep(0.02)
        time.sleep(0.15)
        app.control.cancel(run_id="r1")
        deadline = time.time() + 4
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap and snap.status is RunStatus.CANCELLED:
                break
            time.sleep(0.02)
        assert store.snapshot(run_id="r1").status is RunStatus.CANCELLED  # type: ignore[union-attr]
    finally:
        app.close()
        executor.shutdown()


def test_execute_request_handles_executor_construction_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import crawlflow.executor as executor_module

    def broken(**kwargs: Any) -> Any:
        raise RuntimeError("executor broken")

    stage = Stage(name="s", jobs=(Job(stage_fn, name="j"),))
    monkeypatch.setattr(executor_module, "Executor", broken)
    result = _execute_request(_request(stage))
    assert result.ok is False
    assert "executor broken" in (result.error_message or "")
