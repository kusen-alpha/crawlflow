from __future__ import annotations

from typing import Any

import pytest

from crawlflow import (
    Engine,
    Flow,
    InMemoryStateStore,
    Job,
    RetryPolicy,
    RunStatus,
    Stage,
    WaitRecord,
    parallel,
)
from crawlflow.engine import _Services, _StageAttempt
from crawlflow.errors import ProcessExecutionError, RunInterrupted
from crawlflow.log_context import log_context
from crawlflow.process_backend import ProcessRequest, ProcessResult
from crawlflow.state import JobSnapshot, StageStatus


def _thread_body(ctx: Any) -> None:
    ctx.state["done"] = True


def _process_body(ctx: Any) -> None:
    ctx.state["done"] = True


def _thread_flow(name: str = "f") -> Flow[Any]:
    return Flow(
        name=name,
        entry=Stage(name="s", jobs=(Job(_thread_body, name="j"),)),
    )


def _process_flow(name: str = "pf") -> Flow[Any]:
    return Flow(
        name=name,
        entry=Stage(
            name="p",
            jobs=(Job(_process_body, name="j"),),
        ),
        entry_executor="process",
    )


def _job_process_flow() -> Flow[Any]:
    return Flow(
        name="jf",
        entry=Stage(
            name="p",
            jobs=(parallel(Job(_process_body, name="j"), executor="process"),),
        ),
    )


def _job_retry_flow() -> Flow[Any]:
    def failing(ctx: Any) -> None:
        raise RuntimeError("nope")

    return Flow(
        name="retry",
        entry=Stage(
            name="s",
            jobs=(
                Job(
                    failing,
                    name="j",
                    retry=RetryPolicy(max_attempts=2, backoff=1.0),
                ),
            ),
        ),
    )


def test_advance_waiting_concurrent_status_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = InMemoryStateStore()
    engine = _thread_flow().build(store=store)
    try:
        engine.create(run_id="r1")
        snapshot = store.snapshot(run_id="r1")
        assert snapshot is not None
        snapshot.waits = [
            WaitRecord(stage="s", job="j", name="go", deadline=None, created_at=1.0)
        ]
        store.save_snapshot(snapshot=snapshot, expected_version=snapshot.version)
        engine._run_state("r1")

        def fake_commit(run_id: str, mutate: Any) -> Any:
            current = store.snapshot(run_id=run_id)
            assert current is not None
            current.status = RunStatus.PAUSED
            mutate(current)
            current.updated_at = engine._clock()
            current.version = store.save_snapshot(
                snapshot=current, expected_version=current.version
            )
            return current

        monkeypatch.setattr(engine, "_commit", fake_commit)
        engine._advance("r1")
        assert store.snapshot(run_id="r1").status is RunStatus.PAUSED  # type: ignore[union-attr]
    finally:
        engine.close()


def test_stage_process_acquire_denied_with_and_without_partial(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = InMemoryStateStore()
    engine = _process_flow().build(store=store)
    try:
        monkeypatch.setattr(engine, "_acquire", lambda *args, **kwargs: None)
        engine.create(run_id="r1")
        engine._execute_stage_process("r1", "p")
        first = store.snapshot(run_id="r1")
        assert first is not None
        assert first.stages["p"].status is StageStatus.PENDING

        engine.create(run_id="r2")
        snapshot = store.snapshot(run_id="r2")
        assert snapshot is not None
        snapshot.stages["p"].partial_state = {"kept": 1}
        store.save_snapshot(snapshot=snapshot, expected_version=snapshot.version)
        engine._execute_stage_process("r2", "p")
        second = store.snapshot(run_id="r2")
        assert second is not None
        assert second.stages["p"].status is StageStatus.PENDING
    finally:
        engine.close()


@pytest.mark.parametrize("partial", [None, {"kept": 1}])
def test_stage_process_run_interrupted_with_and_without_partial(
    monkeypatch: pytest.MonkeyPatch, partial: dict[str, Any] | None
) -> None:
    store = InMemoryStateStore()
    engine = _process_flow().build(store=store)
    try:
        engine.create(run_id="r1")
        snapshot = store.snapshot(run_id="r1")
        assert snapshot is not None
        snapshot.stages["p"].partial_state = partial
        store.save_snapshot(snapshot=snapshot, expected_version=snapshot.version)

        def interrupted(
            request: Any, *, timeout: Any, status: Any = None
        ) -> ProcessResult:
            raise RunInterrupted("paused")

        monkeypatch.setattr(engine._executor, "run_process", interrupted)
        engine._execute_stage_process("r1", "p")
        final = store.snapshot(run_id="r1")
        assert final is not None
        assert final.stages["p"].status is StageStatus.PENDING
    finally:
        engine.close()


def test_stage_process_result_not_ok_releases_permit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = InMemoryStateStore()
    engine = _process_flow().build(store=store)
    released: list[str] = []

    class _Permit:
        def release(self) -> None:
            released.append("released")

    try:
        monkeypatch.setattr(
            engine, "_acquire", lambda *args, **kwargs: [_Permit()]
        )

        def failed(
            request: Any, *, timeout: Any, status: Any = None
        ) -> ProcessResult:
            return ProcessResult(ok=False, error_message="child broke")

        monkeypatch.setattr(engine._executor, "run_process", failed)
        snap = engine.run(run_id="r1")
        assert snap.status is RunStatus.FAILED
        assert "ProcessExecutionError: child broke" in (snap.error or "")
        assert released == ["released"]
    finally:
        engine.close()


def test_fail_process_stage_uses_partial_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = InMemoryStateStore()
    engine = _process_flow().build(store=store)
    try:
        engine.create(run_id="r1")
        snapshot = store.snapshot(run_id="r1")
        assert snapshot is not None
        snapshot.stages["p"].partial_state = {"kept": 1}
        store.save_snapshot(snapshot=snapshot, expected_version=snapshot.version)

        def died(
            request: Any, *, timeout: Any, status: Any = None
        ) -> ProcessResult:
            raise ProcessExecutionError("worker died")

        monkeypatch.setattr(engine._executor, "run_process", died)
        snap = engine.resume(run_id="r1")
        assert snap.status is RunStatus.FAILED
        assert "worker died" in (snap.error or "")
    finally:
        engine.close()


def test_apply_process_stage_result_without_stage() -> None:
    store = InMemoryStateStore()
    engine = _process_flow().build(store=store)
    try:
        engine.create(run_id="r1")
        snapshot = store.snapshot(run_id="r1")
        assert snapshot is not None
        stage = engine._flow.stage("p")
        request = ProcessRequest(
            kind="stage",
            flow_name=snapshot.flow_name,
            run_id="r1",
            stage=stage,
            stage_snapshot=snapshot.stages["p"],
            state={},
            waits=[],
            signals=[],
        )
        engine._apply_process_stage_result(
            "r1", "p", request, ProcessResult(ok=True, stage=None)
        )
        final = store.snapshot(run_id="r1")
        assert final is not None
        assert final.stages["p"].status is StageStatus.PENDING
    finally:
        engine.close()


def test_process_job_result_not_ok_and_missing_stage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = InMemoryStateStore()
    engine = _job_process_flow().build(store=store)
    try:
        class _FakePool:
            def __init__(self, result: ProcessResult) -> None:
                self._result = result

            def run(self, request: Any, *, timeout: Any, status: Any = None) -> ProcessResult:
                return self._result

            def shutdown(self, *, wait: bool = True) -> None:
                return None

        monkeypatch.setattr(
            engine._executor,
            "new_process_pool",
            lambda max_workers: _FakePool(
                ProcessResult(ok=False, error_message="child failure")
            ),
        )
        snap = engine.run(run_id="r1")
        assert snap.status is RunStatus.FAILED
        assert "ProcessExecutionError: child failure" in (snap.error or "")

        monkeypatch.setattr(
            engine._executor,
            "new_process_pool",
            lambda max_workers: _FakePool(ProcessResult(ok=True, stage=None)),
        )
        snap2 = engine.run(run_id="r2")
        assert snap2.status is RunStatus.FAILED
        assert "job failed" in (snap2.error or "")
    finally:
        engine.close()


def test_job_deferral_keeps_existing_earlier_due() -> None:
    store = InMemoryStateStore()
    engine = _job_retry_flow().build(store=store)
    try:
        engine._defer_enabled = True
        engine.create(run_id="r1")
        stage = engine._flow.stage("s")
        job = next(iter(stage.iter_jobs()))
        state = _StageAttempt(
            stage=stage,
            working={},
            jobs={job.name: JobSnapshot(name=job.name, status=StageStatus.PENDING)},
        )
        state.deferred_at = 1.0
        services = _Services(
            engine, "r1", stage, engine._scope_for("r1"), state
        )
        with log_context():
            engine._run_job_inner(
                run_id="r1",
                state=state,
                job=job,
                services=services,
                runtime={},
                attempt=1,
            )
        assert state.deferred_at == 1.0
        summary = state.jobs[job.name]
        assert summary.status is StageStatus.PENDING
        assert summary.retry_attempt == 1
        assert summary.retry_at is not None and summary.retry_at > 1.0
    finally:
        engine.close()


def test_engine_created_with_owned_executor_closes() -> None:
    store = InMemoryStateStore()
    engine = Engine(flow=_thread_flow(), store=store)
    snapshot = engine.run(run_id="r1")
    assert snapshot.status is RunStatus.SUCCEEDED
    engine.close()
