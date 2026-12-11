"""Lifecycle hooks (Flow / Stage / Job) and class-body job binding."""

from __future__ import annotations

import asyncio
import threading
import time
from typing import Any

import pytest
from helpers import chain, wait_until

import crawlflow.engine as engine_module
from crawlflow import (
    App,
    Context,
    CrawlflowError,
    Flow,
    FlowConfigError,
    Hooks,
    InMemoryStateStore,
    Job,
    RetryPolicy,
    RunInterrupted,
    RunStatus,
    Stage,
    StageStatus,
    job,
    stage,
)
from crawlflow.stage import _is_owner_method


def _noop(ctx: Context[Any]) -> None:
    return None


def run_flow(flow: Flow[Any], store: Any = None) -> tuple[Any, Any]:
    store = store if store is not None else InMemoryStateStore()
    engine = flow.build(store=store, run_lease=None)
    try:
        return engine.run(run_id="r1"), store
    finally:
        engine.close()


# ------------------------------------------------------------------ Hooks API


def test_hooks_registration_freeze_and_copy() -> None:
    hooks: Hooks[Any] = Hooks()

    @hooks.on_start
    def start(payload: Any) -> None:
        return None

    @hooks.on_end
    def end(payload: Any) -> None:
        return None

    def failed(payload: Any, error: BaseException) -> None:
        return None

    hooks.on_error(failed)

    assert hooks._get("start") is start
    assert hooks._get("end") is end
    assert hooks._get("error") is failed
    with pytest.raises(FlowConfigError):
        hooks.on_start(lambda payload: None)
    with pytest.raises(FlowConfigError):
        hooks.on_end(None)  # type: ignore[arg-type]

    hooks.strict = True
    assert hooks.strict is True
    hooks.freeze()
    with pytest.raises(FlowConfigError):
        hooks.on_start(lambda payload: None)
    with pytest.raises(FlowConfigError):
        hooks.strict = False

    partial = Hooks(on_start=start)
    partial.freeze()
    clone = partial.copy()
    assert clone.strict is False
    clone.on_end(end)

    frozen_clone = hooks.copy()
    assert frozen_clone.strict is True


def test_hooks_constructor_fields() -> None:
    calls: list[str] = []

    def start(payload: Any) -> None:
        calls.append("start")

    def end(payload: Any) -> None:
        calls.append("end")

    def failed(payload: Any, error: BaseException) -> None:
        calls.append("error")

    hooks = Hooks(on_start=start, on_end=end, on_error=failed)
    hooks._get("start")(None)
    hooks._get("end")(None)
    hooks._get("error")(None, RuntimeError("x"))
    assert calls == ["start", "end", "error"]


def test_flow_freezes_stage_jobs_and_hooks() -> None:
    stage_obj = Stage(name="s", jobs=(Job(_noop, name="j"),))
    job_obj = stage_obj.jobs[0]
    flow = chain("f", stage_obj)

    with pytest.raises(FlowConfigError):
        stage_obj.name = "other"
    with pytest.raises(FlowConfigError):
        stage_obj.hooks.on_start(lambda ctx: None)
    with pytest.raises(FlowConfigError):
        job_obj.hooks.on_start(lambda ctx: None)
    with pytest.raises(FlowConfigError):
        flow.hooks.on_end(lambda snapshot: None)

    stage_obj.freeze()
    chain("second", stage_obj)


# ------------------------------------------------------------- class binding


class _BoundStage(Stage):
    name = "bound"
    hooks = Hooks()
    job_hooks = Hooks()

    @hooks.on_start
    def before(self, ctx: Context[Any]) -> None:
        self.events.append(("stage.start", ctx.attempt, ctx.job, ctx.job_attempt))

    @hooks.on_end
    def after(self, ctx: Context[Any]) -> None:
        self.events.append(("stage.end", ctx.attempt))

    @job_hooks.on_start
    def job_before(self, ctx: Context[Any]) -> None:
        self.events.append(("job.start", ctx.job, ctx.job_attempt))

    @job_hooks.on_end
    def job_after(self, ctx: Context[Any]) -> None:
        self.events.append(("job.end", ctx.job, ctx.job_attempt))

    @job(name="tag", hooks=job_hooks)
    def tag(self, ctx: Context[Any]) -> None:
        self.events.append(("run", self.tag_name))
        ctx.state["tag"] = self.tag_name

    jobs = (tag,)

    def __init__(self, tag_name: str) -> None:
        super().__init__()
        self.tag_name = tag_name
        self.events: list[tuple[Any, ...]] = []


def test_class_body_jobs_bind_the_stage_instance() -> None:
    first = _BoundStage("a")
    second = _BoundStage("b")

    snapshot, _ = run_flow(chain("one", first))
    other, _ = run_flow(chain("two", second))

    assert snapshot.state == {"tag": "a"}
    assert other.state == {"tag": "b"}
    assert first.events == [
        ("stage.start", 1, None, 0),
        ("job.start", "tag", 1),
        ("run", "a"),
        ("job.end", "tag", 1),
        ("stage.end", 1),
    ]
    assert ("run", "b") in second.events


class _BaseStage(Stage):
    name = "base"

    @job(name="who")
    def who(self, ctx: Context[Any]) -> None:
        ctx.state["who"] = type(self).__name__

    jobs = (who,)


class _ChildStage(_BaseStage):
    pass


def test_inherited_jobs_bind_the_subclass_instance() -> None:
    snapshot, _ = run_flow(chain("f", _ChildStage()))
    assert snapshot.state == {"who": "_ChildStage"}


def _free_job(ctx: Context[Any]) -> None:
    ctx.state["free"] = True


class _StaticStage(Stage):
    name = "static"

    @job(name="plain")
    @staticmethod
    def plain(ctx: Context[Any]) -> None:
        ctx.state["plain"] = True

    @job(name="async")
    @staticmethod
    async def async_job(ctx: Context[Any]) -> None:
        await asyncio.sleep(0)
        ctx.state["async"] = True

    jobs = (plain, async_job)


def test_module_static_and_async_jobs_are_not_bound() -> None:
    job_obj = Job(_free_job, name="free")
    flow = chain("f", Stage(name="free", jobs=(job_obj,)), _StaticStage())
    assert flow.stages[0].jobs[0] is job_obj
    static_jobs = flow.stages[1].jobs
    assert static_jobs[1].is_async is True
    assert static_jobs[0].is_async is False

    snapshot, _ = run_flow(flow)
    assert snapshot.state == {"free": True, "plain": True, "async": True}


def test_classmethod_jobs_are_rejected() -> None:
    with pytest.raises(FlowConfigError):
        Job(classmethod(_free_job))  # type: ignore[arg-type]

    with pytest.raises(FlowConfigError):

        class _Bad(Stage):
            @job(name="x")
            @classmethod
            def x(cls, ctx: Context[Any]) -> None:
                return None


# ---------------------------------------------------------------- validation


def _needs_two(ctx: Context[Any], extra: int) -> None:
    return None


def test_job_signature_must_accept_one_context_argument() -> None:
    with pytest.raises(FlowConfigError):
        chain("f", Stage(name="s", jobs=(Job(_needs_two, name="j"),)))


def test_hook_signatures_are_validated() -> None:
    bad_start = Hooks(on_start=lambda payload, extra: None)  # type: ignore[arg-type]
    with pytest.raises(FlowConfigError):
        chain("f", Stage(name="s", jobs=(Job(_noop, name="j"),), hooks=bad_start))

    with pytest.raises(FlowConfigError):
        Flow(  # type: ignore[arg-type]
            name="f", entry=("_noop",), stages=[_noop], hooks=Hooks(on_error=lambda payload: None)
        )

    with pytest.raises(FlowConfigError):
        Flow(name="f", entry=("_noop",), stages=[_noop], hooks=object())  # type: ignore[arg-type]
    with pytest.raises(FlowConfigError):
        Stage(name="s", jobs=(Job(_noop, name="j"),), hooks=object())  # type: ignore[arg-type]


def test_stage_hooks_field_must_be_hooks_instance() -> None:
    stage_obj = Stage(name="s", jobs=(Job(_noop, name="j"),))
    stage_obj.hooks = object()  # type: ignore[assignment]
    with pytest.raises(FlowConfigError):
        chain("f", stage_obj)


def test_job_hooks_field_must_be_hooks_instance() -> None:
    job_obj = Job(_noop, name="j")
    job_obj.hooks = object()  # type: ignore[assignment]
    with pytest.raises(FlowConfigError):
        chain("f", Stage(name="s", jobs=(job_obj,)))


def test_builtin_without_signature_skips_callable_validation() -> None:
    chain("f", Stage(name="s", jobs=(Job(iter, name="j"),)))  # type: ignore[arg-type]


def test_invalid_job_plan_entry_is_not_bound() -> None:
    stage_obj = Stage(name="s", jobs=("not a job",))  # type: ignore[arg-type]
    with pytest.raises(FlowConfigError):
        chain("f", stage_obj)


def test_owner_method_detection_rejects_free_functions() -> None:
    class Owner:
        pass

    def free(self: Any, ctx: Context[Any]) -> None:
        return None

    assert _is_owner_method(Owner, free) is False


def test_freeze_tolerates_a_stage_whose_hooks_were_cleared() -> None:
    stage_obj = Stage(name="s")
    stage_obj.hooks = None
    stage_obj.freeze()
    with pytest.raises(FlowConfigError):
        stage_obj.name = "other"


def test_decorators_forward_hooks() -> None:
    events: list[str] = []
    hooks = Hooks()

    @hooks.on_start
    def before(ctx: Context[Any]) -> None:
        events.append("start")

    @stage(name="decorated", hooks=hooks)
    def decorated(ctx: Context[Any]) -> None:
        ctx.state["done"] = True

    snapshot, _ = run_flow(chain("f", decorated))
    assert snapshot.state == {"done": True}
    assert events == ["start"]


# ------------------------------------------------------------- job callbacks


def test_job_hooks_fire_for_every_attempt() -> None:
    events: list[tuple[Any, ...]] = []
    hooks = Hooks()

    @hooks.on_start
    def before(ctx: Context[Any]) -> None:
        events.append(("start", ctx.job, ctx.job_attempt))

    @hooks.on_end
    def after(ctx: Context[Any]) -> None:
        events.append(("end", ctx.job, ctx.job_attempt))

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        events.append(("error", ctx.job, ctx.job_attempt, type(error).__name__))

    attempts = {"n": 0}

    def flaky(ctx: Context[Any]) -> None:
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise ValueError("not yet")
        ctx.state["done"] = True

    stage_obj = Stage(
        name="s",
        jobs=(Job(flaky, name="flaky", retry=RetryPolicy(max_attempts=3), hooks=hooks),),
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.state == {"done": True}
    assert snapshot.stages["s"].jobs["flaky"].attempts == 3
    assert events == [
        ("start", "flaky", 1),
        ("error", "flaky", 1, "ValueError"),
        ("start", "flaky", 2),
        ("error", "flaky", 2, "ValueError"),
        ("start", "flaky", 3),
        ("end", "flaky", 3),
    ]


def test_optional_job_failure_is_reported_and_stage_continues() -> None:
    events: list[tuple[Any, ...]] = []
    hooks = Hooks()

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        events.append((ctx.job, ctx.job_attempt, type(error).__name__))

    def bad(ctx: Context[Any]) -> None:
        raise RuntimeError("bad")

    def good(ctx: Context[Any]) -> None:
        ctx.state["good"] = True

    stage_obj = Stage(
        name="s",
        jobs=(
            Job(bad, name="bad", required=False, hooks=hooks),
            Job(good, name="good"),
        ),
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["s"].jobs["bad"].status is StageStatus.FAILED
    assert snapshot.stages["s"].jobs["good"].status is StageStatus.SUCCEEDED
    assert events == [("bad", 1, "RuntimeError")]


# ----------------------------------------------------------- stage callbacks


def test_stage_hooks_fire_per_attempt() -> None:
    events: list[tuple[Any, ...]] = []
    hooks = Hooks()

    @hooks.on_start
    def before(ctx: Context[Any]) -> None:
        events.append(("start", ctx.attempt, ctx.job, ctx.job_attempt))

    @hooks.on_end
    def after(ctx: Context[Any]) -> None:
        events.append(("end", ctx.attempt))

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        events.append(("error", ctx.attempt, type(error).__name__))

    attempts = {"n": 0}

    def flaky(ctx: Context[Any]) -> None:
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("once")
        ctx.state["ok"] = True

    stage_obj = Stage(
        name="s",
        jobs=(Job(flaky, name="j"),),
        retry=RetryPolicy(max_attempts=2),
        hooks=hooks,
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.state == {"ok": True}
    assert events == [
        ("start", 1, None, 0),
        ("error", 1, "RuntimeError"),
        ("start", 2, None, 0),
        ("end", 2),
    ]


def test_skipped_stage_triggers_error_hook_with_original_error() -> None:
    events: list[tuple[str, str, int]] = []
    hooks = Hooks()

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        events.append((ctx.stage, type(error).__name__, ctx.attempt))

    def boom(ctx: Context[Any]) -> None:
        raise RuntimeError("skip me")

    stage_obj = Stage(
        name="s",
        jobs=(Job(boom, name="j"),),
        on_error="skip",
        hooks=hooks,
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["s"].status is StageStatus.SKIPPED
    assert events == [("s", "RuntimeError", 1)]


def test_unknown_branch_target_triggers_stage_error_hook() -> None:
    errors: list[str] = []
    hooks = Hooks()

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        errors.append(type(error).__name__)

    def branch(ctx: Context[Any]) -> str:
        return "missing"

    stage_obj = Stage(name="s", jobs=(Job(branch, name="j"),), hooks=hooks)
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.FAILED
    assert errors == ["ContractError"]


# ---------------------------------------------------------------- live input


def test_hooks_receive_the_live_context_and_runtime() -> None:
    seen: dict[str, Any] = {}
    box = object()
    hooks = Hooks()

    @hooks.on_start
    def before(ctx: Context[Any]) -> None:
        seen["runtime"] = ctx.runtime
        seen["state"] = ctx.state
        assert ctx.acquire("box", lambda: box) is box
        ctx.state["from_start"] = True

    @hooks.on_end
    def after(ctx: Context[Any]) -> None:
        seen["end_state"] = ctx.state
        ctx.state["late"] = True

    def work(ctx: Context[Any]) -> None:
        seen["same_runtime"] = ctx.runtime is seen["runtime"]
        seen["same_state"] = ctx.state is seen["state"]
        seen["same_box"] = ctx.acquire("box", lambda: box) is box
        ctx.state["from_job"] = True

    stage_obj = Stage(name="s", jobs=(Job(work, name="j", hooks=hooks),))
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert seen["same_runtime"] is True
    assert seen["same_state"] is True
    assert seen["same_box"] is True
    assert seen["end_state"] is seen["state"]
    assert snapshot.state == {"from_start": True, "from_job": True}


# ------------------------------------------------------------- hook failures


def test_hook_exceptions_are_isolated_by_default() -> None:
    attempts = {"n": 0}

    def broken_start(ctx: Context[Any]) -> None:
        raise RuntimeError("hook start")

    def broken_end(ctx: Context[Any]) -> None:
        raise RuntimeError("hook end")

    def broken_error(ctx: Context[Any], error: BaseException) -> None:
        raise RuntimeError("hook error")

    job_hooks = Hooks(
        on_start=broken_start,
        on_end=broken_end,
        on_error=broken_error,
    )
    stage_hooks = Hooks(on_start=broken_start, on_end=broken_end, on_error=broken_error)
    flow_hooks = Hooks(on_start=broken_start, on_end=broken_end, on_error=broken_error)

    def flaky(ctx: Context[Any]) -> None:
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise ValueError("job failed")
        ctx.state["ok"] = True

    stage_obj = Stage(
        name="s",
        jobs=(Job(flaky, name="j", retry=RetryPolicy(max_attempts=2), hooks=job_hooks),),
        hooks=stage_hooks,
    )
    snapshot, _ = run_flow(
        Flow(name="f", entry=("s",), stages=[stage_obj], hooks=flow_hooks)
    )

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"ok": True}


def test_strict_job_start_failure_fails_the_job_without_error_hook() -> None:
    job_errors: list[str] = []
    stage_errors: list[str] = []
    job_hooks = Hooks(strict=True)
    stage_hooks = Hooks()

    @job_hooks.on_start
    def broken(ctx: Context[Any]) -> None:
        raise RuntimeError("hook boom")

    @job_hooks.on_error
    def job_failed(ctx: Context[Any], error: BaseException) -> None:
        job_errors.append(type(error).__name__)

    @stage_hooks.on_error
    def stage_failed(ctx: Context[Any], error: BaseException) -> None:
        stage_errors.append(type(error).__name__)

    stage_obj = Stage(
        name="s",
        jobs=(Job(_noop, name="j", hooks=job_hooks),),
        hooks=stage_hooks,
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.FAILED
    assert snapshot.stages["s"].jobs["j"].attempts == 1
    assert job_errors == []
    assert stage_errors == ["RuntimeError"]
    assert "hook boom" in (snapshot.stages["s"].error or "")


def test_strict_start_hook_failure_is_retried_without_error_hook() -> None:
    job_errors: list[str] = []
    job_hooks = Hooks(strict=True)

    @job_hooks.on_start
    def broken(ctx: Context[Any]) -> None:
        raise RuntimeError("hook boom")

    @job_hooks.on_error
    def job_failed(ctx: Context[Any], error: BaseException) -> None:
        job_errors.append(type(error).__name__)

    stage_obj = Stage(
        name="s",
        jobs=(
            Job(
                _noop,
                name="j",
                retry=RetryPolicy(max_attempts=2),
                hooks=job_hooks,
            ),
        ),
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.FAILED
    assert snapshot.stages["s"].jobs["j"].attempts == 2
    assert job_errors == []


def test_strict_start_hook_raising_run_interrupted_skips_error_hook() -> None:
    started = threading.Event()
    release = threading.Event()
    job_errors: list[str] = []
    attempts = {"n": 0}
    control = {"interrupt": False}
    job_hooks = Hooks(strict=True)

    @job_hooks.on_start
    def maybe_interrupt(ctx: Context[Any]) -> None:
        if control["interrupt"]:
            raise RunInterrupted("hook interrupted")

    @job_hooks.on_error
    def job_failed(ctx: Context[Any], error: BaseException) -> None:
        job_errors.append(type(error).__name__)

    def work(ctx: Context[Any]) -> None:
        attempts["n"] += 1
        if attempts["n"] == 1:
            started.set()
            assert release.wait(5.0)
            raise ValueError("retry me")

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(
                    Job(
                        work,
                        name="j",
                        retry=RetryPolicy(max_attempts=2),
                        hooks=job_hooks,
                    ),
                ),
            ),
        ],
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=1)
    app.open()
    try:
        app.start(flow="f", run_id="r1")
        assert started.wait(5.0)
        app.control.pause(run_id="r1")
        control["interrupt"] = True
        release.set()
        assert wait_until(
            lambda: store.snapshot(run_id="r1").stages["s"].status
            is StageStatus.PENDING
        )
    finally:
        app.close()

    assert job_errors == ["ValueError"]


def test_strict_stage_start_failure_suppresses_error_hook_on_every_attempt() -> None:
    errors: list[str] = []
    stage_hooks = Hooks(strict=True)

    @stage_hooks.on_start
    def broken(ctx: Context[Any]) -> None:
        raise RuntimeError("stage hook")

    @stage_hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        errors.append(type(error).__name__)

    stage_obj = Stage(
        name="s",
        jobs=(Job(_noop, name="j"),),
        retry=RetryPolicy(max_attempts=2),
        hooks=stage_hooks,
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.FAILED
    assert snapshot.stages["s"].attempts == 2
    assert snapshot.stages["s"].jobs["j"].attempts == 0
    assert errors == []


def test_strict_stage_end_failure_crashes_the_stage_task() -> None:
    stage_hooks = Hooks(strict=True)

    @stage_hooks.on_end
    def broken(ctx: Context[Any]) -> None:
        raise RuntimeError("end hook")

    stage_obj = Stage(name="s", jobs=(Job(_noop, name="j"),), hooks=stage_hooks)
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.FAILED
    assert "internal error" in (snapshot.stages["s"].error or "")


def test_strict_flow_start_failure_reaches_the_caller() -> None:
    hooks = Hooks(strict=True)

    @hooks.on_start
    def broken(snapshot: Any) -> None:
        raise RuntimeError("flow hook")

    flow = Flow(name="f", entry=("_noop",), stages=[_noop], hooks=hooks)
    store = InMemoryStateStore()
    engine = flow.build(store=store, run_lease=None)
    try:
        with pytest.raises(RuntimeError, match="flow hook"):
            engine.run(run_id="r1")
    finally:
        engine.close()


def test_strict_flow_end_failure_reaches_the_caller_after_commit() -> None:
    hooks = Hooks(strict=True)

    @hooks.on_end
    def broken(snapshot: Any) -> None:
        raise RuntimeError("flow end")

    flow = Flow(name="f", entry=("_noop",), stages=[_noop], hooks=hooks)
    store = InMemoryStateStore()
    engine = flow.build(store=store, run_lease=None)
    try:
        with pytest.raises(RuntimeError, match="flow end"):
            engine.run(run_id="r1")
    finally:
        engine.close()
    assert store.snapshot(run_id="r1").status is RunStatus.SUCCEEDED


def test_strict_flow_error_hook_failure_reaches_the_caller_after_commit() -> None:
    hooks = Hooks(strict=True)

    @hooks.on_error
    def broken(snapshot: Any, error: str) -> None:
        raise RuntimeError("flow error")

    def boom(ctx: Context[Any]) -> None:
        raise ValueError("job boom")

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[Stage(name="s", jobs=(Job(boom, name="j"),))],
        hooks=hooks,
    )
    store = InMemoryStateStore()
    engine = flow.build(store=store, run_lease=None)
    try:
        with pytest.raises(RuntimeError, match="flow error"):
            engine.run(run_id="r1")
    finally:
        engine.close()
    assert store.snapshot(run_id="r1").status is RunStatus.FAILED


def test_run_hook_without_hooks_is_a_noop() -> None:
    flow = chain("f", _noop)
    engine = flow.build(store=InMemoryStateStore(), run_lease=None)
    try:
        engine._run_hook(None, "start", "label")
    finally:
        engine.close()


def test_fail_hook_falls_back_to_a_crawlflow_error() -> None:
    seen: list[BaseException] = []
    hooks = Hooks()

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        seen.append(error)

    stage_obj = Stage(name="s", jobs=(Job(_noop, name="j"),), hooks=hooks)
    flow = chain("f", stage_obj)
    engine = flow.build(store=InMemoryStateStore(), run_lease=None)
    try:
        engine.create(run_id="r1")
        engine._fail("r1", stage_obj, "boom", attempt=1)
        assert seen == []
        attempt = engine_module._StageAttempt(
            stage=stage_obj, working={}, jobs={}, resumable=True
        )
        engine._fail("r1", stage_obj, "boom", attempt=1, attempt_state=attempt)
        assert len(seen) == 1
        assert isinstance(seen[0], CrawlflowError)
        assert str(seen[0]) == "boom"
    finally:
        engine.close()


# ------------------------------------------------------------------- async


def test_async_hooks_run() -> None:
    events: list[tuple[str, str]] = []
    hooks = Hooks()

    @hooks.on_start
    async def before(ctx: Context[Any]) -> None:
        await asyncio.sleep(0)
        events.append(("start", ctx.job or ""))

    @hooks.on_end
    async def after(ctx: Context[Any]) -> None:
        await asyncio.sleep(0)
        events.append(("end", ctx.job or ""))

    def work(ctx: Context[Any]) -> None:
        ctx.state["done"] = True

    stage_obj = Stage(name="s", jobs=(Job(work, name="j", hooks=hooks),))
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.state == {"done": True}
    assert events == [("start", "j"), ("end", "j")]


def test_async_hook_failure_is_isolated() -> None:
    hooks = Hooks()

    @hooks.on_end
    async def broken(ctx: Context[Any]) -> None:
        await asyncio.sleep(0)
        raise RuntimeError("async hook")

    stage_obj = Stage(name="s", jobs=(Job(_noop, name="j", hooks=hooks),))
    snapshot, _ = run_flow(chain("f", stage_obj))
    assert snapshot.status is RunStatus.SUCCEEDED


# ------------------------------------------------------------- flow terminal


def test_flow_failure_hook_receives_snapshot_and_error_string() -> None:
    events: list[tuple[str, str]] = []
    hooks = Hooks()

    @hooks.on_start
    def before(snapshot: Any) -> None:
        events.append(("start", snapshot.status.value))

    @hooks.on_error
    def failed(snapshot: Any, error: str) -> None:
        events.append(("error", snapshot.status.value))
        assert isinstance(error, str)

    def boom(ctx: Context[Any]) -> None:
        raise RuntimeError("boom")

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[Stage(name="s", jobs=(Job(boom, name="j"),))],
        hooks=hooks,
    )
    snapshot, _ = run_flow(flow)

    assert snapshot.status is RunStatus.FAILED
    assert events == [("start", "running"), ("error", "failed")]
    assert "boom" in (snapshot.error or "")


def test_pause_resume_and_cancel_flow_hooks() -> None:
    started = threading.Event()
    release = {"go": False}
    events: list[tuple[Any, ...]] = []
    hooks = Hooks()

    @hooks.on_start
    def before(snapshot: Any) -> None:
        events.append(("flow.start", snapshot.status.value))

    @hooks.on_end
    def after(snapshot: Any) -> None:
        events.append(("flow.end", snapshot.status.value))

    @hooks.on_error
    def failed(snapshot: Any, error: str) -> None:
        events.append(("flow.error", snapshot.status.value))

    def loop(ctx: Context[Any]) -> None:
        started.set()
        while not release["go"]:
            ctx.checkpoint()
            time.sleep(0.01)
        ctx.state["done"] = True

    pause_flow = Flow(
        name="pause",
        entry=("s",),
        stages=[Stage(name="s", jobs=(Job(loop, name="j"),))],
        hooks=hooks,
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[pause_flow], workers=2)
    app.open()
    try:
        app.start(flow="pause", run_id="r1")
        assert started.wait(5.0)
        app.control.pause(run_id="r1")
        assert wait_until(
            lambda: store.snapshot(run_id="r1").status is RunStatus.PAUSED
        )
        assert events == [("flow.start", "running")]

        release["go"] = True
        app.resume(run_id="r1")
        assert wait_until(
            lambda: store.snapshot(run_id="r1").status is RunStatus.SUCCEEDED
        )
    finally:
        app.close()

    assert [event for event in events if event[0] == "flow.start"] == [
        ("flow.start", "running"),
        ("flow.start", "running"),
    ]
    assert [event for event in events if event[0] == "flow.end"] == [
        ("flow.end", "succeeded")
    ]

    # A cancelled run closes its drive session with the cancelled snapshot.
    started.clear()
    release["go"] = False
    events.clear()
    cancel_flow = Flow(
        name="cancel",
        entry=("s",),
        stages=[Stage(name="s", jobs=(Job(loop, name="j"),))],
        hooks=hooks,
    )
    cancel_store = InMemoryStateStore()
    cancel_app = App(store=cancel_store, flows=[cancel_flow], workers=2)
    cancel_app.open()
    try:
        cancel_app.start(flow="cancel", run_id="r2")
        assert started.wait(5.0)
        cancel_app.control.cancel(run_id="r2")
        assert wait_until(lambda: any(event[0] == "flow.end" for event in events))
    finally:
        cancel_app.close()

    assert ("flow.end", "cancelled") in events
