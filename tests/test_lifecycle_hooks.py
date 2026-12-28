"""Lifecycle hooks (Flow / Stage / Job) and class-body job binding."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from typing import Any

import pytest
from helpers import chain, link, stage, wait_until

import crawlflow.engine as engine_module
from crawlflow import (
    App,
    Context,
    CrawlflowError,
    EventType,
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


def event_types(store: Any, run_id: str = "r1") -> list[EventType]:
    return [event.type for event in store.events(run_id=run_id)]


# ------------------------------------------------------------------ Hooks API


def test_hooks_multi_listener_registration_order_and_copy() -> None:
    hooks: Hooks[Any] = Hooks()
    calls: list[str] = []

    @hooks.on_start
    def start_one(payload: Any) -> None:
        calls.append("start_one")

    @hooks.on_start
    def start_two(payload: Any) -> None:
        calls.append("start_two")

    @hooks.on_end
    def end(payload: Any) -> None:
        calls.append("end")

    def failed(payload: Any, error: BaseException) -> None:
        calls.append("error")

    hooks.on_error(failed)

    assert hooks._get("start") == (start_one, start_two)
    assert hooks._get("end") == (end,)
    assert hooks._get("error") == (failed,)
    for fn in hooks._get("start"):
        fn(None)
    assert calls == ["start_one", "start_two"]

    with pytest.raises(FlowConfigError):
        hooks.on_start(start_one)
    with pytest.raises(FlowConfigError):
        hooks.on_end(None)  # type: ignore[arg-type]

    clone = hooks.copy()
    clone.on_end(lambda payload: calls.append("clone_end"))
    assert len(hooks._get("end")) == 1
    assert len(clone._get("end")) == 2
    clone.clear("start")
    assert hooks._get("start") == (start_one, start_two)
    assert clone._get("start") == ()


def test_hooks_constructor_accepts_callable_or_sequence() -> None:
    calls: list[str] = [][:]

    def first(payload: Any) -> None:
        calls.append("first")

    def second(payload: Any) -> None:
        calls.append("second")

    def failed_one(payload: Any, error: BaseException) -> None:
        calls.append("error1")

    def failed_two(payload: Any, error: BaseException) -> None:
        calls.append("error2")

    hooks = Hooks(
        on_start=first,
        on_end=[first, second],
        on_error=(failed_one, failed_two),
    )
    for fn in hooks._get("start"):
        fn(None)
    for fn in hooks._get("end"):
        fn(None)
    for fn in hooks._get("error"):
        fn(None, RuntimeError("x"))
    assert calls == ["first", "first", "second", "error1", "error2"]

    with pytest.raises(FlowConfigError):
        Hooks(on_start=[first, first])
    with pytest.raises(FlowConfigError):
        Hooks(on_end=["not callable"])  # type: ignore[list-item]
    with pytest.raises(FlowConfigError):
        Hooks(on_error=object())  # type: ignore[arg-type]


def test_hooks_remove_and_clear() -> None:
    calls: list[str] = []

    def one(payload: Any) -> None:
        calls.append("one")

    def two(payload: Any) -> None:
        calls.append("two")

    hooks = Hooks(on_start=[one, two])
    hooks.remove("start", one)
    assert hooks._get("start") == (two,)
    hooks.remove("start", one)
    assert hooks._get("start") == (two,)
    hooks.clear("start")
    assert hooks._get("start") == ()
    with pytest.raises(FlowConfigError):
        hooks.remove("bogus", one)
    with pytest.raises(FlowConfigError):
        hooks.clear("bogus")


def test_runtime_registration_takes_effect_on_next_trigger_only() -> None:
    calls: list[tuple[str, int]] = []
    added = {"flag": False}
    attempts = {"n": 0}

    def flaky(ctx: Context[Any]) -> None:
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("retry")

    stage_obj = Stage(
        name="s",
        jobs=(
            Job(
                flaky,
                name="j",
                retry=RetryPolicy(max_attempts=2),
            ),
        ),
    )
    hooks = stage_obj.jobs[0].hooks

    def second(ctx: Context[Any]) -> None:
        calls.append(("second", ctx.job_attempt))

    @hooks.on_start
    def first(ctx: Context[Any]) -> None:
        calls.append(("first", ctx.job_attempt))
        if not added["flag"]:
            added["flag"] = True
            hooks.on_start(second)

    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.SUCCEEDED
    assert calls == [("first", 1), ("first", 2), ("second", 2)]


def test_flow_freezes_stage_attributes_but_hooks_stay_mutable() -> None:
    stage_obj = Stage(name="s", jobs=(Job(_noop, name="j"),))
    job_obj = stage_obj.jobs[0]
    flow = chain("f", stage_obj)

    with pytest.raises(FlowConfigError):
        stage_obj.name = "other"
    stage_obj.hooks.on_start(lambda ctx: None)
    job_obj.hooks.on_start(lambda ctx: None)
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
    assert first.hooks is not second.hooks
    assert first.jobs[0] is not second.jobs[0]
    assert first.jobs[0].hooks is not second.jobs[0].hooks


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
    hooks = Hooks()
    job_hooks = Hooks()

    @job(name="plain", hooks=job_hooks)
    @staticmethod
    def plain(ctx: Context[Any]) -> None:
        ctx.state["plain"] = True

    @job(name="async")
    @staticmethod
    async def async_job(ctx: Context[Any]) -> None:
        await asyncio.sleep(0)
        ctx.state["async"] = True

    jobs = (plain, async_job)


def test_module_static_and_async_jobs_are_copied_per_stage() -> None:
    job_obj = Job(_free_job, name="free")
    free_stage = Stage(name="free", jobs=(job_obj,))
    static_first = _StaticStage()
    static_second = _StaticStage()
    flow = chain("f", free_stage, static_first)

    assert flow.stages[0].jobs[0] is not job_obj
    assert flow.stages[0].jobs[0].name == "free"
    assert static_first.jobs[0] is not static_second.jobs[0]
    assert static_first.jobs[0].hooks is not static_second.jobs[0].hooks
    assert static_first.hooks is not static_second.hooks
    static_first.hooks.on_start(lambda ctx: None)
    assert static_second.hooks._get("start") == ()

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

    def bad_error(payload: Any, error: BaseException, extra: int) -> None:
        return None

    with pytest.raises(FlowConfigError):
        flow = chain("f", Stage(name="s", jobs=(Job(_noop, name="j"),)))
        flow.hooks.on_error(bad_error)
        Flow(
            name="bad",
            entry=Stage(name="s", jobs=(Job(_noop, name="j"),)),
            hooks=flow.hooks,
        )

    stage_obj = Stage(name="s", jobs=(Job(_noop, name="j"),))
    with pytest.raises(FlowConfigError):
        Flow(
            name="f",
            entry=stage_obj,
            hooks=Hooks(on_error=lambda payload: None),  # type: ignore[arg-type]
        )

    with pytest.raises(FlowConfigError):
        Flow(name="f", entry=stage_obj, hooks=object())  # type: ignore[arg-type]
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


def test_invalid_job_plan_entry_is_rejected_at_definition() -> None:
    with pytest.raises(FlowConfigError):
        Stage(name="s", jobs=("not a job",))  # type: ignore[arg-type]


def test_owner_method_detection_rejects_free_functions() -> None:
    class Owner:
        pass

    def free(self: Any, ctx: Context[Any]) -> None:
        return None

    assert _is_owner_method(Owner, free) is False


def test_freeze_tolerates_a_stage_whose_hooks_were_cleared() -> None:
    stage_obj = Stage(name="s", jobs=(Job(_noop, name="j"),))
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


def test_job_hooks_run_as_part_of_the_execution_chain() -> None:
    events: list[tuple[Any, ...]] = []
    hooks = Hooks()

    @hooks.on_start
    def before(ctx: Context[Any]) -> None:
        events.append(("start", ctx.job, ctx.job_attempt))
        ctx.state["from_start"] = True

    @hooks.on_end
    def after(ctx: Context[Any]) -> None:
        events.append(("end", ctx.job, ctx.job_attempt))
        ctx.state["from_end"] = True

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        events.append(("error", ctx.job, ctx.job_attempt, type(error).__name__))

    attempts = {"n": 0}

    def flaky(ctx: Context[Any]) -> None:
        attempts["n"] += 1
        events.append(("run", attempts["n"], ctx.state.get("from_start")))
        if attempts["n"] < 3:
            raise ValueError("not yet")
        ctx.state["done"] = True

    stage_obj = Stage(
        name="s",
        jobs=(Job(flaky, name="flaky", retry=RetryPolicy(max_attempts=3), hooks=hooks),),
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.state == {"from_start": True, "from_end": True, "done": True}
    assert snapshot.stages["s"].jobs["flaky"].attempts == 3
    assert events == [
        ("start", "flaky", 1),
        ("run", 1, True),
        ("start", "flaky", 2),
        ("run", 2, True),
        ("start", "flaky", 3),
        ("run", 3, True),
        ("end", "flaky", 3),
    ]


def test_job_on_error_fires_once_after_final_attempt_failure() -> None:
    errors: list[tuple[int, str]] = []
    hooks = Hooks()

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        errors.append((ctx.job_attempt, type(error).__name__))
        ctx.state["error_seen"] = True

    def always_bad(ctx: Context[Any]) -> None:
        raise ValueError("always")

    stage_obj = Stage(
        name="s",
        jobs=(
            Job(
                always_bad,
                name="j",
                retry=RetryPolicy(max_attempts=2),
                hooks=hooks,
            ),
        ),
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.FAILED
    assert snapshot.stages["s"].jobs["j"].attempts == 2
    assert errors == [(2, "ValueError")]
    assert snapshot.state == {"error_seen": True}


def test_job_start_failure_retries_and_skips_started_events() -> None:
    events: list[EventType] = []
    on_errors: list[str] = []
    attempts = {"starts": 0}
    hooks = Hooks()

    @hooks.on_start
    def broken(ctx: Context[Any]) -> None:
        attempts["starts"] += 1
        ctx.state["bad_write"] = True
        raise RuntimeError("hook boom")

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        on_errors.append(type(error).__name__)

    stage_obj = Stage(
        name="s",
        jobs=(
            Job(
                _noop,
                name="j",
                retry=RetryPolicy(max_attempts=2),
                hooks=hooks,
            ),
        ),
    )
    store = InMemoryStateStore()
    snapshot, _ = run_flow(chain("f", stage_obj), store)

    assert snapshot.status is RunStatus.FAILED
    assert snapshot.stages["s"].jobs["j"].attempts == 2
    assert attempts["starts"] == 2
    assert on_errors == ["RuntimeError"]
    events = [event.type for event in store.events(run_id="r1")]
    assert events == [
        EventType.RUN_STARTED,
        EventType.STAGE_STARTED,
        EventType.JOB_RETRY_SCHEDULED,
        EventType.JOB_FAILED,
        EventType.STAGE_FAILED,
        EventType.RUN_FAILED,
    ]
    assert snapshot.state == {}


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
            Job(bad, name="bad", on_error="skip", hooks=hooks),
            Job(good, name="good"),
        ),
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["s"].jobs["bad"].status is StageStatus.FAILED
    assert snapshot.stages["s"].jobs["good"].status is StageStatus.SUCCEEDED
    assert events == [("bad", 1, "RuntimeError")]


def test_job_hook_failures_stop_later_listeners_and_roll_back_writes() -> None:
    calls: list[str] = []
    hooks = Hooks()

    @hooks.on_end
    def first(ctx: Context[Any]) -> None:
        calls.append("first")
        ctx.state["leaked"] = True

    @hooks.on_end
    def second(ctx: Context[Any]) -> None:
        calls.append("second")
        raise RuntimeError("second boom")

    @hooks.on_end
    def third(ctx: Context[Any]) -> None:
        calls.append("third")

    stage_obj = Stage(name="s", jobs=(Job(_noop, name="j", hooks=hooks),))
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.FAILED
    assert calls == ["first", "second"]
    assert snapshot.state == {}
    assert "second boom" in (snapshot.stages["s"].jobs["j"].error or "")


# ----------------------------------------------------------- stage callbacks


def test_job_hooks_fire_per_attempt_and_error_only_on_final_failure() -> None:
    events: list[tuple[Any, ...]] = []
    hooks = Hooks()

    @hooks.on_start
    def before(ctx: Context[Any]) -> None:
        events.append(("start", ctx.attempt, ctx.job, ctx.job_attempt))

    @hooks.on_end
    def after(ctx: Context[Any]) -> None:
        events.append(("end", ctx.job_attempt))

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        events.append(("error", ctx.job_attempt, type(error).__name__))

    attempts = {"n": 0}

    def flaky(ctx: Context[Any]) -> None:
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("once")
        ctx.state["ok"] = True

    stage_obj = Stage(
        name="s",
        jobs=(
            Job(
                flaky,
                name="j",
                retry=RetryPolicy(max_attempts=2),
                hooks=hooks,
            ),
        ),
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.state == {"ok": True}
    assert events == [
        ("start", 1, "j", 1),
        ("start", 1, "j", 2),
        ("end", 2),
    ]

    events.clear()
    attempts["n"] = -10

    def always_bad(ctx: Context[Any]) -> None:
        raise ValueError("bad")

    failing = Stage(
        name="s",
        jobs=(
            Job(
                always_bad,
                name="j",
                retry=RetryPolicy(max_attempts=2),
                hooks=hooks,
            ),
        ),
    )
    snapshot, _ = run_flow(chain("f", failing))
    assert snapshot.status is RunStatus.FAILED
    assert events == [
        ("start", 1, "j", 1),
        ("start", 1, "j", 2),
        ("error", 2, "ValueError"),
    ]


def test_stage_start_and_end_writes_are_committed() -> None:
    events: list[str] = []
    hooks = Hooks()

    @hooks.on_start
    def before(ctx: Context[Any]) -> None:
        events.append("start")
        ctx.state["from_start"] = True

    @hooks.on_end
    def after(ctx: Context[Any]) -> None:
        events.append("end")
        ctx.state["from_end"] = True

    def work(ctx: Context[Any]) -> None:
        assert ctx.state.get("from_start") is True
        events.append("work")
        ctx.state["job"] = True

    stage_obj = Stage(name="s", jobs=(Job(work, name="j"),), hooks=hooks)
    store = InMemoryStateStore()
    snapshot, _ = run_flow(chain("f", stage_obj), store)

    assert snapshot.state == {"from_start": True, "job": True, "from_end": True}
    assert events == ["start", "work", "end"]
    kinds = [event.type for event in store.events(run_id="r1")]
    assert kinds.index(EventType.STAGE_STARTED) > kinds.index(EventType.RUN_STARTED)
    assert kinds.index(EventType.STAGE_SUCCEEDED) == len(kinds) - 2


def test_skipped_job_triggers_job_error_hook_and_stage_continues() -> None:
    job_events: list[tuple[str, str, int]] = []
    stage_events: list[str] = []
    job_hooks = Hooks()
    stage_hooks = Hooks()

    @job_hooks.on_error
    def job_failed(ctx: Context[Any], error: BaseException) -> None:
        job_events.append((ctx.job or "", type(error).__name__, ctx.job_attempt))

    @stage_hooks.on_error
    def stage_failed(ctx: Context[Any], error: BaseException) -> None:
        stage_events.append(type(error).__name__)

    def boom(ctx: Context[Any]) -> None:
        raise RuntimeError("skip me")

    stage_obj = Stage(
        name="s",
        jobs=(Job(boom, name="j", on_error="skip", hooks=job_hooks),),
        hooks=stage_hooks,
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["s"].status is StageStatus.SUCCEEDED
    assert snapshot.stages["s"].jobs["j"].status is StageStatus.FAILED
    assert job_events == [("j", "RuntimeError", 1)]
    assert stage_events == []


def test_stage_on_error_writes_commit_and_errors_do_not_override() -> None:
    job_errors: list[str] = []
    stage_errors: list[str] = []
    job_hooks = Hooks()
    stage_hooks = Hooks()

    @job_hooks.on_error
    def job_failed(ctx: Context[Any], error: BaseException) -> None:
        job_errors.append(type(error).__name__)
        ctx.state["job_error"] = ctx.job

    @stage_hooks.on_error
    def stage_failed(ctx: Context[Any], error: BaseException) -> None:
        stage_errors.append(type(error).__name__)
        ctx.state["stage_error"] = True
        raise RuntimeError("cleanup failed")

    def boom(ctx: Context[Any]) -> None:
        raise ValueError("original")

    stage_obj = Stage(
        name="s",
        jobs=(Job(boom, name="j", hooks=job_hooks),),
        hooks=stage_hooks,
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.FAILED
    assert job_errors == ["ValueError"]
    assert stage_errors == ["ValueError"]
    assert "original" in (snapshot.stages["s"].error or "")
    assert "cleanup failed" not in (snapshot.stages["s"].error or "")
    assert snapshot.state == {"job_error": "j"}


def test_on_error_hook_can_remove_state_keys() -> None:
    job_hooks = Hooks()
    stage_hooks = Hooks()

    @job_hooks.on_error
    def job_failed(ctx: Context[Any], error: BaseException) -> None:
        ctx.state.pop("temp_job", None)
        ctx.state["job_err"] = True

    @stage_hooks.on_error
    def stage_failed(ctx: Context[Any], error: BaseException) -> None:
        ctx.state.pop("temp_stage", None)
        ctx.state["stage_err"] = True

    def seed(ctx: Context[Any]) -> None:
        ctx.state["temp_job"] = 1
        ctx.state["temp_stage"] = 2

    def boom(ctx: Context[Any]) -> None:
        raise ValueError("fail")

    flow = Flow(
        name="f",
        entry=link(
            Stage(name="seed", jobs=(Job(seed, name="seed"),)),
            Stage(
                name="s",
                jobs=(Job(boom, name="j", hooks=job_hooks),),
                hooks=stage_hooks,
            ),
        ),
    )
    snapshot, _ = run_flow(flow)

    assert snapshot.status is RunStatus.FAILED
    assert snapshot.state == {"job_err": True, "stage_err": True}


def test_job_on_end_failure_retries_without_committing() -> None:
    calls = {"end": 0}
    hooks = Hooks()

    @hooks.on_end
    def after(ctx: Context[Any]) -> None:
        calls["end"] += 1
        ctx.state["end_write"] = calls["end"]
        if calls["end"] == 1:
            raise RuntimeError("end failed")

    def work(ctx: Context[Any]) -> None:
        ctx.state["work"] = True

    stage_obj = Stage(
        name="s",
        jobs=(
            Job(
                work,
                name="j",
                retry=RetryPolicy(max_attempts=2),
                hooks=hooks,
            ),
        ),
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.SUCCEEDED
    assert calls["end"] == 2
    assert snapshot.state == {"work": True, "end_write": 2}
    assert snapshot.stages["s"].visits == 1
    assert snapshot.stages["s"].jobs["j"].attempts == 2


def test_stage_on_start_failure_skips_stage_started_event() -> None:
    hooks = Hooks()

    @hooks.on_start
    def broken(ctx: Context[Any]) -> None:
        raise RuntimeError("stage hook boom")

    stage_obj = Stage(
        name="s",
        jobs=(Job(_noop, name="j"),),
        hooks=hooks,
    )
    store = InMemoryStateStore()
    snapshot, _ = run_flow(chain("f", stage_obj), store)

    assert snapshot.status is RunStatus.FAILED
    assert snapshot.stages["s"].jobs["j"].attempts == 0
    events = [event.type for event in store.events(run_id="r1")]
    assert EventType.STAGE_STARTED not in events
    assert events == [
        EventType.RUN_STARTED,
        EventType.STAGE_FAILED,
        EventType.RUN_FAILED,
    ]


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
    assert snapshot.state == {
        "from_start": True,
        "from_job": True,
        "late": True,
    }


# ------------------------------------------------------------- hook failures


def test_job_hook_failure_is_retried_and_reaches_error_hook_only_on_final() -> None:
    job_errors: list[tuple[int, str]] = []
    starts = {"n": 0}
    hooks = Hooks()

    @hooks.on_start
    def big_bang(ctx: Context[Any]) -> None:
        starts["n"] += 1
        if starts["n"] == 1:
            raise RuntimeError("job hook")

    @hooks.on_error
    def failed(ctx: Context[Any], error: BaseException) -> None:
        job_errors.append((ctx.job_attempt, type(error).__name__))

    stage_obj = Stage(
        name="s",
        jobs=(
            Job(
                _noop,
                name="j",
                retry=RetryPolicy(max_attempts=2),
                hooks=hooks,
            ),
        ),
    )
    snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.SUCCEEDED
    assert starts["n"] == 2
    assert job_errors == []

    starts["n"] = 0
    always = Hooks()

    @always.on_start
    def broken(ctx: Context[Any]) -> None:
        raise RuntimeError("always hook")

    @always.on_error
    def record(ctx: Context[Any], error: BaseException) -> None:
        job_errors.append((ctx.job_attempt, type(error).__name__))

    failing = Stage(
        name="s",
        jobs=(
            Job(
                _noop,
                name="j",
                retry=RetryPolicy(max_attempts=2),
                hooks=always,
            ),
        ),
    )
    snapshot, _ = run_flow(chain("f", failing))
    assert snapshot.status is RunStatus.FAILED
    assert snapshot.stages["s"].jobs["j"].attempts == 2
    assert job_errors == [(2, "RuntimeError")]


def test_failing_on_error_listener_is_logged_and_does_not_override(
    caplog: pytest.LogCaptureFixture,
) -> None:
    job_hooks = Hooks()

    @job_hooks.on_error
    def broken(ctx: Context[Any], error: BaseException) -> None:
        ctx.state["leaked"] = True
        raise RuntimeError("cleanup failed")

    def boom(ctx: Context[Any]) -> None:
        raise ValueError("original")

    stage_obj = Stage(name="s", jobs=(Job(boom, name="j", hooks=job_hooks),))
    with caplog.at_level(logging.ERROR, logger="crawlflow.engine"):
        snapshot, _ = run_flow(chain("f", stage_obj))

    assert snapshot.status is RunStatus.FAILED
    assert "original" in (snapshot.stages["s"].jobs["j"].error or "")
    assert snapshot.state == {}
    assert any("on_error hook failed" in record.message for record in caplog.records)


def test_run_interrupted_triggers_error_hooks_once_without_retrying() -> None:
    started = threading.Event()
    release = threading.Event()
    job_errors: list[tuple[int, str]] = []
    stage_errors: list[tuple[int, str]] = []
    attempts = {"n": 0}
    control = {"interrupt": False}
    job_hooks = Hooks()
    stage_hooks = Hooks()

    @job_hooks.on_start
    def maybe_interrupt(ctx: Context[Any]) -> None:
        if control["interrupt"]:
            raise RunInterrupted("hook interrupted")

    @job_hooks.on_error
    def job_failed(ctx: Context[Any], error: BaseException) -> None:
        job_errors.append((ctx.job_attempt, type(error).__name__))

    @stage_hooks.on_error
    def stage_failed(ctx: Context[Any], error: BaseException) -> None:
        stage_errors.append((ctx.attempt, type(error).__name__))

    def work(ctx: Context[Any]) -> None:
        attempts["n"] += 1
        if attempts["n"] == 1:
            started.set()
            assert release.wait(5.0)
            raise ValueError("retry me")

    flow = Flow(
        name="f",
        entry=Stage(
                name="s",
                jobs=(
                    Job(
                        work,
                        name="j",
                        retry=RetryPolicy(max_attempts=2),
                        hooks=job_hooks,
                    ),
                ),
                hooks=stage_hooks,
            ),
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

    assert job_errors == [(2, "RunInterrupted")]
    assert stage_errors == [(1, "RunInterrupted")]


def test_run_hook_without_hooks_is_a_noop() -> None:
    flow = chain("f", Stage(name="s", jobs=(Job(_noop, name="j"),)))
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
            stage=stage_obj, working={}, jobs={}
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


def test_async_hook_failure_propagates_into_retry_path() -> None:
    calls = {"n": 0}
    hooks = Hooks()

    @hooks.on_end
    async def broken(ctx: Context[Any]) -> None:
        await asyncio.sleep(0)
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("async hook")

    stage_obj = Stage(
        name="s",
        jobs=(
            Job(
                _noop,
                name="j",
                retry=RetryPolicy(max_attempts=2),
                hooks=hooks,
            ),
        ),
    )
    snapshot, _ = run_flow(chain("f", stage_obj))
    assert snapshot.status is RunStatus.SUCCEEDED
    assert calls["n"] == 2


# ------------------------------------------------------------- flow callbacks


def test_flow_hooks_wrap_execution_and_commit_state() -> None:
    events: list[tuple[str, str]] = []
    hooks = Hooks()

    @hooks.on_start
    def before(snapshot: Any) -> None:
        events.append(("start", snapshot.status.value))
        snapshot.state["flow_started"] = True

    @hooks.on_end
    def after(snapshot: Any) -> None:
        events.append(("end", snapshot.status.value))
        snapshot.state["flow_ended"] = snapshot.state.get("done")

    @hooks.on_error
    def failed(snapshot: Any, error: str) -> None:
        events.append(("error", snapshot.status.value))

    def work(ctx: Context[Any]) -> None:
        ctx.state["done"] = True

    flow = Flow(
        name="f",
        entry=Stage(name="s", jobs=(Job(work, name="j"),)),
        hooks=hooks,
    )
    store = InMemoryStateStore()
    snapshot, _ = run_flow(flow, store)

    assert snapshot.status is RunStatus.SUCCEEDED
    assert events == [("start", "running"), ("end", "succeeded")]
    assert snapshot.state == {
        "flow_started": True,
        "done": True,
        "flow_ended": True,
    }
    kinds = event_types(store)
    assert kinds[-1] is EventType.RUN_SUCCEEDED


def test_flow_start_failure_fails_run_without_executing_stages() -> None:
    errors: list[str] = []
    hooks = Hooks()

    @hooks.on_start
    def broken(snapshot: Any) -> None:
        snapshot.state["leaked"] = True
        raise RuntimeError("flow start boom")

    @hooks.on_error
    def failed(snapshot: Any, error: str) -> None:
        errors.append(error)
        snapshot.state["handled"] = True

    flow = Flow(
        name="f",
        entry=Stage(name="s", jobs=(Job(_noop, name="j"),)),
        hooks=hooks,
    )
    store = InMemoryStateStore()
    snapshot, _ = run_flow(flow, store)

    assert snapshot.status is RunStatus.FAILED
    assert "flow start boom" in (snapshot.error or "")
    assert snapshot.stages["s"].visits == 0
    assert events_error_contains(errors, "flow start boom")
    assert snapshot.state == {"handled": True}
    assert EventType.STAGE_STARTED not in event_types(store)


def events_error_contains(errors: list[str], needle: str) -> bool:
    return any(needle in item for item in errors)


def test_flow_end_failure_turns_run_failed_and_runs_error_hook() -> None:
    errors: list[str] = []
    hooks = Hooks()

    @hooks.on_end
    def broken(snapshot: Any) -> None:
        snapshot.state["leaked"] = True
        raise RuntimeError("flow end boom")

    @hooks.on_error
    def failed(snapshot: Any, error: str) -> None:
        errors.append(error)

    def work(ctx: Context[Any]) -> None:
        ctx.state["done"] = True

    flow = Flow(
        name="f",
        entry=Stage(name="s", jobs=(Job(work, name="j"),)),
        hooks=hooks,
    )
    store = InMemoryStateStore()
    snapshot, _ = run_flow(flow, store)

    assert snapshot.status is RunStatus.FAILED
    assert "flow end boom" in (snapshot.error or "")
    assert events_error_contains(errors, "flow end boom")
    assert snapshot.state == {"done": True}
    assert snapshot.stages["s"].status is StageStatus.SUCCEEDED
    assert event_types(store)[-1] is EventType.RUN_FAILED


def test_flow_error_hook_gets_snapshot_and_error_string_and_writes_commit() -> None:
    events: list[tuple[str, str]] = []
    hooks = Hooks()

    @hooks.on_start
    def before(snapshot: Any) -> None:
        events.append(("start", snapshot.status.value))

    @hooks.on_error
    def failed(snapshot: Any, error: str) -> None:
        events.append(("error", snapshot.status.value))
        assert isinstance(error, str)
        snapshot.state["flow_error"] = error

    def boom(ctx: Context[Any]) -> None:
        raise RuntimeError("boom")

    flow = Flow(
        name="f",
        entry=Stage(name="s", jobs=(Job(boom, name="j"),)),
        hooks=hooks,
    )
    snapshot, _ = run_flow(flow)

    assert snapshot.status is RunStatus.FAILED
    assert events == [("start", "running"), ("error", "failed")]
    assert "boom" in (snapshot.error or "")
    assert snapshot.state["flow_error"] == snapshot.error


def test_flow_error_hook_failure_does_not_override_original_error() -> None:
    hooks = Hooks()

    @hooks.on_error
    def broken(snapshot: Any, error: str) -> None:
        snapshot.state["leaked"] = True
        raise RuntimeError("flow cleanup failed")

    def boom(ctx: Context[Any]) -> None:
        raise ValueError("original")

    flow = Flow(
        name="f",
        entry=Stage(name="s", jobs=(Job(boom, name="j"),)),
        hooks=hooks,
    )
    snapshot, _ = run_flow(flow)

    assert snapshot.status is RunStatus.FAILED
    assert "original" in (snapshot.error or "")
    assert "flow cleanup failed" not in (snapshot.error or "")
    assert snapshot.state == {}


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
        entry=Stage(name="s", jobs=(Job(loop, name="j"),)),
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
    ]
    assert [event for event in events if event[0] == "flow.end"] == [
        ("flow.end", "succeeded"),
    ]

    started.clear()
    release["go"] = False
    events.clear()
    cancel_flow = Flow(
        name="cancel",
        entry=Stage(name="s", jobs=(Job(loop, name="j"),)),
        hooks=hooks,
    )
    cancel_store = InMemoryStateStore()
    cancel_app = App(store=cancel_store, flows=[cancel_flow], workers=2)
    cancel_app.open()
    try:
        cancel_app.start(flow="cancel", run_id="r2")
        assert started.wait(5.0)
        cancel_app.control.cancel(run_id="r2")
        assert wait_until(
            lambda: cancel_store.snapshot(run_id="r2").status is RunStatus.CANCELLED
        )
    finally:
        cancel_app.close()

    assert events == [("flow.start", "running")]
