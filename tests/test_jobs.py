"""0.4 job-plan semantics: serial steps, parallel groups, retries and resumption."""

from __future__ import annotations

import asyncio
import threading
import time
from typing import Any

import pytest
from helpers import chain, make_snapshot, wait_until

from crawlflow import (
    App,
    ConflictError,
    ControlError,
    ControlPlane,
    EventType,
    Flow,
    FlowConfigError,
    Hooks,
    InMemoryStateStore,
    Job,
    JobSnapshot,
    ParallelGroup,
    RetryPolicy,
    RunStatus,
    Stage,
    StageSnapshot,
    StageStatus,
    job,
    parallel,
    stage,
)
from crawlflow.state import stage_from_dict, stage_to_dict


def run_flow(
    flow: Flow[Any],
    store: Any,
    *,
    run_id: str = "r1",
    initial_state: dict[str, Any] | None = None,
    sleep: Any = None,
) -> Any:
    engine = flow.build(store=store, sleep=sleep)
    try:
        return engine.run(run_id=run_id, initial_state=initial_state)
    finally:
        engine.close()


def job_types(store: Any, run_id: str = "r1") -> list[EventType]:
    return [event.type for event in store.events(run_id=run_id)]


# ------------------------------------------------------------------ planning


def test_serial_jobs_run_in_declaration_order_and_merge_state() -> None:
    order: list[str] = []

    def first(ctx: Any) -> None:
        order.append("first")
        ctx.state["a"] = 1

    def second(ctx: Any) -> None:
        order.append("second")
        ctx.state["b"] = ctx.state["a"] + 1

    flow = chain("f", Stage(name="s", jobs=[Job(first, name="first"), Job(second, name="second")]))
    store = InMemoryStateStore()
    snapshot = run_flow(flow, store)

    assert snapshot.status is RunStatus.SUCCEEDED
    assert order == ["first", "second"]
    assert snapshot.state == {"a": 1, "b": 2}
    assert snapshot.stages["s"].jobs["first"].status is StageStatus.SUCCEEDED
    assert snapshot.stages["s"].jobs["second"].attempts == 1


def test_job_decorator_and_stage_class_plan() -> None:
    @job(name="collect")
    def collect(ctx: Any) -> None:
        ctx.state["collected"] = True

    class Crawl(Stage[dict[str, Any]]):
        name = "crawl"
        concurrency = 2
        jobs = (collect, Job(lambda ctx: None, name="done"))

    flow = chain("f", Crawl())

    assert flow.stages[0].iter_jobs() == (collect, flow.stages[0].jobs[1])
    snapshot = run_flow(flow, InMemoryStateStore())
    assert snapshot.state == {"collected": True}


def test_parallel_group_overlaps_with_concurrency_two() -> None:
    barrier = threading.Barrier(2, timeout=5)

    def left(ctx: Any) -> None:
        barrier.wait()
        ctx.state["left"] = True

    def right(ctx: Any) -> None:
        barrier.wait()
        ctx.state["right"] = True

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(parallel(Job(left, name="left"), Job(right, name="right")),),
                concurrency=2,
            )
        ],
    )
    snapshot = run_flow(flow, InMemoryStateStore())

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"left": True, "right": True}


def test_parallel_group_defaults_to_serial_execution() -> None:
    lock = threading.Lock()
    active = {"now": 0, "max": 0}
    finished: list[str] = []

    def track(name: str) -> Any:
        def run(ctx: Any) -> None:
            with lock:
                active["now"] += 1
                active["max"] = max(active["max"], active["now"])
            time.sleep(0.02)
            with lock:
                active["now"] -= 1
            finished.append(name)

        return run

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(
                    parallel(
                        Job(track("a"), name="a"),
                        Job(track("b"), name="b"),
                    ),
                ),
            )
        ],
    )
    snapshot = run_flow(flow, InMemoryStateStore())

    assert snapshot.status is RunStatus.SUCCEEDED
    assert active["max"] == 1
    assert finished == ["a", "b"]


def test_parallel_same_key_write_is_last_writer_wins() -> None:
    barrier = threading.Barrier(2, timeout=5)

    def writer(value: str) -> Any:
        def run(ctx: Any) -> None:
            barrier.wait()
            ctx.state["shared"] = value

        return run

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(
                    parallel(
                        Job(writer("a"), name="a"),
                        Job(writer("b"), name="b"),
                    ),
                ),
                concurrency=2,
            )
        ],
    )
    store = InMemoryStateStore()
    snapshot = run_flow(flow, store)

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state["shared"] in {"a", "b"}


def test_parallel_group_drains_before_the_stage_fails() -> None:
    ran: list[str] = []

    def failing(ctx: Any) -> None:
        ran.append("failing")
        raise RuntimeError("boom")

    def slow(ctx: Any) -> None:
        time.sleep(0.03)
        ran.append("slow")
        ctx.state["slow"] = True

    def after(ctx: Any) -> None:
        ran.append("after")

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(
                    parallel(
                        Job(failing, name="failing"),
                        Job(slow, name="slow", required=False),
                    ),
                    Job(after, name="after"),
                ),
            )
        ],
    )
    snapshot = run_flow(flow, InMemoryStateStore())

    assert snapshot.status is RunStatus.FAILED
    assert ran == ["failing", "slow"]
    assert snapshot.stages["s"].jobs["slow"].status is StageStatus.SUCCEEDED


def test_optional_job_failure_is_recorded_and_stage_succeeds() -> None:
    def flaky(ctx: Any) -> None:
        raise RuntimeError("optional boom")

    def solid(ctx: Any) -> None:
        ctx.state["solid"] = True

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(Job(flaky, name="flaky", required=False), Job(solid, name="solid")),
            )
        ],
    )
    store = InMemoryStateStore()
    snapshot = run_flow(flow, store)

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"solid": True}
    summary = snapshot.stages["s"].jobs["flaky"]
    assert summary.status is StageStatus.FAILED
    assert "optional boom" in (summary.error or "")
    events = [
        event for event in store.events(run_id="r1") if event.type is EventType.JOB_FAILED
    ]
    assert events[0].data["required"] is False


def test_serial_jobs_may_overwrite_and_delete_state() -> None:
    def rewrite(ctx: Any) -> None:
        ctx.state["x"] = 10
        ctx.state.pop("y")

    def add(ctx: Any) -> None:
        ctx.state["z"] = 3

    flow = chain("f", Stage(name="s", jobs=(Job(rewrite, name="rewrite"), Job(add, name="add"))))
    snapshot = run_flow(flow, InMemoryStateStore(), initial_state={"x": 1, "y": 2})

    assert snapshot.state == {"x": 10, "z": 3}


def test_multiple_branch_results_is_a_contract_error() -> None:
    def one(ctx: Any) -> str:
        return "b"

    def two(ctx: Any) -> str:
        return "c"

    flow = chain(
               "f",
               Stage(name="a", jobs=(Job(one, name="one"), Job(two, name="two"))),
               stage(name="b")(lambda ctx: None),
               stage(name="c")(lambda ctx: None),
           )
    snapshot = run_flow(flow, InMemoryStateStore())

    assert snapshot.status is RunStatus.FAILED
    assert "multiple next stages" in (snapshot.stages["a"].error or "")


def test_unknown_branch_target_is_a_contract_error() -> None:
    def jump(ctx: Any) -> str:
        return "ghost"

    flow = chain("f", Stage(name="a", jobs=(Job(jump, name="jump"),)))
    snapshot = run_flow(flow, InMemoryStateStore())

    assert snapshot.status is RunStatus.FAILED
    assert "unknown next stage" in (snapshot.stages["a"].error or "")


def test_job_retry_succeeds_and_emits_events() -> None:
    calls = {"n": 0}

    def flaky(ctx: Any) -> None:
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("boom")
        ctx.state["ok"] = True

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(Job(flaky, name="flaky", retry=RetryPolicy(max_attempts=3, backoff=2.0)),),
            )
        ],
    )
    store = InMemoryStateStore()
    sleeps: list[float] = []
    snapshot = run_flow(flow, store, sleep=sleeps.append)

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["s"].jobs["flaky"].attempts == 3
    assert sleeps == [2.0, 2.0]
    types = job_types(store)
    assert types.count(EventType.JOB_RETRY_SCHEDULED) == 2
    assert types.count(EventType.JOB_STARTED) == 3
    assert types.count(EventType.JOB_FINISHED) == 1


def test_job_failure_after_retries_fails_the_stage() -> None:
    def bad(ctx: Any) -> None:
        raise RuntimeError("boom")

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(Job(bad, name="bad", retry=RetryPolicy(max_attempts=2)),),
            )
        ],
    )
    snapshot = run_flow(flow, InMemoryStateStore())

    assert snapshot.status is RunStatus.FAILED
    error = snapshot.stages["s"].error or ""
    assert "job 'bad' of stage 's' failed" in error
    assert "RuntimeError: boom" in error
    assert snapshot.stages["s"].jobs["bad"].attempts == 2


def test_stage_retry_resumes_only_unfinished_jobs() -> None:
    calls = {"first": 0, "second": 0}

    def first(ctx: Any) -> None:
        calls["first"] += 1
        ctx.state["first"] = True

    def second(ctx: Any) -> None:
        calls["second"] += 1
        if calls["second"] == 1:
            raise RuntimeError("boom")
        ctx.state["second"] = True

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(Job(first, name="first"), Job(second, name="second")),
                retry=RetryPolicy(max_attempts=2),
            )
        ],
    )
    store = InMemoryStateStore()
    snapshot = run_flow(flow, store)

    assert snapshot.status is RunStatus.SUCCEEDED
    assert calls == {"first": 1, "second": 2}
    assert snapshot.state == {"first": True, "second": True}
    assert snapshot.stages["s"].attempts == 2
    assert job_types(store).count(EventType.STAGE_RETRY_SCHEDULED) == 1


def test_retry_unfinished_false_reruns_every_job() -> None:
    calls = {"first": 0, "second": 0}

    def first(ctx: Any) -> None:
        calls["first"] += 1
        ctx.state["first"] = calls["first"]

    def second(ctx: Any) -> None:
        calls["second"] += 1
        if calls["second"] == 1:
            raise RuntimeError("boom")
        ctx.state["second"] = True

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(Job(first, name="first"), Job(second, name="second")),
                retry=RetryPolicy(max_attempts=2),
                retry_unfinished=False,
            )
        ],
    )
    snapshot = run_flow(flow, InMemoryStateStore())

    assert snapshot.status is RunStatus.SUCCEEDED
    assert calls == {"first": 2, "second": 2}
    assert snapshot.state == {"first": 2, "second": True}
    # a full rerun discards prior job history, so summaries restart at one
    assert snapshot.stages["s"].jobs["first"].attempts == 1


def test_job_timeout_fails_the_stage() -> None:
    def slow(ctx: Any) -> None:
        time.sleep(0.5)

    flow = chain("f", Stage(name="s", timeout=5.0, jobs=(Job(slow, name="slow", timeout=0.02),)))
    started = time.monotonic()
    snapshot = run_flow(flow, InMemoryStateStore())
    elapsed = time.monotonic() - started

    assert elapsed < 2.0
    assert snapshot.status is RunStatus.FAILED
    assert "timed out" in (snapshot.stages["s"].jobs["slow"].error or "")


def test_stage_deadline_stops_later_jobs(monkeypatch: pytest.MonkeyPatch) -> None:
    # Deterministic clock: the deadline starts at 1000.0, the first job still
    # sees 1000.0 (50ms left), and by the second job the deadline has passed.
    ticks = iter([1000.0, 1000.0, 1001.0])
    monkeypatch.setattr("crawlflow.engine.time.monotonic", lambda: next(ticks, 1001.0))

    def slow(ctx: Any) -> None:
        ctx.state["slow"] = True

    def later(ctx: Any) -> None:
        ctx.state["later"] = True

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                timeout=0.05,
                jobs=(
                    Job(slow, name="slow", required=False),
                    Job(later, name="later"),
                ),
            )
        ],
    )
    snapshot = run_flow(flow, InMemoryStateStore())

    assert snapshot.status is RunStatus.FAILED
    assert "timed out after 0.05s" in (snapshot.stages["s"].error or "")
    assert snapshot.stages["s"].jobs["slow"].status is StageStatus.SUCCEEDED
    assert snapshot.stages["s"].jobs["later"].status is StageStatus.PENDING
    # a failed stage keeps its work for a resuming retry, not in the run state
    assert snapshot.state == {}
    assert snapshot.stages["s"].partial_state == {"slow": True}


def test_async_jobs_and_awaitable_results() -> None:
    async def coro() -> None:
        await asyncio.sleep(0.01)

    async def native(ctx: Any) -> None:
        await asyncio.sleep(0.01)
        ctx.state["native"] = True

    def wrapped(ctx: Any) -> Any:
        ctx.state["wrapped"] = True
        return coro()

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(
                    Job(native, name="native", timeout=5.0),
                    Job(wrapped, name="wrapped"),
                ),
            )
        ],
    )
    snapshot = run_flow(flow, InMemoryStateStore())

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"native": True, "wrapped": True}


def test_jobs_persist_through_a_store_roundtrip(store: Any) -> None:
    failing = {"now": True}

    def first(ctx: Any) -> None:
        ctx.state["first"] = True

    def second(ctx: Any) -> None:
        if failing["now"]:
            raise RuntimeError("boom")
        ctx.state["second"] = True

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(Job(first, name="first"), Job(second, name="second")),
                retry=RetryPolicy(max_attempts=1),
            )
        ],
    )
    run_flow(flow, store)

    stored = store.snapshot(run_id="r1")
    assert stored.status is RunStatus.FAILED
    assert stored.stages["s"].jobs["first"].status is StageStatus.SUCCEEDED
    assert stored.stages["s"].jobs["second"].status is StageStatus.FAILED
    assert stored.stages["s"].partial_state == {"first": True}

    failing["now"] = False
    ControlPlane(store=store).retry(run_id="r1", stage="s")
    engine = flow.build(store=store)
    try:
        resumed = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert resumed.status is RunStatus.SUCCEEDED
    assert resumed.state == {"first": True, "second": True}
    assert resumed.stages["s"].jobs["first"].attempts == 1
    assert resumed.stages["s"].partial_state is None


def test_resume_overlays_injected_state_on_partial_state() -> None:
    seen: list[dict[str, Any]] = []

    def whole(ctx: Any) -> None:
        seen.append(dict(ctx.state))
        ctx.state["ran"] = True

    flow = chain("demo", Stage(name="s", jobs=(Job(whole, name="whole"),)))
    store = InMemoryStateStore()
    snapshot = make_snapshot(run_id="r1", stages=("s",), state={"kept": True})
    snapshot.stages["s"].partial_state = {"done": True}
    store.create_run(snapshot=snapshot)

    engine = flow.build(store=store)
    try:
        resumed = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert resumed.status is RunStatus.SUCCEEDED
    assert seen == [{"kept": True, "done": True}]
    assert resumed.state == {"kept": True, "done": True, "ran": True}


def test_paused_parallel_group_resumes_with_partial_state() -> None:
    started = threading.Event()
    release = {"now": False}

    def loop(key: str) -> Any:
        def run(ctx: Any) -> None:
            started.set()
            while not release["now"]:
                ctx.checkpoint()
                time.sleep(0.01)
            ctx.state[key] = True

        return run

    store = InMemoryStateStore()
    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(parallel(Job(loop("a"), name="a"), Job(loop("b"), name="b")),),
                concurrency=2,
            )
        ],
    )
    app = App(store=store, flows=[flow], workers=2)
    app.open()
    try:
        app.start(flow="f", run_id="r1")
        assert started.wait(5.0)
        app.control.pause(run_id="r1")
        assert wait_until(
            lambda: store.snapshot(run_id="r1").status is RunStatus.PAUSED, timeout=5.0
        )
        assert wait_until(
            lambda: store.snapshot(run_id="r1").stages["s"].status is StageStatus.PENDING,
            timeout=5.0,
        )
        paused = store.snapshot(run_id="r1")
        assert paused.stages["s"].jobs["a"].status is StageStatus.PENDING
        assert paused.stages["s"].partial_state is not None
        assert paused.state == {}

        release["now"] = True
        app.resume(run_id="r1")
        assert wait_until(
            lambda: store.snapshot(run_id="r1").status is RunStatus.SUCCEEDED, timeout=5.0
        )
    finally:
        app.close()

    assert store.snapshot(run_id="r1").state == {"a": True, "b": True}


# ------------------------------------------------------------------- control


def failing_jobs_flow() -> tuple[Flow[Any], dict[str, bool]]:
    state = {"fail": True}

    def first(ctx: Any) -> None:
        ctx.state["first"] = True

    def second(ctx: Any) -> None:
        if state["fail"]:
            raise RuntimeError("boom")
        ctx.state["second"] = True

    flow: Flow[Any] = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(Job(first, name="first"), Job(second, name="second")),
                retry=RetryPolicy(max_attempts=1),
            )
        ],
    )
    return flow, state


def test_control_payloads_expose_jobs() -> None:
    store = InMemoryStateStore()
    flow, _ = failing_jobs_flow()
    run_flow(flow, store)
    control = ControlPlane(store=store)

    detail = control.run(run_id="r1")
    jobs = {item["name"]: item for item in detail["stages"][0]["jobs"]}
    assert jobs["first"]["status"] == "succeeded"
    assert jobs["second"]["status"] == "failed"
    assert jobs["second"]["attempts"] == 1


def test_control_retry_rejects_an_unknown_mode() -> None:
    store = InMemoryStateStore()
    flow, _ = failing_jobs_flow()
    run_flow(flow, store)
    control = ControlPlane(store=store)

    with pytest.raises(ControlError, match="invalid retry mode"):
        control.retry(run_id="r1", stage="s", mode="everything")
    with pytest.raises(ControlError, match="invalid retry mode"):
        control.retry(run_id="missing", stage="s", mode="everything")


def test_control_retry_mode_all_discards_partial_state() -> None:
    store = InMemoryStateStore()
    flow, state = failing_jobs_flow()
    run_flow(flow, store)
    control = ControlPlane(store=store)

    control.retry(run_id="r1", stage="s", mode="all")

    staged = store.snapshot(run_id="r1")
    assert staged.stages["s"].status is StageStatus.PENDING
    assert staged.stages["s"].jobs == {}
    assert staged.stages["s"].partial_state is None

    state["fail"] = False
    engine = flow.build(store=store)
    try:
        resumed = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert resumed.status is RunStatus.SUCCEEDED
    assert resumed.stages["s"].jobs["first"].attempts == 1


def test_control_retry_mode_unfinished_keeps_succeeded_jobs() -> None:
    store = InMemoryStateStore()
    flow, state = failing_jobs_flow()
    run_flow(flow, store)
    control = ControlPlane(store=store)

    control.retry(run_id="r1", stage="s", mode="unfinished")

    staged = store.snapshot(run_id="r1")
    assert staged.stages["s"].jobs["first"].status is StageStatus.SUCCEEDED
    assert staged.stages["s"].jobs["second"].status is StageStatus.PENDING
    assert staged.stages["s"].partial_state == {"first": True}

    state["fail"] = False
    engine = flow.build(store=store)
    try:
        assert engine.resume(run_id="r1").status is RunStatus.SUCCEEDED
    finally:
        engine.close()


def test_fastapi_retry_mode_parameter() -> None:
    pytest.importorskip("fastapi")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from crawlflow.control.fastapi import build_router

    store = InMemoryStateStore()
    flow, _ = failing_jobs_flow()
    run_flow(flow, store)
    api = FastAPI()
    api.include_router(build_router(control=ControlPlane(store=store)))
    client = TestClient(api)

    assert (
        client.post("/runs/r1/stages/s/retry", params={"mode": "everything"}).status_code
        == 400
    )

    accepted = client.post("/runs/r1/stages/s/retry", params={"mode": "all"})
    assert accepted.status_code == 202
    assert accepted.json()["status"] == "pending"
    assert store.snapshot(run_id="r1").stages["s"].partial_state is None


def test_stage_retry_skips_a_fully_succeeded_group() -> None:
    calls = {"left": 0, "right": 0, "bad": 0}

    def left(ctx: Any) -> None:
        calls["left"] += 1

    def right(ctx: Any) -> None:
        calls["right"] += 1

    def bad(ctx: Any) -> None:
        calls["bad"] += 1
        if calls["bad"] == 1:
            raise RuntimeError("boom")

    flow = Flow(
        name="f",
        entry=("s",),
        stages=[
            Stage(
                name="s",
                jobs=(
                    parallel(Job(left, name="left"), Job(right, name="right")),
                    Job(bad, name="bad"),
                ),
                retry=RetryPolicy(max_attempts=2),
            )
        ],
    )
    snapshot = run_flow(flow, InMemoryStateStore())

    assert snapshot.status is RunStatus.SUCCEEDED
    assert calls == {"left": 1, "right": 1, "bad": 2}


def test_stage_to_dict_round_trips_job_details() -> None:
    summary = JobSnapshot(name="leaf", status=StageStatus.SUCCEEDED, attempts=2)
    original = StageSnapshot(
        name="s", status=StageStatus.RUNNING, jobs={"leaf": summary}
    )
    original.partial_state = {"leaf": True}

    restored = stage_from_dict(stage_to_dict(original))

    assert restored.name == "s"
    assert restored.partial_state == {"leaf": True}
    assert restored.jobs["leaf"].status is StageStatus.SUCCEEDED
    assert restored.jobs["leaf"].attempts == 2


def test_control_retry_still_conflicts_on_a_live_run() -> None:
    store = InMemoryStateStore()
    flow, _ = failing_jobs_flow()
    run_flow(flow, store)
    assert store.claim_run(run_id="r1", owner="w1", lease=60.0)
    try:
        with pytest.raises(ConflictError, match="driven by 'w1'"):
            ControlPlane(store=store).retry(run_id="r1", stage="s", mode="all")
    finally:
        store.release_run(run_id="r1", owner="w1")

    assert store.snapshot(run_id="r1").stages["s"].partial_state == {"first": True}


# ---------------------------------------------------------------- validation


def test_job_plan_validation_errors() -> None:
    noop = Job(lambda ctx: None, name="noop")

    with pytest.raises(FlowConfigError, match="requires at least one job"):
        chain("f", Stage(name="s"))
    with pytest.raises(FlowConfigError, match="Job or ParallelGroup"):
        chain("f", Stage(name="s", jobs=(42,)))  # type: ignore[arg-type]
    with pytest.raises(FlowConfigError, match="empty parallel group"):
        chain("f", Stage(name="s", jobs=(ParallelGroup(jobs=()),)))
    with pytest.raises(FlowConfigError, match="parallel groups must contain Job"):
        chain("f", Stage(name="s", jobs=(ParallelGroup(jobs=(lambda ctx: None,)),)))
    with pytest.raises(FlowConfigError, match="non-empty name"):
        chain("f", Stage(name="s", jobs=(Job(lambda ctx: None, name=""),)))
    with pytest.raises(FlowConfigError, match="duplicate job name"):
        chain("f", Stage(name="s", jobs=(noop, Job(lambda ctx: None, name="noop"))))
    with pytest.raises(FlowConfigError, match="timeout must be positive"):
        chain("f", Stage(name="s", jobs=(Job(lambda ctx: None, name="j", timeout=0),)))
    with pytest.raises(FlowConfigError, match="retry must be a RetryPolicy"):
        chain("f", Stage(name="s", jobs=(Job(lambda ctx: None, name="j", retry="fast"),)))
    with pytest.raises(FlowConfigError, match="required must be a bool"):
        chain("f", Stage(name="s", jobs=(Job(lambda ctx: None, name="j", required=1),)))
    with pytest.raises(FlowConfigError, match="concurrency must be a positive integer"):
        chain("f", Stage(name="s", jobs=(noop,), concurrency=0))
    with pytest.raises(FlowConfigError, match="concurrency must be a positive integer"):
        chain("f", Stage(name="s", jobs=(noop,), concurrency=True))
    with pytest.raises(FlowConfigError, match="retry_unfinished must be a bool"):
        chain("f", Stage(name="s", jobs=(noop,), retry_unfinished="yes"))


def test_parallel_helper_validation() -> None:
    noop = Job(lambda ctx: None, name="noop")

    with pytest.raises(FlowConfigError, match="at least one job"):
        parallel()
    with pytest.raises(FlowConfigError, match="accepts Job instances"):
        parallel(noop, lambda ctx: None)  # type: ignore[arg-type]

    group = parallel(noop)
    assert isinstance(group, ParallelGroup)
    assert group.jobs == (noop,)


def test_stage_jobs_sequence_is_stored_as_a_tuple() -> None:
    noop = Job(lambda ctx: None, name="noop")

    stage_obj = Stage(name="s", jobs=[noop])

    assert isinstance(stage_obj.jobs, tuple)
    assert stage_obj.iter_jobs() == (noop,)


def test_single_step_can_be_the_whole_job_plan() -> None:
    noop = Job(lambda ctx: None, name="noop")

    single = Stage(name="single", jobs=noop)
    grouped = Stage(name="grouped", jobs=parallel(noop))

    assert single.iter_jobs() == (noop,)
    assert grouped.iter_jobs() == (noop,)


def test_class_body_parallel_group_can_be_the_job_plan() -> None:
    class Fetch(Stage[Any]):
        name = "fetch"

        @job(name="page_1")
        def page_1(self, ctx: Any) -> None:
            return None

        @job(name="page_2")
        def page_2(self, ctx: Any) -> None:
            return None

        jobs = parallel(page_1, page_2)

    stage_obj = Fetch()

    assert isinstance(stage_obj.jobs, tuple)
    assert [item.name for item in stage_obj.iter_jobs()] == ["page_1", "page_2"]

    snapshot = run_flow(chain("f", stage_obj), InMemoryStateStore())
    assert snapshot.status is RunStatus.SUCCEEDED


def test_job_snapshot_defaults() -> None:
    summary = JobSnapshot(name="j")

    assert summary.status is StageStatus.PENDING
    assert summary.attempts == 0
    assert summary.started_at is None
    assert repr(summary)
    assert repr(Job(lambda ctx: None, name="leaf")) == "Job('leaf')"


def test_parallel_group_worker_surfaces_unexpected_errors() -> None:
    def boom(ctx: Any) -> None:
        raise RuntimeError("boom")

    def other(ctx: Any) -> None:
        ctx.state["other"] = True

    hooks = Hooks()

    @hooks.on_error
    def strict_error(ctx: Any, error: BaseException) -> None:
        raise error

    hooks.strict = True
    group = parallel(
        Job(boom, name="boom", hooks=hooks),
        Job(other, name="other"),
    )
    flow = chain("f", Stage(name="s", jobs=(group,), concurrency=2))

    snapshot = run_flow(flow, InMemoryStateStore())
    assert snapshot.status is RunStatus.FAILED
    assert "boom" in (snapshot.stages["s"].error or "")
