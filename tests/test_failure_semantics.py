from __future__ import annotations

from typing import Any

from helpers import link, stage

from crawlflow import (
    ControlPlane,
    EventType,
    Flow,
    InMemoryStateStore,
    Job,
    RunStatus,
    Stage,
    StageStatus,
    parallel,
)


def build_flow(failure: dict[str, bool]) -> Flow[dict[str, Any]]:
    @stage(name="root")
    def root(ctx: Any) -> None:
        ctx.state["root"] = True

    @stage(name="middle")
    def middle(ctx: Any) -> None:
        ctx.state["ok"] = True

    @stage(name="bad")
    def bad(ctx: Any) -> None:
        if failure["bad"]:
            raise RuntimeError("stage boom")
        ctx.state["bad"] = True

    @stage(name="tail")
    def tail(ctx: Any) -> None:
        ctx.state["tail"] = True

    return Flow(name="f", entry=link(root, middle, bad, tail))


def test_failure_keeps_completed_state_and_stops_later_stages() -> None:
    store = InMemoryStateStore()
    failure = {"bad": True}
    engine = build_flow(failure).build(store=store)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert "stage boom" in (snapshot.error or "")
    # completed stages kept their committed state
    assert snapshot.stages["middle"].status is StageStatus.SUCCEEDED
    assert snapshot.stages["middle"].visits == 1
    assert snapshot.state == {"root": True, "ok": True}
    # the failed stage and later stages did not proceed
    assert snapshot.stages["bad"].status is StageStatus.FAILED
    assert snapshot.stages["tail"].status is StageStatus.PENDING
    assert snapshot.stages["tail"].visits == 0

    failed_events = [
        event
        for event in store.events(run_id="r1")
        if event.type is EventType.STAGE_FAILED
    ]
    assert [event.stage for event in failed_events] == ["bad"]


def test_retry_reruns_only_failed_stage() -> None:
    store = InMemoryStateStore()
    failure = {"bad": True}
    engine = build_flow(failure).build(store=store)
    try:
        assert engine.run(run_id="r1").status is RunStatus.FAILED

        failure["bad"] = False
        ControlPlane(store=store).retry(run_id="r1", stage="bad")
        snapshot = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"root": True, "ok": True, "bad": True, "tail": True}
    # earlier stages were not re-run
    assert snapshot.stages["root"].visits == 1
    assert snapshot.stages["middle"].visits == 1
    assert snapshot.stages["bad"].visits == 2
    assert snapshot.stages["tail"].visits == 1


def test_retry_single_job_keeps_other_failures() -> None:
    import threading

    barrier = threading.Barrier(2)
    flags = {"a": True, "b": True}
    calls = {"a": 0, "b": 0}

    def first(ctx: Any) -> None:
        calls["a"] += 1
        if flags["a"]:
            barrier.wait(timeout=5)
            raise RuntimeError("a boom")
        ctx.state["a"] = True

    def optional(ctx: Any) -> None:
        calls["b"] += 1
        if flags["b"]:
            barrier.wait(timeout=5)
            raise RuntimeError("b boom")
        ctx.state["b"] = True

    flow = Flow(
        name="f",
        entry=Stage(
            name="s",
            jobs=(
                parallel(
                    Job(first, name="a"),
                    Job(optional, name="b", on_error="skip"),
                ),
            ),
        ),
    )
    store = InMemoryStateStore()
    engine = flow.build(store=store)
    try:
        failed = engine.run(run_id="r1")
        assert failed.status is RunStatus.FAILED
        assert failed.stages["s"].status is StageStatus.FAILED
        assert failed.stages["s"].jobs["a"].status is StageStatus.FAILED
        assert failed.stages["s"].jobs["b"].status is StageStatus.FAILED

        control = ControlPlane(store=store)
        flags["b"] = False
        control.retry(run_id="r1", stage="s", job="b")
        still_failed = engine.resume(run_id="r1")

        assert still_failed.status is RunStatus.FAILED
        record = still_failed.stages["s"]
        assert record.status is StageStatus.FAILED
        assert "a boom" in (record.error or "")
        assert record.jobs["a"].status is StageStatus.FAILED
        assert record.jobs["a"].attempts == 1
        assert record.jobs["b"].status is StageStatus.SUCCEEDED
        assert record.jobs["b"].attempts == 2

        flags["a"] = False
        control.retry(run_id="r1", stage="s", job="a")
        succeeded = engine.resume(run_id="r1")

        assert succeeded.status is RunStatus.SUCCEEDED
        final = succeeded.stages["s"]
        assert final.status is StageStatus.SUCCEEDED
        assert final.jobs["a"].status is StageStatus.SUCCEEDED
        assert final.jobs["a"].attempts == 2
        assert final.jobs["b"].status is StageStatus.SUCCEEDED
        assert final.jobs["b"].attempts == 2
        assert succeeded.state == {"a": True, "b": True}
    finally:
        engine.close()
