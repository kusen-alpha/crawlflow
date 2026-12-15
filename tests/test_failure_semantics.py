from __future__ import annotations

from typing import Any

from helpers import link

from crawlflow import (
    ControlPlane,
    EventType,
    Flow,
    InMemoryStateStore,
    RunStatus,
    StageStatus,
    stage,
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
