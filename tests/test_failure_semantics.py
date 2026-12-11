from __future__ import annotations

from typing import Any

from crawlflow import (
    ControlPlane,
    EventType,
    Flow,
    InMemoryStateStore,
    RetryPolicy,
    RunStatus,
    StageStatus,
    stage,
)


def build_flow(failure: dict[str, bool]) -> Flow[dict[str, Any]]:
    @stage(name="root", next_stages=("branch_ok", "branch_bad"))
    def root(ctx: Any) -> None:
        ctx.state["root"] = True

    @stage(name="branch_ok")
    def branch_ok(ctx: Any) -> None:
        ctx.state["ok"] = True

    @stage(name="branch_bad", next_stages=("tail",), retry=RetryPolicy(max_attempts=1))
    def branch_bad(ctx: Any) -> None:
        if failure["bad"]:
            raise RuntimeError("branch boom")
        ctx.state["bad"] = True

    @stage(name="tail")
    def tail(ctx: Any) -> None:
        ctx.state["tail"] = True

    return Flow(name="f", entry=("root",), stages=[root, branch_ok, branch_bad, tail])


def test_failure_keeps_parallel_branch_and_skips_downstream() -> None:
    store = InMemoryStateStore()
    failure = {"bad": True}
    engine = build_flow(failure).build(store=store)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert "branch boom" in (snapshot.error or "")
    # the sibling branch ran to completion and kept its state
    assert snapshot.stages["branch_ok"].status is StageStatus.SUCCEEDED
    assert snapshot.stages["branch_ok"].visits == 1
    assert snapshot.state == {"root": True, "ok": True}
    # the failed branch and its descendant did not run
    assert snapshot.stages["branch_bad"].status is StageStatus.FAILED
    assert snapshot.stages["tail"].status is StageStatus.PENDING
    assert snapshot.stages["tail"].visits == 0

    failed_events = [
        event
        for event in store.events(run_id="r1")
        if event.type is EventType.STAGE_FAILED
    ]
    assert [event.stage for event in failed_events] == ["branch_bad"]


def test_retry_reruns_only_failed_branch() -> None:
    store = InMemoryStateStore()
    failure = {"bad": True}
    engine = build_flow(failure).build(store=store)
    try:
        assert engine.run(run_id="r1").status is RunStatus.FAILED

        failure["bad"] = False
        ControlPlane(store=store).retry(run_id="r1", stage="branch_bad")
        snapshot = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"root": True, "ok": True, "bad": True, "tail": True}
    # root and the sibling branch were not re-run
    assert snapshot.stages["root"].visits == 1
    assert snapshot.stages["branch_ok"].visits == 1
    assert snapshot.stages["branch_bad"].visits == 2
    assert snapshot.stages["branch_bad"].attempts == 2
    assert snapshot.stages["tail"].visits == 1
