from __future__ import annotations

from typing import Any

from helpers import chain

from crawlflow import (
    ControlPlane,
    Flow,
    InMemoryStateStore,
    RetryPolicy,
    RunStatus,
    StageStatus,
    stage,
)


def run_flow(flow: Flow[Any], run_id: str = "r1", state: dict[str, Any] | None = None) -> Any:
    store = InMemoryStateStore()
    engine = flow.build(store=store)
    try:
        snapshot = engine.run(run_id=run_id, initial_state=state)
    finally:
        engine.close()
    return store, snapshot


def test_loop_revisits_stage_until_it_stops() -> None:
    @stage(name="collect")
    def collect(ctx: Any) -> str | None:
        ctx.state["pages"] = ctx.state.get("pages", 0) + 1
        return "collect" if ctx.state["pages"] < 3 else None

    @stage(name="parse")
    def parse(ctx: Any) -> None:
        ctx.state["parsed"] = True

    _, snapshot = run_flow(chain("loop", collect, parse))
    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"pages": 3, "parsed": True}
    assert snapshot.stages["collect"].visits == 3
    assert snapshot.stages["collect"].attempts == 3
    assert snapshot.stages["collect"].status is StageStatus.SUCCEEDED


def test_unknown_branch_is_contract_error_without_retry() -> None:
    @stage(name="a", retry=RetryPolicy(max_attempts=3))
    def a(ctx: Any) -> str:
        return "nope"

    store, snapshot = run_flow(chain("bad_branch", a))
    assert snapshot.status is RunStatus.FAILED
    assert "unknown next stage" in (snapshot.error or "")
    assert snapshot.stages["a"].attempts == 1
    failed = [e for e in store.events(run_id="r1") if e.type.value == "stage_failed"]
    assert failed and failed[-1].data.get("contract") is True


def test_resume_after_retry_continues_loop() -> None:
    store = InMemoryStateStore()
    flaky = {"fail": True}
    seen: dict[str, str] = {}

    @stage(name="collect")
    def collect(ctx: Any) -> str | None:
        ctx.state["pages"] = ctx.state.get("pages", 0) + 1
        return "collect" if ctx.state["pages"] < 3 else None

    @stage(name="parse", retry=RetryPolicy(max_attempts=1))
    def parse(ctx: Any) -> None:
        if flaky["fail"]:
            raise RuntimeError("boom")
        snapshot = store.snapshot(run_id=ctx.run_id)
        seen["status"] = snapshot.status.value if snapshot is not None else "missing"
        ctx.state["parsed"] = True

    flow = chain("loop_resume", collect, parse)
    engine = flow.build(store=store)
    try:
        first = engine.run(run_id="r1")
        assert first.status is RunStatus.FAILED
        assert first.state == {"pages": 3}

        flaky["fail"] = False
        ControlPlane(store=store).retry(run_id="r1", stage="parse")
        resumed = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert resumed.status is RunStatus.SUCCEEDED
    assert resumed.state == {"pages": 3, "parsed": True}
    assert seen["status"] == "running"
    assert resumed.stages["collect"].visits == 3
