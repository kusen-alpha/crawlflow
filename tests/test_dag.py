from __future__ import annotations

import threading
import time
from typing import Any

import pytest
from helpers import chain

from crawlflow import Flow, FlowConfigError, InMemoryStateStore, RunStatus, StageStatus, stage


def run_flow(flow: Flow[Any], run_id: str = "r1") -> Any:
    store = InMemoryStateStore()
    engine = flow.build(store=store)
    try:
        return engine.run(run_id=run_id)
    finally:
        engine.close()


def test_dependencies_come_from_next_stages() -> None:
    @stage(name="a", next_stages=("b",))
    def a(ctx: Any) -> None: ...

    @stage(name="b")
    def b(ctx: Any) -> None: ...

    @stage(name="detached")
    def detached(ctx: Any) -> None: ...

    flow = Flow(name="f", entry=("a",), stages=[a, b, detached])
    assert flow.dependencies("a") == ()
    assert flow.dependencies("b") == ("a",)
    assert flow.dependencies("detached") == ()
    assert flow.descendants("a") == frozenset({"a", "b"})
    assert flow.ancestors("b") == frozenset({"a"})
    assert flow.unused == frozenset({"detached"})


def test_diamond_schedules_parallel_branches_then_join() -> None:
    @stage(name="a", next_stages=("b", "c"))
    def a(ctx: Any) -> None:
        ctx.state["a"] = True

    @stage(name="b", next_stages=("d",))
    def b(ctx: Any) -> None:
        ctx.state["b"] = True

    @stage(name="c", next_stages=("d",))
    def c(ctx: Any) -> None:
        ctx.state["c"] = True

    @stage(name="d")
    def d(ctx: Any) -> None:
        ctx.state["d"] = True

    snapshot = run_flow(Flow(name="diamond", entry=("a",), stages=[a, b, c, d]))
    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"a": True, "b": True, "c": True, "d": True}


def test_independent_stages_run_concurrently() -> None:
    def make(name: str) -> Any:
        @stage(name=name)
        def slow(ctx: Any) -> None:
            time.sleep(0.2)

        return slow

    flow = Flow(name="parallel", entry=("a", "b", "c"), stages=[make("a"), make("b"), make("c")])
    started = time.monotonic()
    snapshot = run_flow(flow)
    elapsed = time.monotonic() - started

    assert snapshot.status is RunStatus.SUCCEEDED
    assert elapsed < 0.55, f"three 0.2s stages took {elapsed:.2f}s, expected overlap"


def test_unknown_next_stage_rejected() -> None:
    @stage(name="a", next_stages=("ghost",))
    def a(ctx: Any) -> None: ...

    with pytest.raises(FlowConfigError, match="unknown next stage"):
        Flow(name="f", entry=("a",), stages=[a])


def test_cycle_rejected() -> None:
    @stage(name="a", next_stages=("b",))
    def a(ctx: Any) -> None: ...

    @stage(name="b", next_stages=("a",))
    def b(ctx: Any) -> None: ...

    with pytest.raises(FlowConfigError, match="cycle"):
        Flow(name="f", entry=("a",), stages=[a, b])


def test_parallel_stages_may_write_the_same_key() -> None:
    @stage(name="a")
    def a(ctx: Any) -> None:
        ctx.state["x"] = 1

    @stage(name="b")
    def b(ctx: Any) -> None:
        ctx.state["x"] = 2

    snapshot = run_flow(Flow(name="f", entry=("a", "b"), stages=[a, b]))
    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state["x"] in (1, 2)


def test_unused_stages_are_skipped_at_creation_and_never_run() -> None:
    calls: list[str] = []

    @stage(name="a")
    def a(ctx: Any) -> None:
        calls.append("a")

    @stage(name="detached")
    def detached(ctx: Any) -> None:
        calls.append("detached")

    snapshot = run_flow(Flow(name="f", entry=("a",), stages=[a, detached]))
    assert snapshot.status is RunStatus.SUCCEEDED
    assert calls == ["a"]
    record = snapshot.stages["detached"]
    assert record.status is StageStatus.SKIPPED
    assert record.error == "unused: not reachable from entry"


def test_next_limit_caps_fan_out_concurrency() -> None:
    lock = threading.Lock()
    active = 0
    peak = 0

    def make(name: str) -> Any:
        @stage(name=name)
        def slow(ctx: Any) -> None:
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            time.sleep(0.15)
            with lock:
                active -= 1

        return slow

    root = stage(name="root", next_stages=("b", "c", "d"), next_limit=2)(lambda ctx: None)
    flow = Flow(
        name="fan", entry=("root",), stages=[root, make("b"), make("c"), make("d")]
    )
    snapshot = run_flow(flow)

    assert snapshot.status is RunStatus.SUCCEEDED
    assert peak == 2, f"next_limit=2 should cap fan-out, observed {peak}"


def test_branch_into_unused_stage_is_a_contract_error() -> None:
    @stage(name="a")
    def a(ctx: Any) -> str:
        return "detached"

    @stage(name="detached")
    def detached(ctx: Any) -> None: ...

    snapshot = run_flow(Flow(name="f", entry=("a",), stages=[a, detached]))
    assert snapshot.status is RunStatus.FAILED
    assert "unused next stage 'detached'" in (snapshot.error or "")


def test_linear_flow_helper_chains_stages() -> None:
    seen: list[str] = []

    @stage(name="first")
    def first(ctx: Any) -> None:
        seen.append("first")

    @stage(name="second")
    def second(ctx: Any) -> None:
        seen.append("second")

    snapshot = run_flow(chain("linear", first, second))
    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {}
    assert seen == ["first", "second"]
