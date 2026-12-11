"""End-to-end acceptance: one simulated flow exercising the whole 0.3 model.

Covers, in a single run:
- a DAG with two parallel branches (``prepare`` / ``prepare2``);
- sub-run fan-out and concurrency (one ``grab`` child per item);
- a rate-limit policy shared across those sub-runs;
- pause -> inject state -> resume, where the injected value is consumed later;
- events pulled with a cursor (``after_seq``).

The data is synthetic; nothing here mirrors a real scraping target.
"""

from __future__ import annotations

import threading
import time
from typing import Any

from helpers import wait_until

from crawlflow import (
    App,
    EventType,
    Flow,
    InMemoryStateStore,
    Policy,
    RunStatus,
    StageStatus,
    stage,
)

MIN_INTERVAL = 0.05


def build_flows(
    gate: threading.Event,
    grab_starts: list[float],
    branch_times: dict[str, tuple[float, float]],
) -> tuple[Flow[Any], Flow[Any]]:
    @stage(name="grab")
    def grab(ctx: Any) -> None:
        grab_starts.append(time.monotonic())
        ctx.state["grabbed"] = ctx.state["item"]

    leaf = Flow(
        name="grab",
        entry=("grab",),
        stages=[grab],
        policies=[Policy(key="grab", min_interval=MIN_INTERVAL)],
    )

    @stage(name="wait_gate", next_stages=("prepare", "prepare2"))
    def wait_gate(ctx: Any) -> None:
        while not gate.is_set():
            ctx.checkpoint()
            time.sleep(0.005)
        ctx.state["opened"] = True

    @stage(name="prepare", next_stages=("fan",))
    def prepare(ctx: Any) -> None:
        start = time.monotonic()
        time.sleep(0.1)
        branch_times["prepare"] = (start, time.monotonic())
        ctx.state["prepared"] = True

    @stage(name="prepare2", next_stages=("fan",))
    def prepare2(ctx: Any) -> None:
        start = time.monotonic()
        time.sleep(0.1)
        branch_times["prepare2"] = (start, time.monotonic())
        ctx.state["prepared2"] = True

    @stage(
        name="fan",
        next_stages=("finish",),
    )
    def fan(ctx: Any) -> None:
        items = ctx.state["items"]
        run_ids = [ctx.spawn(flow="grab", state={"item": item}) for item in items]
        summaries = ctx.join(run_ids)
        failed = [
            summary.run_id
            for summary in summaries
            if summary.status is not RunStatus.SUCCEEDED
        ]
        if failed:
            raise RuntimeError(f"grab sub-runs failed: {failed}")
        ctx.state["outs"] = [summary.run_id for summary in summaries]

    @stage(name="finish")
    def finish(ctx: Any) -> None:
        ctx.state["finished"] = True

    pipeline = Flow(
        name="pipeline",
        entry=("wait_gate",),
        stages=[wait_gate, prepare, prepare2, fan, finish],
    )
    return leaf, pipeline


def test_simulation_flow_end_to_end() -> None:
    store = InMemoryStateStore()
    gate = threading.Event()
    grab_starts: list[float] = []
    branch_times: dict[str, tuple[float, float]] = {}
    leaf, pipeline = build_flows(gate, grab_starts, branch_times)

    app = App(store=store, flows=[leaf, pipeline], workers=4)
    app.open()
    try:
        app.start(flow="pipeline", run_id="acc")

        # Park the run inside wait_gate, then pause it from the control plane.
        assert wait_until(
            lambda: store.snapshot(run_id="acc").stages["wait_gate"].status
            is StageStatus.RUNNING
        )
        app.control.pause(run_id="acc")
        assert wait_until(lambda: store.snapshot(run_id="acc").status is RunStatus.PAUSED)
        assert wait_until(
            lambda: store.snapshot(run_id="acc").stages["wait_gate"].status
            is StageStatus.PENDING
        )

        # Inject the work list and release the gate, then resume.
        app.control.inject(run_id="acc", state={"items": [10, 20, 30]})
        gate.set()
        app.resume(run_id="acc")

        assert wait_until(
            lambda: store.snapshot(run_id="acc").status is RunStatus.SUCCEEDED,
            timeout=15,
        )
        children = app.control.children(run_id="acc")

        events = store.events(run_id="acc")
        pivot = events[len(events) // 2].seq
        store_tail = store.events(run_id="acc", after_seq=pivot)
        control_tail = app.control.events(run_id="acc", after_seq=pivot)
    finally:
        app.close()

    snapshot = store.snapshot(run_id="acc")
    assert snapshot is not None
    assert snapshot.state["finished"] is True
    assert snapshot.state["opened"] is True
    assert len(snapshot.state["outs"]) == 3

    # Two parallel branches actually overlapped in time.
    p_start, p_end = branch_times["prepare"]
    q_start, q_end = branch_times["prepare2"]
    assert max(p_start, q_start) < min(p_end, q_end)

    # Three sub-runs, all succeeded, each grabbed its own item.
    assert len(children) == 3
    assert all(child["status"] == RunStatus.SUCCEEDED.value for child in children)
    grabbed = {
        store.snapshot(run_id=child["run_id"]).state["grabbed"]  # type: ignore[union-attr]
        for child in children
    }
    assert grabbed == {10, 20, 30}

    # Rate limiting spaced the sub-runs at least MIN_INTERVAL apart.
    gaps = [b - a for a, b in zip(sorted(grab_starts), sorted(grab_starts)[1:], strict=False)]
    assert all(gap >= MIN_INTERVAL * 0.9 for gap in gaps), grab_starts

    # Event timeline includes the interventions and sub-run markers.
    kinds = [event.type for event in events]
    for expected in (
        EventType.RUN_PAUSED,
        EventType.STATE_INJECTED,
        EventType.RUN_RESUMED,
        EventType.SUB_RUN_STARTED,
        EventType.SUB_RUN_FINISHED,
        EventType.RUN_SUCCEEDED,
    ):
        assert expected in kinds, (expected, kinds)
    assert kinds.count(EventType.SUB_RUN_STARTED) == 3
    assert kinds.count(EventType.SUB_RUN_FINISHED) == 3

    # Cursor pull returns exactly the events after the given seq.
    assert [event.seq for event in store_tail] == [
        event.seq for event in events if event.seq > pivot
    ]
    assert [item["seq"] for item in control_tail] == [event.seq for event in store_tail]
