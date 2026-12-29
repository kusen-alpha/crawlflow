"""End-to-end acceptance: one simulated flow exercising the 0.7 model.

Covers, in a single run:
- a linear sequence of stages (wait_gate -> prepare -> grab_* -> finish);
- a parallel job group inside ``prepare`` that overlaps in time;
- a rate-limit policy shared across the ``grab_*`` stages;
- pause -> inject state -> resume, where the injected value is consumed later;
- events pulled with a cursor (``after_seq``).

The data is synthetic; nothing here mirrors a real scraping target.
"""

from __future__ import annotations

import os
import threading
import time
from typing import Any

from helpers import link, stage, wait_until

from crawlflow import (
    App,
    EventType,
    Flow,
    InMemoryStateStore,
    Job,
    Policy,
    RunStatus,
    Stage,
    StageStatus,
    parallel,
)

MIN_INTERVAL = 0.05


def build_flows(
    gate: threading.Event,
    grab_starts: list[float],
    branch_times: dict[str, tuple[float, float]],
) -> Flow[Any]:
    @stage(name="wait_gate")
    def wait_gate(ctx: Any) -> None:
        while not gate.is_set():
            ctx.checkpoint()
            time.sleep(0.005)
        ctx.state["opened"] = True

    def branch(name: str) -> Any:
        def run(ctx: Any) -> None:
            start = time.monotonic()
            time.sleep(0.1)
            branch_times[name] = (start, time.monotonic())
            ctx.state[f"prepared_{name}"] = True

        return run

    prepare = Stage(
        name="prepare",
        jobs=(
            parallel(
                Job(branch("a"), name="a"),
                Job(branch("b"), name="b"),
                max_workers=2,
            )
        ),
    )

    def make_grab(index: int) -> Stage[Any]:
        def grab(ctx: Any) -> None:
            grab_starts.append(time.monotonic())
            item = ctx.state["items"][index]
            ctx.state.setdefault("outs", []).append(item)

        return Stage(
            name=f"grab_{index}",
            jobs=(Job(grab, name="grab"),),
            policies=(Policy(key="grab", min_interval=MIN_INTERVAL),),
        )

    @stage(name="finish")
    def finish(ctx: Any) -> None:
        ctx.state["finished"] = True

    return Flow(
        name="pipeline",
        entry=link(
            wait_gate,
            prepare,
            *(make_grab(index) for index in range(3)),
            finish,
        ),
    )


def test_simulation_flow_end_to_end() -> None:
    store = InMemoryStateStore()
    gate = threading.Event()
    grab_starts: list[float] = []
    branch_times: dict[str, tuple[float, float]] = {}
    pipeline = build_flows(gate, grab_starts, branch_times)

    app = App(store=store, flows=[pipeline], workers=4)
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
        assert wait_until(
            lambda: any(
                event.type is EventType.RUN_SUCCEEDED
                for event in store.events(run_id="acc")
            ),
            timeout=15,
        )

        events = store.events(run_id="acc")
        pivot = events[len(events) // 2].seq
        store_tail = store.events(run_id="acc", after_seq=pivot)
        control_tail = app.control.events_page(
            run_id="acc", after_seq=pivot, limit=1000
        )["items"]
    finally:
        app.close()

    snapshot = store.snapshot(run_id="acc")
    assert snapshot is not None
    assert snapshot.state["finished"] is True
    assert snapshot.state["opened"] is True
    assert snapshot.state["outs"] == [10, 20, 30]

    # Two parallel jobs in the same stage actually overlapped in time.
    a_start, a_end = branch_times["a"]
    b_start, b_end = branch_times["b"]
    assert max(a_start, b_start) < min(a_end, b_end)

    # Rate limiting spaced consecutive grab stages at least MIN_INTERVAL apart.
    assert len(grab_starts) == 3
    gaps = [
        b - a
        for a, b in zip(sorted(grab_starts), sorted(grab_starts)[1:], strict=False)
    ]
    assert all(gap >= MIN_INTERVAL * 0.9 for gap in gaps), grab_starts

    # Event timeline includes the interventions.
    kinds = [event.type for event in events]
    for expected in (
        EventType.RUN_PAUSED,
        EventType.STATE_INJECTED,
        EventType.RUN_RESUMED,
        EventType.RUN_SUCCEEDED,
    ):
        assert expected in kinds, (expected, kinds)

    # Cursor pull returns exactly the events after the given seq.
    assert [event.seq for event in store_tail] == [
        event.seq for event in events if event.seq > pivot
    ]
    assert [item["seq"] for item in control_tail] == [event.seq for event in store_tail]


def _accept06_wait(ctx: Any) -> None:
    ctx.state["approval"] = ctx.wait("approve", timeout=10.0)


def _accept06_process(ctx: Any) -> None:
    path = ctx.state["cleanup_path"]

    def open_handle() -> Any:
        handle = open(path, "a", encoding="utf-8")  # noqa: SIM115
        handle.write("opened;")
        return handle

    def dispose_handle(handle: Any) -> None:
        handle.write("closed")
        handle.close()

    ctx.acquire("handle", open_handle, dispose=dispose_handle)
    ctx.emit("accept06.process", {"pid": os.getpid()})
    ctx.state["pid"] = os.getpid()


def test_060_capabilities_end_to_end(tmp_path: Any) -> None:
    cleanup_path = tmp_path / "cleanup.txt"
    wait_stage = Stage(
        name="wait",
        jobs=(Job(_accept06_wait, name="gate"),),
    )
    process_stage = Stage(
        name="process",
        jobs=(Job(_accept06_process, name="iso"),),
    )
    wait_stage.next_stages = parallel(process_stage, executor="process", max_workers=1)
    flow = Flow(
        name="accept06",
        entry=wait_stage,
    )
    store = InMemoryStateStore()
    app = App(
        store=store,
        flows=[flow],
        workers=2,
        poll_interval=0.02,
        max_active_runs=1,
        label_limits={"tenant:tax": 1},
    )
    app.open()
    try:
        started = app.start(
            flow="accept06",
            run_id="acc06",
            state={"cleanup_path": str(cleanup_path)},
            labels={"tenant": "tax", "kind": "invoice"},
            priority=3,
            delay=0.05,
        )
        assert started.status is RunStatus.QUEUED
        assert wait_until(
            lambda: store.snapshot(run_id="acc06").status is RunStatus.WAITING,
            timeout=5,
        )
        waiting = store.snapshot(run_id="acc06")
        assert waiting is not None
        assert waiting.labels == {"tenant": "tax", "kind": "invoice"}
        assert waiting.priority == 3
        assert waiting.waits[0].name == "approve"

        signaled = app.control.signal_receipt(run_id="acc06", name="approve", payload="ok")
        assert signaled["run_id"] == "acc06"
        assert wait_until(
            lambda: store.snapshot(run_id="acc06").status is RunStatus.SUCCEEDED,
            timeout=15,
        )
        queried = app.control.runs_page(labels={"tenant": "tax", "kind": "invoice"})["items"]
        detail = app.control.run(run_id="acc06")
    finally:
        app.close()

    snapshot = store.snapshot(run_id="acc06")
    assert snapshot is not None
    assert snapshot.state["approval"] == "ok"
    assert snapshot.state["pid"] != os.getpid()
    assert cleanup_path.read_text(encoding="utf-8") == "opened;closed"
    assert [item["run_id"] for item in queried] == ["acc06"]
    assert detail["labels"] == {"tenant": "tax", "kind": "invoice"}
    assert detail["priority"] == 3
    events = store.events(run_id="acc06")
    kinds = [event.type for event in events]
    for expected in (
        EventType.RUN_QUEUED,
        EventType.RUN_WAITING,
        EventType.SIGNAL_RECEIVED,
        EventType.CUSTOM,
        EventType.RUN_SUCCEEDED,
    ):
        assert expected in kinds, (expected, kinds)
    custom = [
        event
        for event in events
        if event.type is EventType.CUSTOM
        and event.data["name"] == "accept06.process"
    ]
    assert len(custom) == 1
    assert custom[0].data["payload"]["pid"] == snapshot.state["pid"]
