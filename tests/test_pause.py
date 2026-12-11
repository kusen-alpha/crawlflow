from __future__ import annotations

import threading
import time
from typing import Any

from helpers import chain, wait_until

from crawlflow import App, InMemoryStateStore, RunStatus, StageStatus, stage


def _status(store: InMemoryStateStore, run_id: str) -> RunStatus | None:
    snapshot = store.snapshot(run_id=run_id)
    return None if snapshot is None else snapshot.status


def _stage_status(store: InMemoryStateStore, run_id: str, stage: str) -> StageStatus | None:
    snapshot = store.snapshot(run_id=run_id)
    return None if snapshot is None else snapshot.stages[stage].status


def test_pause_at_stage_boundary_then_resume() -> None:
    started = threading.Event()

    @stage(name="first")
    def first(ctx: Any) -> None:
        started.set()
        time.sleep(0.1)
        ctx.state["first"] = True

    @stage(name="second")
    def second(ctx: Any) -> None:
        ctx.state["second"] = True

    @stage(name="third")
    def third(ctx: Any) -> None:
        ctx.state["third"] = True

    store = InMemoryStateStore()
    app = App(store=store, flows=[chain("slow", first, second, third)], workers=2)
    app.open()
    try:
        app.start(flow="slow", run_id="r1")
        assert started.wait(5.0)
        app.control.pause(run_id="r1")
        assert wait_until(lambda: _status(store, "r1") is RunStatus.PAUSED, timeout=5.0)

        snapshot = store.snapshot(run_id="r1")
        assert snapshot.stages["second"].status is StageStatus.PENDING
        assert "third" not in snapshot.state

        app.resume(run_id="r1")
        assert wait_until(lambda: _status(store, "r1") is RunStatus.SUCCEEDED, timeout=5.0)
    finally:
        app.close()

    assert store.snapshot(run_id="r1").state == {"first": True, "second": True, "third": True}


def test_cooperative_checkpoint_pauses_and_resumes() -> None:
    started = threading.Event()
    release = {"now": False}

    @stage(name="loop")
    def loop(ctx: Any) -> None:
        started.set()
        while True:
            ctx.checkpoint()
            ctx.state["ticks"] = ctx.state.get("ticks", 0) + 1
            if release["now"]:
                break
            time.sleep(0.01)
        ctx.state["done"] = True

    store = InMemoryStateStore()
    app = App(store=store, flows=[chain("loopy", loop)], workers=2)
    app.open()
    try:
        app.start(flow="loopy", run_id="r1")
        assert started.wait(5.0)
        app.control.pause(run_id="r1")
        assert wait_until(lambda: _status(store, "r1") is RunStatus.PAUSED, timeout=5.0)
        # the checkpoint raised: the stage went back to pending and discarded its work
        assert wait_until(
            lambda: _stage_status(store, "r1", "loop") is StageStatus.PENDING, timeout=5.0
        )
        assert "ticks" not in store.snapshot(run_id="r1").state

        release["now"] = True
        app.resume(run_id="r1")
        assert wait_until(lambda: _status(store, "r1") is RunStatus.SUCCEEDED, timeout=5.0)
    finally:
        app.close()

    snapshot = store.snapshot(run_id="r1")
    assert snapshot.state["done"] is True
    assert snapshot.state["ticks"] >= 1
