from __future__ import annotations

import threading
import time
from typing import Any

import pytest

from crawlflow import (
    App,
    EventType,
    Flow,
    InMemoryStateStore,
    Job,
    Stage,
)
from crawlflow.engine import Engine, _RuntimeScope


def _cleanup_flow() -> tuple[Flow[Any], list[str]]:
    log: list[str] = []

    def body(ctx: Any) -> None:
        class Res:
            pass

        obj = ctx.acquire("res", Res, dispose=lambda _r: log.append("dispose"))
        ctx.acquire("res", Res, dispose=lambda _r: log.append("dispose-again"))
        ctx.on_cleanup(lambda: log.append("cleanup1"))
        ctx.on_cleanup(lambda: log.append("cleanup2"))
        ctx.state["ok"] = obj is not None

    stage_obj = Stage(name="s", jobs=(Job(body, name="j"),), hooks=None)
    flow = Flow(name="c", entry=stage_obj)
    return flow, log


def test_cleanup_lifo_on_terminal() -> None:
    flow, log = _cleanup_flow()
    store = InMemoryStateStore()
    engine = flow.build(store=store)
    snap = engine.run(run_id="r1")
    assert snap.status.value == "succeeded"
    assert log == ["cleanup2", "cleanup1", "dispose"]
    engine.close()
    assert log == ["cleanup2", "cleanup1", "dispose"]


def test_cleanup_failure_does_not_override_run() -> None:
    def bad() -> None:
        raise RuntimeError("boom")

    def body(ctx: Any) -> None:
        ctx.on_cleanup(bad)
        ctx.on_cleanup(lambda: None)
        ctx.state["ok"] = True

    flow = Flow(name="c", entry=Stage(name="s", jobs=(Job(body),)))
    store = InMemoryStateStore()
    snap = flow.build(store=store).run(run_id="r1")
    assert snap.status.value == "succeeded"
    events = [e for e in store.events(run_id="r1") if e.type is EventType.CLEANUP_FAILED]
    assert len(events) == 1
    assert "boom" in events[0].data["error"]


def test_cleanup_kept_across_pause_and_cancel_closes_scope() -> None:
    log: list[str] = []
    ready = threading.Event()

    def body(ctx: Any) -> None:
        ctx.acquire("res", object, dispose=lambda _r: log.append("dispose"))
        ready.set()
        while True:
            ctx.checkpoint()
            time.sleep(0.01)

    flow = Flow(name="c", entry=Stage(name="s", jobs=(Job(body),)))
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="c", run_id="r1")
        assert ready.wait(2)
        app.control.pause(run_id="r1")
        deadline = time.time() + 3
        while time.time() < deadline:
            snapshot = store.snapshot(run_id="r1")
            if snapshot and snapshot.status.value == "paused":
                break
            time.sleep(0.02)
        assert store.snapshot(run_id="r1").status.value == "paused"
        assert log == []
        app.control.cancel(run_id="r1")
        assert store.snapshot(run_id="r1").status.value == "cancelled"
        assert log == ["dispose"]
    finally:
        app.close()


def test_runtime_scope_late_cleanup_and_closed_close() -> None:
    scope = _RuntimeScope()
    log: list[str] = []
    scope.on_cleanup(lambda: log.append("first"))
    scope.on_cleanup(lambda: log.append("second"))
    assert scope.close() == []
    assert log == ["second", "first"]
    scope.on_cleanup(lambda: log.append("immediate"))
    assert log == ["second", "first", "immediate"]
    assert scope.close() == []


def test_close_run_scope_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    flow = Flow(
        name="c", entry=Stage(name="s", jobs=(Job(lambda ctx: None),))
    )
    engine = Engine(flow=flow, store=InMemoryStateStore())
    try:
        # Missing scope is a no-op.
        engine.close_run_scope("missing")
        # emit=False closes the scope and suppresses the event.
        scope = engine._scope_for("r1")
        scope.on_cleanup(lambda: (_ for _ in ()).throw(RuntimeError("bad cleanup")))
        engine.close_run_scope("r1", emit=False)
        # A failing emit is swallowed after logging.
        engine.create(run_id="r2")
        scope = engine._scope_for("r2")
        scope.on_cleanup(lambda: (_ for _ in ()).throw(RuntimeError("bad cleanup")))

        def explode(**_: Any) -> None:
            raise RuntimeError("cannot emit")

        monkeypatch.setattr(engine, "_emit", explode)
        engine.close_run_scope("r2")
        assert "r2" not in engine._scopes
    finally:
        engine.close()


def test_engine_close_closes_open_scopes() -> None:
    log: list[str] = []
    flow = Flow(name="c", entry=Stage(name="s", jobs=(Job(lambda ctx: None),)))
    store = InMemoryStateStore()
    engine = flow.build(store=store)
    engine.create(run_id="open")
    engine._scope_for("open").on_cleanup(lambda: log.append("closed"))
    assert log == []
    engine.close()
    assert log == ["closed"]
    # Closing a closed engine is harmless; executor already shut down.
    engine.close()
