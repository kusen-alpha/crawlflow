from __future__ import annotations

import time
from typing import Any

import pytest
from helpers import chain, make_snapshot, wait_until

from crawlflow import (
    App,
    Command,
    CommandKind,
    CommandStatus,
    ConflictError,
    EventType,
    Executor,
    Flow,
    FlowConfigError,
    InMemoryStateStore,
    RunExistsError,
    RunNotFoundError,
    RunStatus,
    SubRunError,
    stage,
)
from crawlflow.worker import claim_and_run


def quick_flow(name: str = "quick") -> Flow[dict[str, Any]]:
    @stage(name="one")
    def one(ctx: Any) -> None:
        ctx.state["one"] = True

    @stage(name="two")
    def two(ctx: Any) -> None:
        ctx.state["two"] = True

    return chain(name, one, two)


def slow_flow(delay: float = 0.2) -> Flow[dict[str, Any]]:
    @stage(name="slow1")
    def slow1(ctx: Any) -> None:
        time.sleep(delay)

    @stage(name="slow2")
    def slow2(ctx: Any) -> None:
        time.sleep(delay)

    @stage(name="slow3")
    def slow3(ctx: Any) -> None:
        time.sleep(delay)

    return chain("slow", slow1, slow2, slow3)


def wait_status(app_obj: App, run_id: str, wanted: RunStatus, timeout: float = 5.0) -> Any:
    deadline = time.time() + timeout
    while time.time() < deadline:
        snapshot = app_obj.store.snapshot(run_id=run_id)
        if snapshot is not None and snapshot.status is wanted:
            return snapshot
        time.sleep(0.02)
    raise AssertionError(f"run {run_id!r} did not reach {wanted.value}")


def _wait_for(predicate: Any, timeout: float = 5.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition was not met in time")


def test_app_requires_open() -> None:
    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()])
    with pytest.raises(RuntimeError):
        app_obj.start(flow="quick")


def test_app_start_runs_and_rejects_duplicate() -> None:
    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()])
    app_obj.open()
    try:
        snapshot = app_obj.start(flow="quick", run_id="r1")
        assert snapshot.run_id == "r1"
        done = wait_status(app_obj, "r1", RunStatus.SUCCEEDED)
        assert done.state == {"one": True, "two": True}
        with pytest.raises(RunExistsError):
            app_obj.start(flow="quick", run_id="r1")
        with pytest.raises(FlowConfigError):
            app_obj.start(flow="unknown")
        assert app_obj.flows() == ["quick"]
    finally:
        app_obj.close()


def test_fresh_start_emits_no_resume_event() -> None:
    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()])
    app_obj.open()
    try:
        app_obj.start(flow="quick", run_id="fresh-1")
        wait_status(app_obj, "fresh-1", RunStatus.SUCCEEDED)
        types = [event.type for event in app_obj.store.events(run_id="fresh-1")]
        assert EventType.RUN_STARTED in types
        assert EventType.RUN_RESUMED not in types
    finally:
        app_obj.close()


def test_app_recovers_run_left_running() -> None:
    store = InMemoryStateStore()
    flow = quick_flow()
    engine = flow.build(store=store)
    engine.create(run_id="crash-1")
    engine.close()

    app_obj = App(store=store, flows=[flow])
    app_obj.open()
    try:
        done = wait_status(app_obj, "crash-1", RunStatus.SUCCEEDED)
        assert done.state == {"one": True, "two": True}
    finally:
        app_obj.close()


def test_cancel_then_resume() -> None:
    app_obj = App(store=InMemoryStateStore(), flows=[slow_flow()])
    app_obj.open()
    try:
        app_obj.start(flow="slow", run_id="c1")
        _wait_for(
            lambda: any(
                event.type is EventType.STAGE_STARTED
                for event in app_obj.store.events(run_id="c1")
            )
        )
        app_obj.control.cancel(run_id="c1")
        wait_status(app_obj, "c1", RunStatus.CANCELLED)
        app_obj.resume(run_id="c1")
        wait_status(app_obj, "c1", RunStatus.SUCCEEDED)
        types = [event.type for event in app_obj.store.events(run_id="c1")]
        assert EventType.RUN_RESUMED in types
    finally:
        app_obj.close()


def test_resume_rejects_run_that_is_still_executing() -> None:
    app_obj = App(store=InMemoryStateStore(), flows=[slow_flow(delay=2.0)])
    app_obj.open()
    try:
        app_obj.start(flow="slow", run_id="busy-1")
        _wait_for(
            lambda: any(
                event.type is EventType.STAGE_STARTED
                for event in app_obj.store.events(run_id="busy-1")
            )
        )
        app_obj.control.cancel(run_id="busy-1")
        with pytest.raises(ConflictError):
            app_obj._await_idle(run_id="busy-1", timeout=0.1)
        wait_status(app_obj, "busy-1", RunStatus.CANCELLED)
    finally:
        app_obj.close()


def test_claim_renews_lease_while_running() -> None:
    store = InMemoryStateStore(command_lease=0.2)
    flow = quick_flow()
    engine = flow.build(store=store)
    engine.create(run_id="lease-1")
    engine.close()
    store.enqueue_command(run_id="lease-1", kind=CommandKind.START)

    observed: dict[str, Any] = {}

    def runner(command: Any) -> None:
        time.sleep(0.5)
        observed["other"] = store.claim_command(worker_id="other")

    claim_and_run(store=store, worker_id="w1", runner=runner)
    assert observed["other"] is None


def test_app_router_start_flows_and_errors() -> None:
    pytest.importorskip("fastapi")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()])
    app_obj.open()
    try:
        api = FastAPI()
        api.include_router(app_obj.router())
        client = TestClient(api)

        flows = client.get("/flows")
        assert flows.status_code == 200
        assert flows.json() == {"flows": ["quick"]}

        started = client.post("/runs", json={"flow": "quick", "run_id": "http-1"})
        assert started.status_code == 202
        assert started.json()["run_id"] == "http-1"
        wait_status(app_obj, "http-1", RunStatus.SUCCEEDED)

        duplicate = client.post("/runs", json={"flow": "quick", "run_id": "http-1"})
        assert duplicate.status_code == 409

        unknown = client.post("/runs", json={"flow": "missing"})
        assert unknown.status_code == 404

        listed = client.get("/runs")
        assert listed.status_code == 200
        assert listed.json()[0]["run_id"] == "http-1"
    finally:
        app_obj.close()


# --------------------------------------------------------------- construction


def test_app_rejects_invalid_construction_arguments() -> None:
    store = InMemoryStateStore()
    flows = [quick_flow()]

    with pytest.raises(ValueError, match="workers must be >= 1"):
        App(store=store, flows=flows, workers=0)
    with pytest.raises(ValueError, match="poll_interval must be > 0"):
        App(store=store, flows=flows, poll_interval=0.0)
    with pytest.raises(ValueError, match="run_lease must be > 0 or None"):
        App(store=store, flows=flows, run_lease=0.0)


def test_app_exposes_the_executor_it_was_given() -> None:
    borrowed = Executor(max_workers=2)
    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()], executor=borrowed)
    try:
        assert app_obj.executor is borrowed
        assert app_obj.store is not None
        assert app_obj.control is not None
    finally:
        app_obj.close()
        borrowed.shutdown(wait=True)


def test_app_notifies_every_on_event_listener() -> None:
    first: list[Any] = []
    second: list[Any] = []
    app_obj = App(
        store=InMemoryStateStore(),
        flows=[quick_flow()],
        on_event=[first.append, second.append],
        poll_interval=0.02,
    )
    app_obj.open()
    try:
        app_obj.start(flow="quick", run_id="ev-1")
        wait_status(app_obj, "ev-1", RunStatus.SUCCEEDED)
        assert wait_until(
            lambda: any(event.type is EventType.RUN_SUCCEEDED for event in first),
            timeout=20.0,
        )
        assert wait_until(
            lambda: any(event.type is EventType.RUN_SUCCEEDED for event in second),
            timeout=20.0,
        )
    finally:
        app_obj.close()

    assert [event.type for event in first] == [event.type for event in second]


# ------------------------------------------------------------------ lifecycle


def test_open_twice_is_rejected() -> None:
    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()], poll_interval=0.02)
    app_obj.open()
    try:
        with pytest.raises(RuntimeError, match="already open"):
            app_obj.open()
    finally:
        app_obj.close()


def test_app_works_as_a_context_manager() -> None:
    store = InMemoryStateStore()
    with App(store=store, flows=[quick_flow()], poll_interval=0.02) as app_obj:
        app_obj.start(flow="quick", run_id="ctx-1")
        wait_status(app_obj, "ctx-1", RunStatus.SUCCEEDED)

    with pytest.raises(RuntimeError, match="not open"):
        app_obj.start(flow="quick", run_id="ctx-2")


def test_close_leaves_a_borrowed_executor_usable() -> None:
    executor = Executor(max_workers=2)
    app_obj = App(
        store=InMemoryStateStore(),
        flows=[quick_flow()],
        executor=executor,
        poll_interval=0.02,
    )
    app_obj.open()
    try:
        app_obj.start(flow="quick", run_id="borrowed-1")
        wait_status(app_obj, "borrowed-1", RunStatus.SUCCEEDED)
    finally:
        app_obj.close()

    # the host still owns the pool, so it must still accept work after close()
    executor.submit(lambda: None).result(timeout=20.0)
    executor.shutdown(wait=True)


def test_resume_rejects_unknown_and_finished_runs() -> None:
    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()], poll_interval=0.02)
    app_obj.open()
    try:
        with pytest.raises(RunNotFoundError):
            app_obj.resume(run_id="ghost")

        app_obj.start(flow="quick", run_id="done-1")
        wait_status(app_obj, "done-1", RunStatus.SUCCEEDED)
        with pytest.raises(ConflictError, match="already succeeded"):
            app_obj.resume(run_id="done-1")
    finally:
        app_obj.close()


# -------------------------------------------------------------------- sub-runs


def test_create_child_and_execute_child() -> None:
    store = InMemoryStateStore()
    app_obj = App(store=store, flows=[quick_flow()], poll_interval=0.02)
    try:
        assert (
            app_obj.create_child(
                parent_run_id="p1", flow="quick", state={"seed": 1}, run_id="c1"
            )
            == "c1"
        )
        generated = app_obj.create_child(
            parent_run_id="p1", flow="quick", state={}, run_id=None
        )
        assert generated and generated != "c1"

        assert store.snapshot(run_id="c1").parent_run_id == "p1"

        app_obj.execute_child("c1")
        assert store.snapshot(run_id="c1").status is RunStatus.SUCCEEDED

        with pytest.raises(RunNotFoundError):
            app_obj.execute_child("ghost")
    finally:
        app_obj.close()


def test_wait_for_children_times_out_when_a_child_never_stops() -> None:
    store = InMemoryStateStore()
    app_obj = App(store=store, flows=[quick_flow()], poll_interval=0.02)
    try:
        child_id = app_obj.create_child(
            parent_run_id="p1", flow="quick", state={}, run_id="slow-child"
        )
        with pytest.raises(SubRunError, match="timed out after 0.05s"):
            app_obj.wait_for_children(run_ids=[child_id], abort=lambda: False, timeout=0.05)
        assert store.snapshot(run_id=child_id).status is RunStatus.RUNNING
    finally:
        app_obj.close()


def test_wait_for_children_returns_as_soon_as_abort_fires() -> None:
    store = InMemoryStateStore()
    app_obj = App(store=store, flows=[quick_flow()], poll_interval=0.02)
    try:
        child_id = app_obj.create_child(
            parent_run_id="p1", flow="quick", state={}, run_id="aborted-child"
        )
        assert (
            app_obj.wait_for_children(run_ids=[child_id], abort=lambda: True) is None
        )
        assert store.snapshot(run_id=child_id).status is RunStatus.RUNNING
    finally:
        app_obj.close()


def test_app_drives_sub_runs_through_its_own_sub_runner() -> None:
    @stage(name="work")
    def work(ctx: Any) -> None:
        ctx.state["out"] = ctx.state.get("i", 0) * 2

    child = chain("child", work)

    @stage(name="fan")
    def fan(ctx: Any) -> None:
        ids = [ctx.spawn(flow="child", state={"i": i}) for i in range(2)]
        summaries = ctx.join(ids)
        ctx.state["statuses"] = sorted(summary.status.value for summary in summaries)

    parent = chain("parent", fan)

    store = InMemoryStateStore()
    app_obj = App(store=store, flows=[parent, child], workers=2, poll_interval=0.02)
    app_obj.open()
    try:
        app_obj.start(flow="parent", run_id="p1")
        assert wait_until(
            lambda: _status(store, "p1") is RunStatus.SUCCEEDED, timeout=30.0
        )
    finally:
        app_obj.close()

    snapshot = store.snapshot(run_id="p1")
    assert snapshot.state["statuses"] == ["succeeded", "succeeded"]
    children = store.children(run_id="p1")
    assert sorted(store.snapshot(run_id=item.run_id).state["out"] for item in children) == [
        0,
        2,
    ]


# ------------------------------------------------------------------ internals


def test_stage_descendants_resolve_registered_flows_and_ignore_unknown_ones() -> None:
    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()], poll_interval=0.02)
    try:
        assert set(app_obj._stage_descendants("quick", "one")) == {"one", "two"}
        assert app_obj._stage_descendants("missing", "one") == ()
    finally:
        app_obj.close()


def test_recover_running_survives_a_failing_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = InMemoryStateStore()

    def boom(**kwargs: Any) -> Any:
        raise RuntimeError("scan failed")

    monkeypatch.setattr(store, "runs", boom)

    app_obj = App(store=store, flows=[quick_flow()], poll_interval=0.02)
    app_obj.open()
    try:
        # a broken scan must not stop the app from serving new runs
        app_obj.start(flow="quick", run_id="r1")
        wait_status(app_obj, "r1", RunStatus.SUCCEEDED)
    finally:
        app_obj.close()


class _OwnerLookupFailingStore(InMemoryStateStore):
    def run_owner(self, *, run_id: str) -> str | None:
        raise RuntimeError("owner lookup failed")


def test_recover_running_skips_runs_whose_owner_lookup_fails() -> None:
    store = _OwnerLookupFailingStore()
    store.create_run(snapshot=make_snapshot(run_id="orphan-1", status=RunStatus.RUNNING))

    app_obj = App(store=store, flows=[quick_flow()], poll_interval=0.02)
    app_obj.open()
    try:
        assert store.snapshot(run_id="orphan-1").status is RunStatus.RUNNING
        assert store.claim_command(worker_id="probe") is None
    finally:
        app_obj.close()


def test_background_reaper_requeues_a_run_left_running_after_open() -> None:
    store = InMemoryStateStore()
    flow = quick_flow()
    app_obj = App(store=store, flows=[flow], poll_interval=0.02)
    app_obj.open()
    try:
        engine = flow.build(store=store)
        try:
            engine.create(run_id="orphan-2")
        finally:
            engine.close()
        assert wait_until(
            lambda: _status(store, "orphan-2") is RunStatus.SUCCEEDED, timeout=30.0
        )
    finally:
        app_obj.close()


def _command_for(run_id: str) -> Command:
    return Command(
        id=f"cmd-{run_id}",
        run_id=run_id,
        stage=None,
        status=CommandStatus.CLAIMED,
        created_at=0.0,
    )


def test_execute_requires_an_existing_run() -> None:
    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()], poll_interval=0.02)
    app_obj.open()
    try:
        with pytest.raises(RunNotFoundError):
            app_obj._execute(_command_for("ghost"))
    finally:
        app_obj.close()


def test_execute_ignores_a_command_for_a_run_that_is_not_running() -> None:
    store = InMemoryStateStore()
    store.create_run(snapshot=make_snapshot(run_id="stopped-1", status=RunStatus.CANCELLED))

    app_obj = App(store=store, flows=[quick_flow()], poll_interval=0.02)
    app_obj.open()
    try:
        assert app_obj._execute(_command_for("stopped-1")) is None
        assert store.snapshot(run_id="stopped-1").status is RunStatus.CANCELLED
    finally:
        app_obj.close()


def test_execute_skips_a_run_locked_by_another_driver() -> None:
    store = InMemoryStateStore()
    store.create_run(snapshot=make_snapshot(run_id="locked-1", status=RunStatus.RUNNING))
    store.claim_run(run_id="locked-1", owner="other-driver", lease=60.0)

    app_obj = App(store=store, flows=[quick_flow("demo")], poll_interval=0.02)
    app_obj.open()
    try:
        assert app_obj._execute(_command_for("locked-1")) is None
        assert store.snapshot(run_id="locked-1").status is RunStatus.RUNNING
        assert store.run_owner(run_id="locked-1") == "other-driver"
    finally:
        app_obj.close()


def _status(store: InMemoryStateStore, run_id: str) -> RunStatus | None:
    snapshot = store.snapshot(run_id=run_id)
    return None if snapshot is None else snapshot.status