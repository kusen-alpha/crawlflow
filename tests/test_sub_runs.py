from __future__ import annotations

import time
from typing import Any

from helpers import chain, wait_until

from crawlflow import (
    App,
    ControlPlane,
    EventType,
    Executor,
    Flow,
    InMemoryStateStore,
    RetryPolicy,
    RunStatus,
    stage,
)


def child_flow() -> Flow[dict[str, Any]]:
    @stage(name="work")
    def work(ctx: Any) -> None:
        ctx.state["out"] = ctx.state.get("i", 0) * 2

    return chain("child", work)


def failing_child() -> Flow[dict[str, Any]]:
    @stage(name="work", retry=RetryPolicy(max_attempts=1))
    def work(ctx: Any) -> None:
        raise RuntimeError("child boom")

    return chain("badchild", work)


def parent_flow(children: dict[str, list[str]]) -> Flow[dict[str, Any]]:
    @stage(name="fan")
    def fan(ctx: Any) -> None:
        ids = [ctx.spawn(flow="child", state={"i": i}) for i in range(3)]
        children["ids"] = ids
        summaries = ctx.join(ids)
        ctx.state["statuses"] = sorted(summary.status.value for summary in summaries)

    return chain("parent", fan)


def test_spawn_join_collects_results() -> None:
    store = InMemoryStateStore()
    children: dict[str, list[str]] = {}
    app = App(store=store, flows=[parent_flow(children), child_flow()], workers=2)
    app.open()
    try:
        app.start(flow="parent", run_id="p1")
        assert wait_until(
            lambda: _status(store, "p1") is RunStatus.SUCCEEDED, timeout=5.0
        )
    finally:
        app.close()

    snapshot = store.snapshot(run_id="p1")
    assert snapshot.state["statuses"] == ["succeeded", "succeeded", "succeeded"]

    summaries = store.children(run_id="p1")
    assert sorted(summary.run_id for summary in summaries) == sorted(children["ids"])
    outs = sorted(store.snapshot(run_id=summary.run_id).state["out"] for summary in summaries)
    assert outs == [0, 2, 4]


def test_join_returns_after_sub_run_finished_is_recorded() -> None:
    store = InMemoryStateStore()
    finished: dict[str, int] = {}

    @stage(name="fan")
    def fan(ctx: Any) -> None:
        ids = [ctx.spawn(flow="child", state={"i": i}) for i in range(3)]
        ctx.join(ids)
        events = store.events(run_id=ctx.run_id)
        finished["count"] = sum(
            event.type is EventType.SUB_RUN_FINISHED for event in events
        )

    app = App(
        store=store,
        flows=[chain("parent", fan), child_flow()],
        workers=3,
    )
    app.open()
    try:
        app.start(flow="parent", run_id="pf")
        assert wait_until(
            lambda: _status(store, "pf") is RunStatus.SUCCEEDED, timeout=5.0
        )
    finally:
        app.close()

    assert finished["count"] == 3


def test_child_failure_is_data_for_parent() -> None:
    @stage(name="fan")
    def fan(ctx: Any) -> None:
        ids = [ctx.spawn(flow="badchild"), ctx.spawn(flow="badchild")]
        summaries = ctx.join(ids)
        ctx.state["failed"] = sum(1 for s in summaries if s.status is RunStatus.FAILED)

    store = InMemoryStateStore()
    app = App(
        store=store,
        flows=[chain("parent", fan), failing_child()],
        workers=2,
    )
    app.open()
    try:
        app.start(flow="parent", run_id="p1")
        assert wait_until(
            lambda: _status(store, "p1") is RunStatus.SUCCEEDED, timeout=5.0
        )
    finally:
        app.close()

    snapshot = store.snapshot(run_id="p1")
    # the parent stage decided the run succeeds despite failing children
    assert snapshot.state["failed"] == 2
    children = store.children(run_id="p1")
    assert [child.status for child in children] == [RunStatus.FAILED, RunStatus.FAILED]


def test_cancel_propagates_to_children() -> None:
    @stage(name="chunk")
    def chunk(ctx: Any) -> None:
        for _ in range(200):
            ctx.checkpoint()
            time.sleep(0.01)

    loop_child = chain("loopchild", chunk)

    store = InMemoryStateStore()
    control = ControlPlane(store=store)
    holder: dict[str, list[str]] = {}

    @stage(name="fan")
    def fan(ctx: Any) -> None:
        ids = [ctx.spawn(flow="loopchild"), ctx.spawn(flow="loopchild")]
        holder["ids"] = ids
        time.sleep(0.05)
        control.cancel(run_id="pc")
        ctx.checkpoint()

    parent = chain("cancel_parent", fan)
    app = App(store=store, flows=[loop_child, parent], workers=2)
    app.open()
    try:
        app.start(flow="cancel_parent", run_id="pc")
        assert wait_until(
            lambda: _status(store, "pc") is RunStatus.CANCELLED, timeout=5.0
        )
        ids = holder["ids"]
        assert wait_until(
            lambda: all(_status(store, child) is RunStatus.CANCELLED for child in ids),
            timeout=5.0,
        )
    finally:
        app.close()

    assert _status(store, "pc") is RunStatus.CANCELLED
    assert all(_status(store, child) is RunStatus.CANCELLED for child in holder["ids"])


def test_join_timeout_fails_the_waiting_stage() -> None:
    @stage(name="slow")
    def slow(ctx: Any) -> None:
        time.sleep(0.3)

    slow_child = chain("slowchild", slow)

    @stage(name="fan")
    def fan(ctx: Any) -> None:
        ids = [ctx.spawn(flow="slowchild")]
        ctx.join(ids, timeout=0.05)

    store = InMemoryStateStore()
    app = App(
        store=store,
        flows=[chain("timeout_parent", fan), slow_child],
        workers=2,
        poll_interval=0.05,
    )
    app.open()
    try:
        app.start(flow="timeout_parent", run_id="tp")
        assert wait_until(
            lambda: _status(store, "tp") is RunStatus.FAILED, timeout=5.0
        )
    finally:
        app.close()

    snapshot = store.snapshot(run_id="tp")
    assert "timed out after 0.05s" in (snapshot.error or "")


def test_join_fails_fast_when_no_worker_is_left_for_children() -> None:
    @stage(name="fan")
    def fan(ctx: Any) -> None:
        ids = [ctx.spawn(flow="child", state={"i": 1})]
        ctx.join(ids)

    store = InMemoryStateStore()
    executor = Executor(max_workers=2)
    assert executor.begin_join()  # another stage is already waiting in ctx.join
    app = App(
        store=store,
        flows=[chain("capacity_parent", fan), child_flow()],
        workers=1,
        poll_interval=0.05,
        executor=executor,
    )
    app.open()
    try:
        app.start(flow="capacity_parent", run_id="cp")
        assert wait_until(
            lambda: _status(store, "cp") is RunStatus.FAILED, timeout=5.0
        )
    finally:
        app.close()
        executor.end_join()
        executor.shutdown(wait=True)

    snapshot = store.snapshot(run_id="cp")
    assert "join capacity exhausted" in (snapshot.error or "")


def test_executor_join_guard_reserves_one_worker() -> None:
    executor = Executor(max_workers=2)
    try:
        assert executor.begin_join()
        assert not executor.begin_join()
        executor.end_join()
        assert executor.begin_join()
        executor.end_join()
    finally:
        executor.shutdown(wait=True)

    single = Executor(max_workers=1)
    try:
        assert not single.begin_join()
    finally:
        single.shutdown(wait=True)


def _status(store: InMemoryStateStore, run_id: str) -> RunStatus | None:
    status = store.run_status(run_id=run_id)
    return status
