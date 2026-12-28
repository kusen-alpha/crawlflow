from __future__ import annotations

import logging
import time
from typing import Any

import pytest

from crawlflow import (
    App,
    ConflictError,
    Flow,
    InMemoryStateStore,
    Job,
    RetryPolicy,
    RunSnapshot,
    RunStatus,
    Stage,
    StageSnapshot,
    WaitRecord,
    parallel,
)
from crawlflow.log_context import LogContextFilter


def _quick_flow(name: str = "q") -> Flow[Any]:
    def quick(ctx: Any) -> None:
        ctx.state["ok"] = True

    return Flow(name=name, entry=Stage(name="s", jobs=(Job(quick, name="j"),)))


def _slow_flow(name: str = "slow") -> Flow[Any]:
    def slow(ctx: Any) -> None:
        time.sleep(0.25)
        ctx.state["done"] = True

    return Flow(
        name=name,
        entry=Stage(name="s", jobs=(Job(slow, name="j"),)),
    )


def test_admission_and_priority() -> None:
    def slow(ctx: Any) -> None:
        time.sleep(0.25)
        ctx.state["done"] = True

    flow = Flow(
        name="slow",
        entry=Stage(name="s", jobs=(Job(slow, name="j"),)),
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=3, poll_interval=0.02, max_active_runs=1)
    app.open()
    try:
        s1 = app.start(flow="slow", run_id="r1", priority=0)
        s2 = app.start(flow="slow", run_id="r2", priority=1)
        s3 = app.start(flow="slow", run_id="r3", priority=5)
        assert s1.status.value == "running"
        assert s2.status.value == "queued"
        assert s3.status.value == "queued"
        deadline = time.time() + 8
        while time.time() < deadline:
            a = store.snapshot(run_id="r1")
            b = store.snapshot(run_id="r2")
            c = store.snapshot(run_id="r3")
            assert a and b and c
            if all(x.status.value == "succeeded" for x in (a, b, c)):
                break
            time.sleep(0.03)
        assert store.snapshot(run_id="r1").status.value == "succeeded"
        assert store.snapshot(run_id="r2").status.value == "succeeded"
        assert store.snapshot(run_id="r3").status.value == "succeeded"
        ev2 = [e for e in store.events(run_id="r2") if e.type.value == "run_started"]
        ev3 = [e for e in store.events(run_id="r3") if e.type.value == "run_started"]
        assert ev3 and ev2 and ev3[0].at < ev2[0].at
    finally:
        app.close()


def test_labels_query_and_delay() -> None:
    def stamp(ctx: Any) -> None:
        ctx.state["t"] = time.time()

    flow = Flow(
        name="q",
        entry=Stage(name="s", jobs=(Job(stamp, name="j"),)),
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        before = time.time()
        snap = app.start(
            flow="q",
            run_id="r1",
            labels={"tenant": "a", "kind": "tax"},
            priority=2,
            delay=0.15,
        )
        assert snap.status.value == "queued"
        assert snap.labels == {"tenant": "a", "kind": "tax"}
        assert snap.priority == 2
        deadline = time.time() + 5
        while time.time() < deadline:
            current = store.snapshot(run_id="r1")
            if current and current.status.value == "succeeded":
                break
            time.sleep(0.03)
        current = store.snapshot(run_id="r1")
        assert current is not None and current.status.value == "succeeded"
        assert current.state["t"] >= before + 0.12
        runs = app.control.runs_page(labels={"tenant": "a"})["items"]
        assert [r["run_id"] for r in runs] == ["r1"]
        assert app.control.runs_page(labels={"tenant": "b"})["items"] == []
    finally:
        app.close()


def test_nonblocking_job_backoff_does_not_block_worker() -> None:
    calls = {"n": 0}

    def flaky(ctx: Any) -> None:
        calls["n"] += 1
        ctx.state["count"] = calls["n"]
        if calls["n"] == 1:
            raise RuntimeError("first fails")

    flow = Flow(
        name="f",
        entry=Stage(
                name="s",
                jobs=(
                    Job(
                        flaky,
                        name="j",
                        retry=RetryPolicy(max_attempts=2, backoff=0.25),
                    ),
                ),
            ),
    )
    quick_flow = _quick_flow()
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow, quick_flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="f", run_id="r1")
        deadline = time.time() + 2
        while time.time() < deadline:
            current = store.snapshot(run_id="r1")
            if current and current.status.value == "queued":
                break
            time.sleep(0.01)
        current = store.snapshot(run_id="r1")
        assert current is not None and current.status.value == "queued"
        app.start(flow="q", run_id="r2")
        deadline = time.time() + 2
        while time.time() < deadline:
            current2 = store.snapshot(run_id="r2")
            if current2 and current2.status.value == "succeeded":
                break
            time.sleep(0.01)
        assert store.snapshot(run_id="r2").status.value == "succeeded"
        deadline = time.time() + 6
        while time.time() < deadline:
            current = store.snapshot(run_id="r1")
            if current and current.status.value == "succeeded":
                break
            time.sleep(0.03)
        current = store.snapshot(run_id="r1")
        assert current is not None and current.status.value == "succeeded"
        assert current.state["count"] == 2
    finally:
        app.close()


def test_job_nonblocking_backoff() -> None:
    calls = {"n": 0}

    def flaky(ctx: Any) -> None:
        calls["n"] += 1
        ctx.state["count"] = calls["n"]
        if calls["n"] == 1:
            raise RuntimeError("first fails")

    flow = Flow(
        name="job-retry",
        entry=Stage(
                name="s",
                jobs=(
                    Job(
                        flaky,
                        name="j",
                        retry=RetryPolicy(max_attempts=2, backoff=0.2),
                    ),
                ),
            ),
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="job-retry", run_id="r1")
        deadline = time.time() + 2
        while time.time() < deadline:
            current = store.snapshot(run_id="r1")
            if current and current.status.value == "queued":
                break
            time.sleep(0.01)
        queued = store.snapshot(run_id="r1")
        assert queued is not None and queued.status.value == "queued"
        stage = queued.stages["s"]
        assert stage.status.value == "pending"
        job = stage.jobs["j"]
        assert job.retry_at is not None
        assert job.retry_attempt == 1
        deadline = time.time() + 5
        while time.time() < deadline:
            current = store.snapshot(run_id="r1")
            if current and current.status.value == "succeeded":
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status.value == "succeeded", final
        assert final.state["count"] == 2
    finally:
        app.close()


def test_parallel_job_backoff_later_job_keeps_earliest_due() -> None:
    counts = {"a": 0, "b": 0}

    def job_a(ctx: Any) -> None:
        counts["a"] += 1
        if counts["a"] == 1:
            raise RuntimeError("a fails")

    def job_b(ctx: Any) -> None:
        counts["b"] += 1
        if counts["b"] == 1:
            time.sleep(0.05)
            raise RuntimeError("b fails")

    flow = Flow(
        name="parallel-backoff",
        entry=Stage(
                name="s",
                jobs=(
                    parallel(
                        Job(
                            job_a,
                            name="a",
                            retry=RetryPolicy(max_attempts=2, backoff=0.15),
                        ),
                        Job(
                            job_b,
                            name="b",
                            retry=RetryPolicy(max_attempts=2, backoff=0.2),
                        ),
                        max_workers=2,
                    ),
                ),
            ),
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="parallel-backoff", run_id="r1")
        deadline = time.time() + 5
        while time.time() < deadline:
            current = store.snapshot(run_id="r1")
            if current and current.status.value == "succeeded":
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status.value == "succeeded", final
        assert counts == {"a": 2, "b": 2}
    finally:
        app.close()


def test_single_capacity_group_stops_after_deferral() -> None:
    calls = {"first": 0, "second": 0}

    def first(ctx: Any) -> None:
        calls["first"] += 1
        if calls["first"] == 1:
            raise RuntimeError("first fails")

    def second(ctx: Any) -> None:
        calls["second"] += 1

    flow = Flow(
        name="serial-backoff",
        entry=Stage(
                name="s",
                jobs=(
                    parallel(
                        Job(
                            first,
                            name="first",
                            retry=RetryPolicy(max_attempts=2, backoff=0.15),
                        ),
                        Job(second, name="second"),
                        max_workers=1,
                    ),
                ),
            ),
        # max_workers=1 -> group capacity 1 -> serial plan path
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="serial-backoff", run_id="r1")
        deadline = time.time() + 5
        while time.time() < deadline:
            current = store.snapshot(run_id="r1")
            if current and current.status.value == "succeeded":
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status.value == "succeeded", final
        assert calls == {"first": 2, "second": 1}
    finally:
        app.close()


def test_label_limits_admission(store: Any) -> None:
    flow = _slow_flow()
    app = App(
        store=store,
        flows=[flow],
        workers=3,
        poll_interval=0.02,
        max_active_runs=2,
        label_limits={"tenant:a": 1},
    )
    app.open()
    try:
        app.start(flow="slow", run_id="a1", labels={"tenant": "a"})
        second_a = app.start(flow="slow", run_id="a2", labels={"tenant": "a"})
        b1 = app.start(flow="slow", run_id="b1", labels={"tenant": "b"})
        assert second_a.status.value == "queued"
        assert b1.status.value == "running"
        deadline = time.time() + 8
        while time.time() < deadline:
            snaps = [store.snapshot(run_id=rid) for rid in ("a1", "a2", "b1")]
            if all(s is not None and s.status.value == "succeeded" for s in snaps):
                break
            time.sleep(0.03)
        assert all(
            store.snapshot(run_id=rid).status.value == "succeeded"  # type: ignore[union-attr]
            for rid in ("a1", "a2", "b1")
        )
    finally:
        app.close()


def test_app_validation_and_labels_errors() -> None:
    flow = _quick_flow()
    store = InMemoryStateStore()
    with pytest.raises(ValueError, match="workers"):
        App(store=store, flows=[flow], workers=0)
    with pytest.raises(ValueError, match="poll_interval"):
        App(store=store, flows=[flow], poll_interval=0)
    with pytest.raises(ValueError, match="run_lease"):
        App(store=store, flows=[flow], run_lease=0)
    with pytest.raises(ValueError, match="max_active_runs"):
        App(store=store, flows=[flow], max_active_runs=0)
    with pytest.raises(ValueError, match="label limits must use"):
        App(store=store, flows=[flow], label_limits={"bad": 1})
    with pytest.raises(ValueError, match="label limits must use"):
        App(store=store, flows=[flow], label_limits={":a": 1})
    with pytest.raises(ValueError, match="label limits must use"):
        App(store=store, flows=[flow], label_limits={"a:": 1})
    with pytest.raises(ValueError, match="positive"):
        App(store=store, flows=[flow], label_limits={"a:b": 0})
    with pytest.raises(ValueError, match="positive"):
        App(store=store, flows=[flow], label_limits={"a:b": True})  # type: ignore[dict-item]

    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    with pytest.raises(RuntimeError, match="not open"):
        app.start(flow="q")
    app.open()
    try:
        with pytest.raises(ValueError, match="priority"):
            app.start(flow="q", priority=True)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="priority"):
            app.start(flow="q", priority="1")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="delay"):
            app.start(flow="q", delay=-1)
        with pytest.raises(ValueError, match="mapping"):
            app.start(flow="q", labels=[("a", "b")])  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="label keys"):
            app.start(flow="q", labels={"": "x"})
        with pytest.raises(ValueError, match="label values"):
            app.start(flow="q", labels={"a": 1})  # type: ignore[dict-item]
        # default labels accepted
        accepted = app.start(flow="q", run_id="ok", labels={"a": "b"})
        assert accepted.run_id == "ok"
    finally:
        app.close()


def test_app_log_context_installs_filter() -> None:
    root = logging.getLogger()
    saved = [list(handler.filters) for handler in root.handlers]
    try:
        app = App(
            store=InMemoryStateStore(),
            flows=[_quick_flow()],
            log_context=True,
        )
        for handler in root.handlers:
            assert any(isinstance(item, LogContextFilter) for item in handler.filters)
        app.close()
    finally:
        for handler, original in zip(root.handlers, saved, strict=True):
            handler.filters = original


def test_dispatch_queued_error_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    store = InMemoryStateStore()
    app = App(store=store, flows=[_quick_flow()], workers=1)

    def boom_runs(**kwargs: Any) -> Any:
        raise RuntimeError("runs failed")

    monkeypatch.setattr(app._store, "runs", boom_runs)
    app._dispatch_queued()
    monkeypatch.undo()

    # queued run with future due is skipped
    def queued(run_id: str) -> None:
        snapshot = RunSnapshot(
            run_id=run_id,
            flow_name="q",
            status=RunStatus.QUEUED,
            version=0,
            created_at=1.0,
            updated_at=1.0,
            stages={"s": StageSnapshot(name="s")},
            state={},
        )
        store.create_run(snapshot=snapshot)

    queued("future")
    store.enqueue_command(run_id="future", due_at=time.time() + 999.0)
    queued("bad")
    queued("missing_due")
    original_next = store.next_pending_due

    def flaky_next(*, run_id: str) -> float | None:
        if run_id == "bad":
            raise RuntimeError("due failed")
        if run_id == "missing_due":
            return None
        return original_next(run_id=run_id)

    monkeypatch.setattr(app._store, "next_pending_due", flaky_next)
    app._dispatch_queued()
    # none of the queued runs were admitted
    assert store.snapshot(run_id="future").status is RunStatus.QUEUED  # type: ignore[union-attr]


def test_expire_waits_error_and_branch_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    store = InMemoryStateStore()
    app = App(store=store, flows=[_quick_flow()], workers=1)
    def waiting(
        run_id: str, waits: list[WaitRecord]
    ) -> None:
        snapshot = RunSnapshot(
            run_id=run_id,
            flow_name="q",
            status=RunStatus.WAITING,
            version=0,
            created_at=1.0,
            updated_at=1.0,
            stages={"s": StageSnapshot(name="s")},
            state={},
            waits=waits,
        )
        store.create_run(snapshot=snapshot)

    # scan failure
    def boom_runs(**kwargs: Any) -> Any:
        raise RuntimeError("runs failed")

    monkeypatch.setattr(app._store, "runs", boom_runs)
    app._expire_waits()
    monkeypatch.undo()

    now = time.time()
    waiting("no_snapshot", [WaitRecord("s", None, "n", now - 10, now - 20)])
    waiting("no_deadline", [WaitRecord("s", None, "n", None, now - 20)])
    waiting("future", [WaitRecord("s", None, "n", now + 100, now - 20)])
    waiting("pending", [WaitRecord("s", None, "n", now - 10, now - 20)])
    store.add_signal(run_id="pending", name="n", payload=1)
    waiting("conflict", [WaitRecord("s", None, "n", now - 10, now - 20)])
    waiting("generic", [WaitRecord("s", None, "n", now - 10, now - 20)])

    original_snapshot = app._store.snapshot

    def snapshot_for(run_id: str, include_state: bool = True) -> Any:
        if run_id == "no_snapshot":
            return None
        return original_snapshot(run_id=run_id, include_state=include_state)

    monkeypatch.setattr(app._store, "snapshot", snapshot_for)
    original_expire = app._control.expire_wait

    def expire(*, run_id: str, name: str, deadline: float) -> Any:
        if run_id == "conflict":
            raise ConflictError("conflict")
        if run_id == "generic":
            raise RuntimeError("expire failed")
        return original_expire(run_id=run_id, name=name, deadline=deadline)

    monkeypatch.setattr(app._control, "expire_wait", expire)
    app._expire_waits()
    # All waiting runs that were not actually woken remain waiting.
    assert store.snapshot(run_id="no_deadline").status is RunStatus.WAITING  # type: ignore[union-attr]


def test_close_engine_scope_error_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    store = InMemoryStateStore()
    app = App(store=store, flows=[_quick_flow()], workers=1)
    original = app._store.snapshot

    def none_snapshot(run_id: str, include_state: bool = True) -> Any:
        return None

    monkeypatch.setattr(app._store, "snapshot", none_snapshot)
    app._close_engine_scope("r1")

    def boom_snapshot(run_id: str, include_state: bool = True) -> Any:
        raise RuntimeError("snapshot failed")

    monkeypatch.setattr(app._store, "snapshot", boom_snapshot)
    app._close_engine_scope("r1")
    monkeypatch.setattr(app._store, "snapshot", original)
    app._close_engine_scope("missing")  # snapshot None? store snapshot returns None
