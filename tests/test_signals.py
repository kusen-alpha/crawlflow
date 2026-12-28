from __future__ import annotations

import threading
import time
from typing import Any

import pytest

from crawlflow import (
    App,
    Flow,
    Hooks,
    InMemoryStateStore,
    Job,
    RetryPolicy,
    RunStatus,
    Stage,
    StageStatus,
    WaitRecord,
    WaitTimeoutError,
    parallel,
)
from crawlflow.engine import Engine, LocalSignalSource, _RuntimeScope, _Services
from crawlflow.errors import RunSuspended
from crawlflow.state import SignalRecord


def _wait_flow_stage() -> Stage[Any]:
    def activate(ctx: Any) -> None:
        answer = ctx.wait("approve", timeout=5.0)
        ctx.state["answer"] = answer

    return Stage(name="gate", jobs=(Job(activate, name="wait"),))


def _build_wait_flow() -> Flow[Any]:
    return Flow(name="waitflow", entry=_wait_flow_stage())


def _wait_for_status(store: Any, run_id: str, status: RunStatus, timeout: float = 5.0) -> Any:
    deadline = time.time() + timeout
    while time.time() < deadline:
        snap = store.snapshot(run_id=run_id)
        if snap is not None and snap.status is status:
            return snap
        time.sleep(0.02)
    raise AssertionError(f"run {run_id} never reached {status}")


def test_wait_signal_end_to_end() -> None:
    store = InMemoryStateStore()
    flow = _build_wait_flow()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="waitflow", run_id="r1", state={})
        snap = _wait_for_status(store, "r1", RunStatus.WAITING)
        assert len(snap.waits) == 1
        assert snap.waits[0].name == "approve"
        app.control.signal_receipt(run_id="r1", name="approve", payload={"ok": True})
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap is not None and snap.status is RunStatus.SUCCEEDED:
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state["answer"] == {"ok": True}
        assert len(store.pending_signals(run_id="r1")) == 0
    finally:
        app.close()


def test_early_signal_is_buffered() -> None:
    store = InMemoryStateStore()
    flow = _build_wait_flow()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="waitflow", run_id="r1")
        app.control.signal_receipt(run_id="r1", name="approve", payload=42)
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap is not None and snap.status is RunStatus.SUCCEEDED:
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state["answer"] == 42
    finally:
        app.close()


def test_signal_buffered_while_queued() -> None:
    store = InMemoryStateStore()
    flow = _build_wait_flow()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        queued = app.start(flow="waitflow", run_id="r1", delay=0.1)
        assert queued.status is RunStatus.QUEUED
        app.control.signal_receipt(run_id="r1", name="approve", payload="early")
        assert store.snapshot(run_id="r1").status is RunStatus.QUEUED  # type: ignore[union-attr]
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap is not None and snap.status is RunStatus.SUCCEEDED:
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state["answer"] == "early"
    finally:
        app.close()


def test_wait_timeout() -> None:
    def activate(ctx: Any) -> None:
        ctx.wait("never", timeout=0.05)

    flow = Flow(
        name="t",
        entry=Stage(name="gate", jobs=(Job(activate, name="wait"),)),
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.05)
    app.open()
    try:
        app.start(flow="t", run_id="r1")
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap is not None and snap.status is RunStatus.FAILED:
                break
            time.sleep(0.05)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status is RunStatus.FAILED
        assert "WaitTimeoutError" in (final.error or "")
    finally:
        app.close()


def test_parallel_jobs_wait_for_distinct_signals() -> None:
    def wait_a(ctx: Any) -> None:
        ctx.state["a"] = ctx.wait("a", timeout=5.0)

    def wait_b(ctx: Any) -> None:
        ctx.state["b"] = ctx.wait("b", timeout=5.0)

    flow = Flow(
        name="multi-wait",
        entry=Stage(
                name="s",
                jobs=(
                    parallel(
                        Job(wait_a, name="a"),
                        Job(wait_b, name="b"),
                        max_workers=2,
                    ),
                ),
            ),
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=2, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="multi-wait", run_id="r1")
        deadline = time.time() + 5
        seen_waits: set[str] = set()
        signaled: set[str] = set()
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            assert snap is not None
            if snap.status is RunStatus.SUCCEEDED:
                break
            for item in snap.waits:
                seen_waits.add(item.name)
                if item.name not in signaled:
                    app.control.signal_receipt(run_id="r1", name=item.name, payload=item.name)
                    signaled.add(item.name)
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state == {"a": "a", "b": "b"}
        assert seen_waits == {"a", "b"}
    finally:
        app.close()


def test_same_name_signals_delivered_fifo_and_reservations_skipped() -> None:
    def body(ctx: Any) -> None:
        first = ctx.wait("approve", timeout=5.0)
        second = ctx.wait("approve", timeout=5.0)
        ctx.state["payloads"] = [first, second]

    flow = Flow(
        name="fifo",
        entry=Stage(name="s", jobs=(Job(body, name="j"),)),
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="fifo", run_id="r1")
        _wait_for_status(store, "r1", RunStatus.WAITING)
        app.control.signal_receipt(run_id="r1", name="approve", payload=1)
        app.control.signal_receipt(run_id="r1", name="approve", payload=2)
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap is not None and snap.status is RunStatus.SUCCEEDED:
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state["payloads"] == [1, 2]
        assert len(store.pending_signals(run_id="r1")) == 0
    finally:
        app.close()


def test_wait_at_least_once_redelivery_on_failure() -> None:
    attempts = {"n": 0}

    def body(ctx: Any) -> None:
        value = ctx.wait("approve", timeout=5.0)
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("first attempt fails after consuming")
        ctx.state["value"] = value

    flow = Flow(
        name="redeliver",
        entry=Stage(
                name="s",
                jobs=(
                    Job(
                        body,
                        name="j",
                        retry=RetryPolicy(max_attempts=2),
                    ),
                ),
            ),
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="redeliver", run_id="r1")
        _wait_for_status(store, "r1", RunStatus.WAITING)
        app.control.signal_receipt(run_id="r1", name="approve", payload="token")
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            if snap is not None and snap.status in (
                RunStatus.SUCCEEDED,
                RunStatus.FAILED,
            ):
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state["value"] == "token"
        assert attempts["n"] == 2
        assert store.pending_signals(run_id="r1") == []
    finally:
        app.close()


def test_stage_hooks_wait() -> None:
    signals = {"start": None, "end": None}

    def on_start(ctx: Any) -> None:
        signals["start"] = ctx.wait("gate-start", timeout=5.0)
        ctx.state["start"] = signals["start"]

    def on_end(ctx: Any) -> None:
        signals["end"] = ctx.wait("gate-end", timeout=5.0)
        ctx.state["end"] = signals["end"]

    def body(ctx: Any) -> None:
        ctx.state["job"] = True

    flow = Flow(
        name="hooks-wait",
        entry=Stage(
                name="s",
                jobs=(Job(body, name="j"),),
                hooks=Hooks(on_start=on_start, on_end=on_end),
            ),
    )
    store = InMemoryStateStore()
    app = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="hooks-wait", run_id="r1")
        deadline = time.time() + 6
        signaled: set[str] = set()
        while time.time() < deadline:
            snap = store.snapshot(run_id="r1")
            assert snap is not None
            if snap.status is RunStatus.SUCCEEDED:
                break
            for item in snap.waits:
                if item.name not in signaled:
                    app.control.signal_receipt(run_id="r1", name=item.name, payload=item.name)
                    signaled.add(item.name)
            time.sleep(0.02)
        final = store.snapshot(run_id="r1")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state["start"] == "gate-start"
        assert final.state["job"] is True
        assert final.state["end"] == "gate-end"
    finally:
        app.close()


def test_cancel_waiting_and_queued_runs() -> None:
    store = InMemoryStateStore()
    wait_flow = _build_wait_flow()
    app = App(store=store, flows=[wait_flow], workers=1, poll_interval=0.02)
    app.open()
    try:
        app.start(flow="waitflow", run_id="waiting")
        _wait_for_status(store, "waiting", RunStatus.WAITING)
        cancelled = app.control.cancel(run_id="waiting")
        assert cancelled["status"] == "cancelled"
        assert store.snapshot(run_id="waiting").status is RunStatus.CANCELLED  # type: ignore[union-attr]

        app.start(flow="waitflow", run_id="queued", delay=60.0)
        assert store.snapshot(run_id="queued").status is RunStatus.QUEUED  # type: ignore[union-attr]
        app.control.cancel(run_id="queued")
        assert store.snapshot(run_id="queued").status is RunStatus.CANCELLED  # type: ignore[union-attr]
    finally:
        app.close()


def test_wake_without_slot_queues_until_capacity_frees() -> None:
    release = threading.Event()

    def wait_body(ctx: Any) -> None:
        ctx.state["answer"] = ctx.wait("go", timeout=5.0)

    wait_flow = Flow(
        name="waiter",
        entry=Stage(name="s", jobs=(Job(wait_body, name="j"),)),
    )
    blocker_started = threading.Event()

    def slow(ctx: Any) -> None:
        blocker_started.set()
        release.wait(2.0)
        ctx.state["done"] = True

    slow_flow = Flow(
        name="slow",
        entry=Stage(name="s", jobs=(Job(slow, name="j"),)),
    )
    store = InMemoryStateStore()
    app = App(
        store=store,
        flows=[wait_flow, slow_flow],
        workers=2,
        poll_interval=0.02,
        max_active_runs=1,
    )
    app.open()
    try:
        app.start(flow="waiter", run_id="waiter")
        _wait_for_status(store, "waiter", RunStatus.WAITING)
        app.start(flow="slow", run_id="blocker")
        assert blocker_started.wait(2)
        assert store.snapshot(run_id="blocker").status is RunStatus.RUNNING  # type: ignore[union-attr]
        woke = app.control.signal_receipt(run_id="waiter", name="go", payload="done")
        assert woke["run"]["status"] == "queued"
        assert store.snapshot(run_id="waiter").status is RunStatus.QUEUED  # type: ignore[union-attr]
        release.set()
        deadline = time.time() + 5
        while time.time() < deadline:
            snap = store.snapshot(run_id="waiter")
            if snap is not None and snap.status is RunStatus.SUCCEEDED:
                break
            time.sleep(0.02)
        final = store.snapshot(run_id="waiter")
        assert final is not None and final.status is RunStatus.SUCCEEDED, final
        assert final.state["answer"] == "done"
    finally:
        app.close()


def test_local_signal_source_and_services_edge_cases() -> None:
    pending = SignalRecord(
        id="s1", run_id="r1", name="n", payload=1, created_at=1.0
    )
    acked = SignalRecord(
        id="s2",
        run_id="r1",
        name="n",
        payload=2,
        created_at=2.0,
        status="acked",
        acked_at=3.0,
    )
    other = SignalRecord(
        id="other", run_id="r1", name="other", payload=3, created_at=1.5
    )
    source = LocalSignalSource([acked, other, pending])
    assert [item.id for item in source.pending("n")] == ["s1"]
    source.ack(["unknown", "s1", "s1", "s2"])
    assert source.acked == ["s1"]
    assert source.pending("n") == []

    engine = Engine(flow=_build_wait_flow(), store=InMemoryStateStore())
    try:
        scope = _RuntimeScope()
        services = _Services(engine, "r1", _wait_flow_stage(), scope, None)
        services.ack_job_signals("j")
        services.release_job_signals("j")

        engine.create(run_id="r1")
        with pytest.raises(RunSuspended):
            engine._wait_for_signal(
                run_id="r1",
                stage=_wait_flow_stage(),
                scope=scope,
                name="approve",
                timeout=1.0,
                job=None,
                attempt_state=None,
            )
    finally:
        engine.close()


def test_wait_timeout_error_is_public() -> None:
    assert issubclass(WaitTimeoutError, Exception)


def test_pending_signal_wakes_stage_before_waiting_marker() -> None:
    def wait_gate(ctx: Any) -> None:
        ctx.state["got"] = ctx.wait("gate", timeout=5.0)

    flow = Flow(
        name="early-signal",
        entry=Stage(name="s", jobs=(Job(wait_gate, name="j"),)),
    )
    store = InMemoryStateStore()
    engine = flow.build(store=store, run_lease=None)
    try:
        engine.create(run_id="r1")
        suspended = store.snapshot(run_id="r1")
        assert suspended is not None
        suspended.stages["s"].status = StageStatus.PENDING
        suspended.stages["s"].partial_state = {}
        suspended.waits.append(
            WaitRecord(
                stage="s",
                job="j",
                name="gate",
                deadline=time.time() + 5.0,
                created_at=time.time(),
            )
        )
        store.save_snapshot(
            snapshot=suspended, expected_version=suspended.version
        )
        store.add_signal(run_id="r1", name="gate", payload="early")
        snapshot = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"got": "early"}
    assert store.pending_signals(run_id="r1") == []


class _SignalOnWaitStore(InMemoryStateStore):
    """Injects a signal exactly when the run commits its ``waiting`` status."""

    def __init__(self) -> None:
        super().__init__()
        self.injected = False

    def save_snapshot(self, *, snapshot: Any, expected_version: int) -> int:
        version = super().save_snapshot(
            snapshot=snapshot, expected_version=expected_version
        )
        if snapshot.status is RunStatus.WAITING and not self.injected:
            self.injected = True
            super().add_signal(run_id=snapshot.run_id, name="gate", payload="race")
        return version


def test_signal_arriving_during_waiting_transition_is_consumed() -> None:
    def wait_gate(ctx: Any) -> None:
        ctx.state["got"] = ctx.wait("gate", timeout=5.0)

    flow = Flow(
        name="race-signal",
        entry=Stage(name="s", jobs=(Job(wait_gate, name="j"),)),
    )
    store = _SignalOnWaitStore()
    engine = flow.build(store=store, run_lease=None)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert store.injected is True
    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"got": "race"}
    assert store.pending_signals(run_id="r1") == []
