from __future__ import annotations

import json
import time
from typing import Any

import pytest
from helpers import link

from crawlflow import (
    App,
    ConflictError,
    ControlError,
    ControlPlane,
    EventType,
    Flow,
    InMemoryStateStore,
    Job,
    NotFoundError,
    RunSnapshot,
    RunStatus,
    SignalRecord,
    Stage,
    StageSnapshot,
    StageStatus,
    WaitRecord,
)
from crawlflow.errors import CrawlflowError, SnapshotConflictError


def _snapshot(
    run_id: str = "r1",
    *,
    status: RunStatus = RunStatus.RUNNING,
    stages: dict[str, StageSnapshot] | None = None,
    labels: dict[str, str] | None = None,
    priority: int = 0,
    waits: list[WaitRecord] | None = None,
) -> RunSnapshot:
    return RunSnapshot(
        run_id=run_id,
        flow_name="demo",
        status=status,
        version=0,
        created_at=1.0,
        updated_at=1.0,
        stages=stages or {"s": StageSnapshot(name="s")},
        state={"n": 1},
        labels=labels or {},
        priority=priority,
        waits=waits or [],
    )


def _run(store: InMemoryStateStore, run_id: str = "r1", **kwargs: Any) -> RunSnapshot:
    return store.create_run(snapshot=_snapshot(run_id, **kwargs))


def test_runs_label_validation_and_detail_payload() -> None:
    store = InMemoryStateStore()
    wait = WaitRecord(
        stage="s", job="j", name="approve", deadline=200.0, created_at=10.0
    )
    _run(store, labels={"tenant": "a"}, priority=4, waits=[wait])
    control = ControlPlane(store=store)
    assert control.runs_page(labels={"tenant": "a"})["items"][0]["labels"] == {"tenant": "a"}
    assert control.runs_page(labels={"tenant": "a"})["items"][0]["priority"] == 4
    with pytest.raises(ControlError, match="labels must map"):
        control.runs_page(labels=["tenant:a"])  # type: ignore[arg-type]
    with pytest.raises(ControlError, match="labels must map"):
        control.runs_page(labels={"tenant": 1})  # type: ignore[dict-item]
    detail = control.run(run_id="r1")
    assert detail["labels"] == {"tenant": "a"}
    assert detail["priority"] == 4
    assert detail["waits"] == [
        {
            "stage": "s",
            "job": "j",
            "name": "approve",
            "deadline": 200.0,
            "created_at": 10.0,
        }
    ]


def test_retry_calls_admit_callback() -> None:
    store = InMemoryStateStore()
    stages = {"s": StageSnapshot(name="s", status=StageStatus.FAILED, visits=1)}
    _run(store, status=RunStatus.FAILED, stages=stages)
    admitted: list[str] = []
    control = ControlPlane(
        store=store, admit=lambda run_id: admitted.append(run_id) or True
    )
    payload = control.retry(run_id="r1", stage="s")
    assert payload["kind"] == "start"
    assert payload["priority"] == 0
    assert payload["due_at"] >= 1.0
    assert admitted == ["r1"]


def test_signal_validation_and_wakes_waiting() -> None:
    store = InMemoryStateStore()
    wait = WaitRecord(stage="s", job="j", name="approve", deadline=500.0, created_at=1.0)
    _run(store, "r1", status=RunStatus.WAITING, waits=[wait])
    _run(store, "done", status=RunStatus.SUCCEEDED)
    clock = [10.0]
    control = ControlPlane(store=store, clock=lambda: clock[0])
    with pytest.raises(ControlError, match="non-empty string"):
        control.signal_receipt(run_id="r1", name="")
    with pytest.raises(NotFoundError):
        control.signal_receipt(run_id="missing", name="x")
    with pytest.raises(ConflictError, match="cannot signal"):
        control.signal_receipt(run_id="done", name="x")
    with pytest.raises(ControlError, match="not serializable"):
        control.signal_receipt(run_id="r1", name="x", payload=object())

    # A non-matching signal is buffered without waking the run.
    buffered = control.signal_receipt(run_id="r1", name="other", payload=1)
    assert buffered["run"]["status"] == "waiting"
    snapshot = store.snapshot(run_id="r1")
    assert snapshot is not None and snapshot.status is RunStatus.WAITING
    assert len(store.pending_signals(run_id="r1")) == 1

    woke = control.signal_receipt(run_id="r1", name="approve", payload={"ok": True})
    assert woke["run"]["status"] == "running"
    snapshot = store.snapshot(run_id="r1")
    assert snapshot is not None and snapshot.waits == []
    events = store.events(run_id="r1")
    resumed = [item for item in events if item.type is EventType.RUN_RESUMED]
    assert resumed and resumed[-1].data["reason"] == "signal"


def test_signal_store_error_mapping() -> None:
    class _RejectingStore(InMemoryStateStore):
        def add_signal(
            self,
            *,
            run_id: str,
            name: str,
            payload: Any = None,
            signal_id: str | None = None,
        ) -> tuple[SignalRecord, bool]:
            raise CrawlflowError("mailbox broke")

    store = _RejectingStore()
    _run(store)
    control = ControlPlane(store=store)
    with pytest.raises(NotFoundError, match="mailbox broke"):
        control.signal_receipt(run_id="r1", name="x")


def test_expire_wait_branches() -> None:
    store = InMemoryStateStore()
    wait = WaitRecord(stage="s", job="j", name="approve", deadline=50.0, created_at=1.0)
    _run(store, "waiting", status=RunStatus.WAITING, waits=[wait])
    _run(store, "running")
    clock = [10.0]
    control = ControlPlane(store=store, clock=lambda: clock[0])
    with pytest.raises(NotFoundError):
        control.expire_wait(run_id="missing", name="approve", deadline=50.0)
    assert control.expire_wait(run_id="running", name="approve", deadline=50.0) is None
    # Pending signal wins over the deadline.
    signal, created = store.add_signal(run_id="waiting", name="approve", payload=1)
    assert created is True
    assert control.expire_wait(run_id="waiting", name="approve", deadline=50.0) is None
    store.ack_signals(signal_ids=[signal.id])
    # Non-matching wait names are ignored.
    assert control.expire_wait(run_id="waiting", name="other", deadline=50.0) is None
    # The stored deadline must be <= the passed deadline.
    assert control.expire_wait(run_id="waiting", name="approve", deadline=40.0) is None
    # Clock is before the deadline.
    assert control.expire_wait(run_id="waiting", name="approve", deadline=50.0) is None
    clock[0] = 60.0
    assert (
        control.expire_wait(run_id="waiting", name="approve", deadline=50.0) is not None
    )


def test_expire_wait_success_queues_and_emits_timeout() -> None:
    store = InMemoryStateStore()
    wait = WaitRecord(stage="s", job="j", name="approve", deadline=50.0, created_at=1.0)
    _run(store, "waiting", status=RunStatus.WAITING, waits=[wait])
    clock = [100.0]
    admitted: list[str] = []
    control = ControlPlane(
        store=store,
        clock=lambda: clock[0],
        admit=lambda run_id: admitted.append(run_id) or True,
    )
    summary = control.expire_wait(run_id="waiting", name="approve", deadline=50.0)
    assert summary is not None
    assert admitted == ["waiting"]
    snapshot = store.snapshot(run_id="waiting")
    assert snapshot is not None
    assert snapshot.status is RunStatus.QUEUED
    # Timeout keeps the WaitRecord so the retried stage can raise WaitTimeoutError.
    assert snapshot.waits == [wait]
    types = [event.type for event in store.events(run_id="waiting")]
    assert EventType.WAIT_TIMEOUT in types
    assert any(
        event.type is EventType.RUN_RESUMED and event.data["reason"] == "timeout"
        for event in store.events(run_id="waiting")
    )


def test_expire_wait_clock_boundary() -> None:
    store = InMemoryStateStore()
    wait = WaitRecord(stage="s", job="j", name="approve", deadline=50.0, created_at=1.0)
    _run(store, "r1", status=RunStatus.WAITING, waits=[wait])
    clock = [49.0]
    control = ControlPlane(store=store, clock=lambda: clock[0])
    assert control.expire_wait(run_id="r1", name="approve", deadline=50.0) is None
    clock[0] = 50.0
    assert control.expire_wait(run_id="r1", name="approve", deadline=50.0) is not None


def test_wake_waiting_conflict_retry_and_exhaustion() -> None:
    class _FlakyStore(InMemoryStateStore):
        def __init__(self, failures: int) -> None:
            super().__init__()
            self.failures = failures

        def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int:
            if self.failures > 0:
                self.failures -= 1
                raise SnapshotConflictError("conflict")
            return super().save_snapshot(
                snapshot=snapshot, expected_version=expected_version
            )

    wait = WaitRecord(stage="s", job="j", name="approve", deadline=None, created_at=1.0)
    flaky = _FlakyStore(1)
    _run(flaky, status=RunStatus.WAITING, waits=[wait])
    control = ControlPlane(store=flaky)
    result = control.signal_receipt(run_id="r1", name="approve", payload=1)
    assert result["run"]["status"] == "running"

    exhausted = _FlakyStore(3)
    _run(exhausted, status=RunStatus.WAITING, waits=[wait])
    control = ControlPlane(store=exhausted)
    with pytest.raises(ConflictError, match="being modified"):
        control._wake_waiting(
            run_id="r1", name="approve", reason="signal", clear_waits=True
        )


def test_wake_waiting_noop_for_non_waiting_run() -> None:
    store = InMemoryStateStore()
    _run(store, "r1", status=RunStatus.RUNNING)
    control = ControlPlane(store=store)
    control._wake_waiting(
        run_id="r1", name="approve", reason="signal", clear_waits=True
    )
    assert store.snapshot(run_id="r1").status is RunStatus.RUNNING  # type: ignore[union-attr]


def test_cancel_clears_terminal_scope() -> None:
    store = InMemoryStateStore()
    _run(store, "r1", status=RunStatus.RUNNING)
    terminal: list[str] = []
    control = ControlPlane(
        store=store, on_terminal=lambda run_id: terminal.append(run_id)
    )
    result = control.cancel(run_id="r1")
    assert result["status"] == "cancelled"
    assert terminal == ["r1"]
    event = store.events(run_id="r1")[0]
    assert event.type is EventType.RUN_CANCELLED
    assert event.data == {}


def _wait_flow() -> Flow[Any]:
    def gate(ctx: Any) -> None:
        ctx.state["answer"] = ctx.wait("approve", timeout=5.0)

    def quick(ctx: Any) -> None:
        ctx.state["done"] = True

    gate_stage = Stage(name="gate", jobs=(Job(gate, name="wait"),))
    quick_stage = Stage(name="quick", jobs=(Job(quick, name="quick"),))
    return Flow(
        name="waitflow",
        entry=link(gate_stage, quick_stage),
    )


class _RejectingCodec:
    def dumps(self, value: Any) -> str:
        text = json.dumps(value, default=str)
        if "not-serializable" in text:
            raise TypeError("rejected by the test codec")
        return text

    def loads(self, text: str) -> Any:
        return json.loads(text)


@pytest.fixture
def http_client() -> Any:
    pytest.importorskip("fastapi")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    store = InMemoryStateStore(codec=_RejectingCodec())
    app_obj = App(
        store=store,
        flows=[_wait_flow()],
        workers=1,
        poll_interval=0.02,
    )
    app_obj.open()
    api = FastAPI()
    api.include_router(app_obj.api_router())
    try:
        yield TestClient(api), app_obj, store
    finally:
        app_obj.close()


def test_rest_labels_query_and_start_fields(http_client: Any) -> None:
    client, app_obj, store = http_client
    first = client.post(
        "/api/v1/runs",
        json={
            "flow": "waitflow",
            "run_id": "r1",
            "labels": {"tenant": "a", "kind": "tax"},
            "priority": 3,
        },
    )
    assert first.status_code == 202
    assert first.json()["labels"] == {"tenant": "a", "kind": "tax"}
    assert first.json()["priority"] == 3
    second = client.post(
        "/api/v1/runs",
        json={
            "flow": "waitflow",
            "run_id": "r2",
            "labels": {"tenant": "b"},
            "delay": 60.0,
        },
    )
    assert second.status_code == 202
    assert second.json()["status"] == "queued"
    label = client.get("/api/v1/runs", params={"label": ["tenant:a", "kind:tax"]})
    assert label.status_code == 200
    assert [item["run_id"] for item in label.json()["items"]] == ["r1"]
    bad = client.get("/api/v1/runs", params={"label": "malformed"})
    assert bad.status_code == 400
    # wait until r1 is waiting, then complete it via the signal endpoint
    deadline = time.time() + 3
    while time.time() < deadline:
        snap = store.snapshot(run_id="r1")
        if snap is not None and snap.status is RunStatus.WAITING:
            break
        time.sleep(0.02)
    assert store.snapshot(run_id="r1").status is RunStatus.WAITING  # type: ignore[union-attr]
    signaled = client.post(
        "/api/v1/runs/r1/signals/approve", json={"payload": {"ok": True}}
    )
    assert signaled.status_code == 202
    deadline = time.time() + 3
    while time.time() < deadline:
        snap = store.snapshot(run_id="r1")
        if snap is not None and snap.status is RunStatus.SUCCEEDED:
            break
        time.sleep(0.02)
    assert store.snapshot(run_id="r1").state["answer"] == {"ok": True}  # type: ignore[union-attr]
    conflict = client.post("/api/v1/runs/r1/signals/approve", json={"payload": 1})
    assert conflict.status_code == 409
    missing = client.post("/api/v1/runs/missing/signals/approve", json={"payload": 1})
    assert missing.status_code == 404
    bad_payload = client.post(
        "/api/v1/runs/r2/signals/approve", json={"payload": "not-serializable"}
    )
    assert bad_payload.status_code == 400
    invalid = client.post(
        "/api/v1/runs", json={"flow": "waitflow", "run_id": "r3", "delay": -1}
    )
    assert invalid.status_code == 400
    assert app_obj.flows() == ["waitflow"]
