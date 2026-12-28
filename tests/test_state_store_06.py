from __future__ import annotations

from typing import Any

import pytest

from crawlflow import (
    CommandStatus,
    EventType,
    InMemoryStateStore,
    RunEvent,
    RunSnapshot,
    RunStatus,
    SignalRecord,
    SQLiteStateStore,
    StageSnapshot,
    WaitRecord,
)
from crawlflow.errors import RunNotFoundError, StateSerializationError
from crawlflow.hooks import EventHooks


@pytest.fixture(params=["memory", "sqlite"])
def clocked_store(request: pytest.FixtureRequest, tmp_path: Any) -> Any:
    clock = [100.0]
    if request.param == "memory":
        store: Any = InMemoryStateStore(clock=lambda: clock[0])
    else:
        store = SQLiteStateStore(str(tmp_path / "runs.db"), clock=lambda: clock[0])
    return store, clock


def _create(
    store: Any,
    run_id: str,
    *,
    status: RunStatus = RunStatus.RUNNING,
    labels: dict[str, str] | None = None,
    priority: int = 0,
    waits: list[WaitRecord] | None = None,
) -> RunSnapshot:
    snapshot = RunSnapshot(
        run_id=run_id,
        flow_name="f",
        status=status,
        version=0,
        created_at=10.0,
        updated_at=10.0,
        stages={"s": StageSnapshot(name="s")},
        state={"x": 1},
        labels=labels or {},
        priority=priority,
        waits=waits or [],
    )
    return store.create_run(snapshot=snapshot)


def test_metadata_and_waits_roundtrip(clocked_store: Any) -> None:
    store, _clock = clocked_store
    waits = [
        WaitRecord(stage="s", job="j", name="approve", deadline=200.0, created_at=10.0),
        WaitRecord(stage="s", job=None, name="gate", deadline=None, created_at=11.0),
    ]
    _create(store, "r1", labels={"tenant": "a"}, priority=3, waits=waits)
    snapshot = store.snapshot(run_id="r1")
    assert snapshot is not None
    assert snapshot.labels == {"tenant": "a"}
    assert snapshot.priority == 3
    assert snapshot.waits == waits
    summary = store.runs()[0]
    assert summary.labels == {"tenant": "a"}
    assert summary.priority == 3


def test_runs_label_filtering(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _create(store, "r1", labels={"tenant": "a", "kind": "tax"})
    _create(store, "r2", labels={"tenant": "b"})
    _create(store, "r3", status=RunStatus.QUEUED, labels={"tenant": "a"})
    found = store.runs(labels={"tenant": "a"})
    assert {item.run_id for item in found} == {"r1", "r3"}
    assert store.runs(labels={"tenant": "a", "kind": "tax"})[0].run_id == "r1"
    assert store.runs(labels={"tenant": "missing"}) == []
    by_status = store.runs(status=RunStatus.QUEUED, labels={"tenant": "a"})
    assert [item.run_id for item in by_status] == ["r3"]


def test_commands_due_priority_and_dedupe(clocked_store: Any) -> None:
    store, clock = clocked_store
    _create(store, "running", status=RunStatus.RUNNING)
    _create(store, "queued", status=RunStatus.QUEUED)
    later = store.enqueue_command(
        run_id="running", stage="s2", due_at=200.0, priority=1
    )
    early = store.enqueue_command(
        run_id="running", stage="s1", due_at=150.0, priority=0
    )
    assert later.due_at == 200.0
    assert later.priority == 1
    store.enqueue_command(run_id="running", stage="s3", due_at=300.0, priority=99)
    store.enqueue_command(run_id="queued", due_at=50.0, priority=100)
    assert store.next_pending_due(run_id="running") == 150.0
    assert store.next_pending_due(run_id="queued") == 50.0
    assert store.next_pending_due(run_id="missing") is None
    assert store.has_open_command(run_id="running")
    assert not store.has_open_command(run_id="missing")

    # Same pending key dedupes, even with different due/priority.
    duplicate = store.enqueue_command(
        run_id="running", stage="s2", due_at=999.0, priority=0
    )
    assert duplicate.id == later.id

    # Queued runs are never claimed even if due.
    claimed = store.claim_command(worker_id="w", now=160.0)
    assert claimed is not None
    assert claimed.id == early.id
    assert claimed.status is CommandStatus.CLAIMED
    clock[0] = 250.0
    second = store.claim_command(worker_id="w", now=250.0)
    assert second is not None and second.id == later.id
    assert store.claim_command(worker_id="w", now=250.0) is None

    # Claimed commands do not block enqueueing the next attempt.
    new_id = store.enqueue_command(
        run_id="running", stage="s4", due_at=260.0, priority=0
    )
    assert new_id.id not in (later.id, early.id)
    assert store.has_open_command(run_id="running")
    final_claim = store.claim_command(worker_id="w", now=260.0)
    assert final_claim is not None and final_claim.id == new_id.id

    # Completing commands closes the open-command window.
    store.complete_command(command_id=new_id.id, result="ok", worker_id="w")
    store.complete_command(command_id=claimed.id, result="ok", worker_id="w")
    store.complete_command(command_id=second.id, result="ok", worker_id="w")
    assert store.has_open_command(run_id="running")
    assert store.next_pending_due(run_id="running") == 300.0
    future = store.claim_command(worker_id="w", now=300.0)
    assert future is not None and future.stage == "s3"
    store.complete_command(command_id=future.id, result="ok", worker_id="w")
    assert not store.has_open_command(run_id="running")
    assert store.next_pending_due(run_id="running") is None


def test_try_admit_run_rules(clocked_store: Any) -> None:
    store, clock = clocked_store
    assert (
        store.try_admit_run(
            run_id="missing", active_limit=None, label_limits=None
        )
        is False
    )
    _create(store, "active", status=RunStatus.RUNNING, labels={"tenant": "a"})
    assert (
        store.try_admit_run(
            run_id="active", active_limit=None, label_limits=None
        )
        is False
    )
    _create(store, "q1", status=RunStatus.QUEUED, labels={"tenant": "a"})
    assert (
        store.try_admit_run(
            run_id="q1", active_limit=1, label_limits=None
        )
        is False
    )
    assert (
        store.try_admit_run(
            run_id="q1", active_limit=None, label_limits={"tenant:a": 1}
        )
        is False
    )
    # Label limits only apply to runs that match the spec.
    assert (
        store.try_admit_run(
            run_id="q1", active_limit=None, label_limits={"nosep": 1}
        )
        is True
    )
    assert store.snapshot(run_id="q1").status is RunStatus.RUNNING  # type: ignore[union-attr]
    # q1 was admitted with the default clock; now exercise an explicit timestamp
    # and a non-matching label spec.
    _create(store, "q2", status=RunStatus.QUEUED, labels={"tenant": "b"})
    assert (
        store.try_admit_run(
            run_id="q2", active_limit=None, label_limits={"tenant:a": 5}, now=123.0
        )
        is True
    )
    admitted = store.snapshot(run_id="q2")
    assert admitted is not None and admitted.updated_at == 123.0
    assert clock[0] == 100.0


def test_signal_mailbox(clocked_store: Any) -> None:
    store, clock = clocked_store
    _create(store, "r1")
    clock[0] = 101.0
    first, first_created = store.add_signal(
        run_id="r1", name="approve", payload={"n": 1}
    )
    clock[0] = 102.0
    second, second_created = store.add_signal(run_id="r1", name="other", payload=None)
    clock[0] = 103.0
    third, third_created = store.add_signal(
        run_id="r1", name="approve", payload={"n": 2}
    )
    assert first_created is True and second_created is True and third_created is True
    assert first.status == "pending"
    assert first.acked_at is None
    assert isinstance(first, SignalRecord)
    named = store.pending_signals(run_id="r1", name="approve")
    assert [item.payload for item in named] == [{"n": 1}, {"n": 2}]
    all_pending = store.pending_signals(run_id="r1")
    assert [item.id for item in all_pending] == [first.id, second.id, third.id]
    assert store.pending_signals(run_id="r1", name="missing") == []

    store.ack_signals(signal_ids=[first.id, "unknown"])
    store.ack_signals(signal_ids=[first.id])
    assert [item.id for item in store.pending_signals(run_id="r1")] == [
        second.id,
        third.id,
    ]
    with pytest.raises(StateSerializationError):
        store.add_signal(run_id="r1", name="bad", payload=object())
    with pytest.raises(RunNotFoundError):
        store.add_signal(run_id="missing", name="x", payload=1)


def test_event_hooks_forwarding() -> None:
    store = InMemoryStateStore()
    hooks = EventHooks(store)
    _create(hooks, "r1", status=RunStatus.QUEUED, labels={"tenant": "a"})
    assert hooks.try_admit_run(
        run_id="r1", active_limit=None, label_limits=None, now=55.0
    )
    assert hooks.runs(labels={"tenant": "a"})[0].run_id == "r1"
    assert hooks.runs()[0].run_id == "r1"
    command = hooks.enqueue_command(
        run_id="r1", due_at=60.0, priority=2
    )
    assert command.priority == 2
    assert hooks.next_pending_due(run_id="r1") == 60.0
    assert hooks.has_open_command(run_id="r1")
    claimed = hooks.claim_command(worker_id="w", now=60.0)
    assert claimed is not None and claimed.id == command.id
    plain = hooks.enqueue_command(run_id="r1")
    assert plain.due_at >= 100.0
    claimed_plain = hooks.claim_command(worker_id="w")
    assert claimed_plain is not None
    signal, _created = hooks.add_signal(run_id="r1", name="n", payload=1)
    assert [item.id for item in hooks.pending_signals(run_id="r1", name="n")] == [
        signal.id
    ]
    hooks.ack_signals(signal_ids=[signal.id])
    assert hooks.pending_signals(run_id="r1", name="n") == []
    assert hooks.append_event(
        event=RunEvent(
            run_id="r1", seq=0, type=EventType.CUSTOM, at=1.0, data={"name": "evt"}
        )
    ).seq == 1
