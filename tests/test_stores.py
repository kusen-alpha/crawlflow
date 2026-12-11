from __future__ import annotations

from typing import Any

import pytest
from helpers import make_snapshot

from crawlflow import (
    CommandError,
    CommandKind,
    CommandStatus,
    EventType,
    InMemoryStateStore,
    RunEvent,
    RunExistsError,
    RunNotFoundError,
    RunStatus,
    SnapshotConflictError,
    SQLiteStateStore,
    StageStatus,
    StateSerializationError,
)


def make_event(run_id: str, event_type: EventType) -> RunEvent:
    return RunEvent(run_id=run_id, seq=0, type=event_type, at=1.0, data={"k": "v"})


def build_store(kind: str, tmp_path: Any, **kwargs: Any) -> Any:
    if kind == "memory":
        return InMemoryStateStore(**kwargs)
    return SQLiteStateStore(str(tmp_path / "runs.db"), **kwargs)


def test_create_and_roundtrip(store: Any) -> None:
    created = store.create_run(snapshot=make_snapshot())

    assert created.version == 1
    loaded = store.snapshot(run_id="r1")
    assert loaded is not None
    assert loaded.flow_name == "demo"
    assert loaded.state == {"n": 1}
    assert loaded.stages["collect"].status is StageStatus.PENDING

    loaded.state["n"] = 999
    assert store.snapshot(run_id="r1").state == {"n": 1}


def test_duplicate_create_rejected(store: Any) -> None:
    store.create_run(snapshot=make_snapshot())
    with pytest.raises(RunExistsError):
        store.create_run(snapshot=make_snapshot())


def test_save_snapshot_cas(store: Any) -> None:
    created = store.create_run(snapshot=make_snapshot())

    created.status = RunStatus.SUCCEEDED
    new_version = store.save_snapshot(snapshot=created, expected_version=1)
    assert new_version == 2
    assert store.snapshot(run_id="r1").status is RunStatus.SUCCEEDED

    with pytest.raises(SnapshotConflictError):
        store.save_snapshot(snapshot=created, expected_version=1)

    with pytest.raises(RunNotFoundError):
        store.save_snapshot(snapshot=make_snapshot(run_id="missing"), expected_version=1)


def test_events_sequence_and_filter(store: Any) -> None:
    store.create_run(snapshot=make_snapshot())

    first = store.append_event(event=make_event("r1", EventType.RUN_STARTED))
    second = store.append_event(event=make_event("r1", EventType.STAGE_STARTED))
    store.append_event(event=make_event("r1", EventType.STAGE_SUCCEEDED))

    assert (first.seq, second.seq) == (1, 2)
    assert [event.seq for event in store.events(run_id="r1")] == [1, 2, 3]
    assert [event.seq for event in store.events(run_id="r1", after_seq=1)] == [2, 3]
    assert store.events(run_id="r1")[0].data == {"k": "v"}

    with pytest.raises(RunNotFoundError):
        store.append_event(event=make_event("missing", EventType.RUN_STARTED))


def test_runs_filter_and_order(store: Any) -> None:
    first = store.create_run(snapshot=make_snapshot(run_id="r1"))
    second = store.create_run(snapshot=make_snapshot(run_id="r2"))

    first.status = RunStatus.FAILED
    first.updated_at = 10.0
    store.save_snapshot(snapshot=first, expected_version=1)

    second.status = RunStatus.SUCCEEDED
    second.updated_at = 20.0
    store.save_snapshot(snapshot=second, expected_version=1)

    ordered = store.runs()
    assert [item.run_id for item in ordered] == ["r2", "r1"]
    assert [item.run_id for item in store.runs(status=RunStatus.FAILED)] == ["r1"]
    assert len(store.runs(limit=1)) == 1


def test_commands_lifecycle(store: Any) -> None:
    store.create_run(snapshot=make_snapshot())

    first = store.enqueue_command(run_id="r1", stage="parse")
    again = store.enqueue_command(run_id="r1", stage="parse")
    assert first.id == again.id
    assert first.status is CommandStatus.PENDING

    claimed = store.claim_command(worker_id="w1")
    assert claimed is not None
    assert claimed.id == first.id
    assert claimed.claimed_by == "w1"
    assert store.claim_command(worker_id="w2") is None

    with pytest.raises(CommandError):
        store.complete_command(command_id=first.id, result="ok", worker_id="w2")
    store.complete_command(command_id=first.id, result="ok", worker_id="w1")
    assert store.claim_command(worker_id="w3") is None

    fresh = store.enqueue_command(run_id="r1", stage="parse")
    assert fresh.id != first.id

    with pytest.raises(CommandError):
        store.complete_command(command_id="missing", result="ok", worker_id="w1")

    with pytest.raises(RunNotFoundError):
        store.enqueue_command(run_id="missing", stage="parse")


def test_start_command_has_no_stage(store: Any) -> None:
    store.create_run(snapshot=make_snapshot())

    start = store.enqueue_command(run_id="r1", kind=CommandKind.START)
    assert start.stage is None
    assert start.kind is CommandKind.START

    retry = store.enqueue_command(run_id="r1", stage="parse", kind=CommandKind.RETRY)
    assert retry.id != start.id

    first = store.claim_command(worker_id="w1")
    second = store.claim_command(worker_id="w2")
    assert first is not None and second is not None
    assert {first.id, second.id} == {start.id, retry.id}
    assert {command.kind: command.stage for command in (first, second)} == {
        CommandKind.START: None,
        CommandKind.RETRY: "parse",
    }


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_event_retention_keeps_latest(kind: str, tmp_path: Any) -> None:
    store: Any = (
        InMemoryStateStore(max_events_per_run=3)
        if kind == "memory"
        else SQLiteStateStore(str(tmp_path / "runs.db"), max_events_per_run=3)
    )
    store.create_run(snapshot=make_snapshot())

    for _ in range(5):
        store.append_event(event=make_event("r1", EventType.STAGE_STARTED))

    remaining = store.events(run_id="r1")
    assert [event.seq for event in remaining] == [3, 4, 5]


def test_sqlite_cas_across_instances(tmp_path: Any) -> None:
    path = str(tmp_path / "runs.db")
    writer = SQLiteStateStore(path)
    other = SQLiteStateStore(path)

    created = writer.create_run(snapshot=make_snapshot())
    created.status = RunStatus.SUCCEEDED
    assert writer.save_snapshot(snapshot=created, expected_version=1) == 2

    assert other.snapshot(run_id="r1").version == 2
    with pytest.raises(SnapshotConflictError):
        other.save_snapshot(snapshot=created, expected_version=1)


def test_sqlite_rejects_non_serializable_state(tmp_path: Any) -> None:
    store = SQLiteStateStore(str(tmp_path / "runs.db"))
    snapshot = make_snapshot()
    snapshot.state["bad"] = object()

    with pytest.raises(StateSerializationError):
        store.create_run(snapshot=snapshot)


def test_sqlite_memory_path_rejected(tmp_path: Any) -> None:
    with pytest.raises(ValueError):
        SQLiteStateStore(":memory:")


def test_events_limit_stops_at_the_bound(store: Any) -> None:
    store.create_run(snapshot=make_snapshot())
    for _ in range(5):
        store.append_event(event=make_event("r1", EventType.STAGE_STARTED))

    assert [event.seq for event in store.events(run_id="r1", limit=2)] == [1, 2]
    assert [event.seq for event in store.events(run_id="r1", after_seq=2, limit=2)] == [
        3,
        4,
    ]


def test_snapshot_can_skip_the_state_blob(store: Any) -> None:
    created = store.create_run(snapshot=make_snapshot())
    assert created.state == {"n": 1}

    staged = store.snapshot(run_id="r1", include_state=False)
    assert staged is not None
    assert staged.state == {}
    assert set(staged.stages) == {"collect", "parse"}


def test_run_status_does_not_load_a_snapshot(store: Any) -> None:
    store.create_run(snapshot=make_snapshot(status=RunStatus.PAUSED))
    assert store.run_status(run_id="r1") is RunStatus.PAUSED
    assert store.run_status(run_id="missing") is None


def test_memory_rejects_non_serializable_state() -> None:
    store = InMemoryStateStore()
    snapshot = make_snapshot()
    snapshot.state["bad"] = object()

    with pytest.raises(StateSerializationError):
        store.create_run(snapshot=snapshot)


class FakeClock:
    def __init__(self, now: float = 100.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_command_lease_reclaims_stale_claims(kind: str, tmp_path: Any) -> None:
    clock = FakeClock()
    store: Any = (
        InMemoryStateStore(command_lease=10.0, clock=clock)
        if kind == "memory"
        else SQLiteStateStore(str(tmp_path / "runs.db"), command_lease=10.0, clock=clock)
    )
    store.create_run(snapshot=make_snapshot())
    store.enqueue_command(run_id="r1", stage="parse")

    first = store.claim_command(worker_id="w1")
    assert first is not None
    clock.now += 5.0
    assert store.claim_command(worker_id="w2") is None

    clock.now += 6.0
    second = store.claim_command(worker_id="w2")
    assert second is not None
    assert second.id == first.id
    assert second.claimed_by == "w2"


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_command_lease_must_be_positive(kind: str, tmp_path: Any) -> None:
    with pytest.raises(ValueError):
        if kind == "memory":
            InMemoryStateStore(command_lease=0)
        else:
            SQLiteStateStore(str(tmp_path / "runs.db"), command_lease=0)


def test_children_lists_direct_children(store: Any) -> None:
    store.create_run(snapshot=make_snapshot(run_id="parent"))
    store.create_run(snapshot=make_snapshot(run_id="kid-b", parent_run_id="parent"))
    store.create_run(snapshot=make_snapshot(run_id="kid-a", parent_run_id="parent"))
    store.create_run(snapshot=make_snapshot(run_id="other"))

    children = store.children(run_id="parent")
    assert [child.run_id for child in children] == ["kid-b", "kid-a"]
    assert all(child.parent_run_id == "parent" for child in children)
    assert store.children(run_id="other") == []


def test_snapshot_of_unknown_run_is_none(store: Any) -> None:
    assert store.snapshot(run_id="missing") is None
    assert store.snapshot(run_id="missing", include_state=False) is None


def test_events_of_unknown_run_are_empty(store: Any) -> None:
    store.create_run(snapshot=make_snapshot())

    assert store.events(run_id="missing") == []
    assert store.events(run_id="missing", after_seq=3) == []
    assert store.events(run_id="missing", limit=2) == []


def test_check_state_reports_serializability(store: Any) -> None:
    store.check_state(state={"n": 1, "nested": {"a": [1, 2]}})

    with pytest.raises(StateSerializationError):
        store.check_state(state={"bad": object()})


def test_save_snapshot_persists_changed_state_and_stages(store: Any) -> None:
    created = store.create_run(snapshot=make_snapshot())

    created.state["n"] = 2
    created.stages["parse"].status = StageStatus.SUCCEEDED
    created.stages["parse"].attempts = 1
    created.stages["parse"].visits = 1
    created.stages["parse"].finished_at = 3.0
    assert store.save_snapshot(snapshot=created, expected_version=1) == 2

    loaded = store.snapshot(run_id="r1")
    assert loaded is not None
    assert loaded.state == {"n": 2}
    assert loaded.stages["parse"].status is StageStatus.SUCCEEDED
    assert loaded.stages["parse"].attempts == 1
    assert loaded.stages["parse"].visits == 1
    assert loaded.stages["parse"].finished_at == 3.0
    assert loaded.stages["collect"].status is StageStatus.PENDING


def test_renew_command_only_serves_the_claimant(store: Any) -> None:
    store.create_run(snapshot=make_snapshot())
    pending = store.enqueue_command(run_id="r1", stage="parse")

    assert not store.renew_command(command_id="missing", worker_id="w1")
    assert not store.renew_command(command_id=pending.id, worker_id="w1")

    claimed = store.claim_command(worker_id="w1")
    assert claimed is not None
    assert not store.renew_command(command_id=claimed.id, worker_id="w2")
    assert store.renew_command(command_id=claimed.id, worker_id="w1")

    store.complete_command(command_id=claimed.id, result="ok", worker_id="w1")
    assert not store.renew_command(command_id=claimed.id, worker_id="w1")


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_max_events_per_run_must_be_at_least_one(kind: str, tmp_path: Any) -> None:
    with pytest.raises(ValueError):
        build_store(kind, tmp_path, max_events_per_run=0)
    with pytest.raises(ValueError):
        build_store(kind, tmp_path, max_events_per_run=-1)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_command_lease_is_exposed(kind: str, tmp_path: Any) -> None:
    assert build_store(kind, tmp_path).command_lease is None
    assert build_store(kind, tmp_path, command_lease=7.5).command_lease == 7.5
