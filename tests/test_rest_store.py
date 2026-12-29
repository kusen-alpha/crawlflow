from __future__ import annotations

import base64
import json
from typing import Any

import pytest

from crawlflow import (
    ConflictError,
    ControlError,
    ControlPlane,
    EventType,
    InMemoryStateStore,
    NotFoundError,
    RunEvent,
    RunSnapshot,
    RunStatus,
    SignalRecord,
    SQLiteStateStore,
    StageSnapshot,
    StageStatus,
    WaitRecord,
)
from crawlflow.errors import (
    RunNotFoundError,
    SignalConflictError,
    SnapshotConflictError,
)
from crawlflow.state import EventPosition, RunQuery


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
    flow: str = "f",
    status: RunStatus = RunStatus.RUNNING,
    labels: dict[str, str] | None = None,
    priority: int = 0,
    created: float = 10.0,
    updated: float = 10.0,
    stage_status: StageStatus = StageStatus.PENDING,
    waits: list[WaitRecord] | None = None,
) -> RunSnapshot:
    snapshot = RunSnapshot(
        run_id=run_id,
        flow_name=flow,
        status=status,
        version=0,
        created_at=created,
        updated_at=updated,
        stages={
            "s": StageSnapshot(name="s", status=stage_status),
        },
        state={"x": 1},
        labels=labels or {},
        priority=priority,
        waits=waits or [],
    )
    return store.create_run(snapshot=snapshot)


def _seed_runs(store: Any) -> None:
    _create(
        store,
        "r1",
        flow="f1",
        status=RunStatus.RUNNING,
        labels={"tenant": "a", "kind": "tax"},
        priority=1,
        created=100.0,
        updated=500.0,
    )
    _create(
        store,
        "r2",
        flow="f2",
        status=RunStatus.FAILED,
        labels={"tenant": "a"},
        priority=5,
        created=200.0,
        updated=400.0,
    )
    _create(
        store,
        "r3",
        flow="f1",
        status=RunStatus.SUCCEEDED,
        labels={"tenant": "b"},
        priority=5,
        created=300.0,
        updated=300.0,
    )
    _create(
        store,
        "r4",
        flow="f1",
        status=RunStatus.RUNNING,
        labels={"tenant": "a", "kind": "x"},
        priority=0,
        created=400.0,
        updated=200.0,
    )


def _ids(rows: list[Any]) -> list[str]:
    return [item.run_id for item in rows]


def test_query_runs_filters_and_ordering(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _seed_runs(store)

    assert _ids(store.query_runs(query=RunQuery())) == ["r1", "r2", "r3", "r4"]
    assert _ids(
        store.query_runs(query=RunQuery(statuses=(RunStatus.RUNNING,)))
    ) == ["r1", "r4"]
    assert _ids(store.query_runs(query=RunQuery(flow_name="f1"))) == ["r1", "r3", "r4"]
    assert _ids(
        store.query_runs(query=RunQuery(labels=(("tenant", "a"),)))
    ) == ["r1", "r2", "r4"]
    assert _ids(
        store.query_runs(
            query=RunQuery(labels=(("tenant", "a"), ("kind", "tax")))
        )
    ) == ["r1"]
    assert _ids(
        store.query_runs(
            query=RunQuery(labels=(("tenant", "b"), ("kind", "tax")))
        )
    ) == []
    assert _ids(
        store.query_runs(query=RunQuery(created_after=200.0, created_before=300.0))
    ) == ["r2", "r3"]
    assert _ids(
        store.query_runs(query=RunQuery(updated_after=300.0, updated_before=400.0))
    ) == ["r2", "r3"]
    assert _ids(
        store.query_runs(query=RunQuery(sort_by="created_at", descending=True))
    ) == ["r4", "r3", "r2", "r1"]
    assert _ids(
        store.query_runs(query=RunQuery(sort_by="created_at", descending=False))
    ) == ["r1", "r2", "r3", "r4"]
    assert _ids(
        store.query_runs(query=RunQuery(sort_by="priority", descending=True))
    ) == ["r2", "r3", "r1", "r4"]
    assert _ids(
        store.query_runs(query=RunQuery(sort_by="priority", descending=False))
    ) == ["r4", "r1", "r2", "r3"]
    assert _ids(store.query_runs(query=RunQuery(limit=2))) == ["r1", "r2"]

    assert store.count_runs(query=RunQuery()) == 4
    assert store.count_runs(query=RunQuery(statuses=(RunStatus.RUNNING,))) == 2
    assert store.count_runs(
        query=RunQuery(
            statuses=(RunStatus.RUNNING,),
            flow_name="f1",
            labels=(("tenant", "a"),),
            created_after=50.0,
            created_before=450.0,
            updated_after=150.0,
            updated_before=600.0,
        )
    ) == 2


def test_query_runs_cursor_pages(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _seed_runs(store)

    # Descending: value < cursor, ties broken by run_id ascending.
    assert _ids(
        store.query_runs(query=RunQuery(after=(500.0, "r0"), limit=2))
    ) == ["r1", "r2"]
    assert _ids(
        store.query_runs(query=RunQuery(after=(500.0, "r9"), limit=2))
    ) == ["r2", "r3"]
    # Ascending: value > cursor, ties broken by run_id ascending.
    assert _ids(
        store.query_runs(
            query=RunQuery(
                sort_by="created_at", descending=False, after=(200.0, "r2"), limit=2
            )
        )
    ) == ["r3", "r4"]
    assert _ids(
        store.query_runs(
            query=RunQuery(
                sort_by="priority",
                descending=False,
                after=(0, "r0"),
                limit=2,
            )
        )
    ) == ["r4", "r1"]


def test_all_events_filters_cursor_and_empty_types(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _create(store, "r1")
    _create(store, "r2")

    def add(run_id: str, event_type: EventType, at: float, **data: Any) -> None:
        store.append_event(
            event=RunEvent(
                run_id=run_id,
                seq=0,
                type=event_type,
                at=at,
                stage="s" if event_type is EventType.STAGE_STARTED else None,
                data=data,
            )
        )

    add("r1", EventType.RUN_STARTED, 10.0)
    add("r1", EventType.STAGE_STARTED, 10.0)
    add("r2", EventType.RUN_STARTED, 10.0)
    add("r1", EventType.RUN_SUCCEEDED, 20.0)

    def names(events: list[RunEvent]) -> list[tuple[str, int, str]]:
        return [(item.run_id, item.seq, item.type.value) for item in events]

    assert names(store.all_events()) == [
        ("r1", 1, "run_started"),
        ("r1", 2, "stage_started"),
        ("r2", 1, "run_started"),
        ("r1", 3, "run_succeeded"),
    ]
    assert names(store.all_events(run_id="r1")) == [
        ("r1", 1, "run_started"),
        ("r1", 2, "stage_started"),
        ("r1", 3, "run_succeeded"),
    ]
    assert names(store.all_events(types=(EventType.RUN_STARTED,))) == [
        ("r1", 1, "run_started"),
        ("r2", 1, "run_started"),
    ]
    assert store.all_events(types=()) == []
    assert names(store.all_events(limit=2)) == [
        ("r1", 1, "run_started"),
        ("r1", 2, "stage_started"),
    ]
    assert names(store.all_events(after=EventPosition(at=10.0, run_id="r1", seq=1))) == [
        ("r1", 2, "stage_started"),
        ("r2", 1, "run_started"),
        ("r1", 3, "run_succeeded"),
    ]
    assert names(
        store.all_events(after=EventPosition(at=10.0, run_id="r2", seq=1))
    ) == [("r1", 3, "run_succeeded")]


def test_commands_listing_and_delete_run(clocked_store: Any) -> None:
    store, clock = clocked_store
    _create(store, "r1")
    _create(store, "r2")
    clock[0] = 101.0
    first = store.enqueue_command(run_id="r1", stage="s1")
    clock[0] = 102.0
    second = store.enqueue_command(run_id="r1", stage="s2")
    clock[0] = 103.0
    other = store.enqueue_command(run_id="r2", stage="s1")

    assert [item.id for item in store.commands()] == [
        other.id,
        second.id,
        first.id,
    ]
    assert [item.id for item in store.commands(run_id="r1")] == [
        second.id,
        first.id,
    ]
    assert [item.id for item in store.commands(run_id="r1", limit=1)] == [second.id]

    signal, _ = store.add_signal(run_id="r1", name="n", payload=1)
    assert store.claim_run(run_id="r1", owner="owner-1", lease=30.0)
    assert store.delete_run(run_id="r1", expected_version=1) is None
    assert store.snapshot(run_id="r1") is None
    assert store.events(run_id="r1") == []
    assert store.commands(run_id="r1") == []
    assert store.pending_signals(run_id="r1") == []
    assert store.run_owner(run_id="r1") is None
    assert [item.id for item in store.commands(run_id="r2")] == [other.id]
    assert signal.id

    with pytest.raises(RunNotFoundError):
        store.delete_run(run_id="r1")
    with pytest.raises(SnapshotConflictError):
        store.delete_run(run_id="r2", expected_version=99)
    assert store.delete_run(run_id="r2", expected_version=1) is None


def test_signal_idempotency_store(clocked_store: Any) -> None:
    store, clock = clocked_store
    _create(store, "r1")
    _create(store, "r2")

    first, created = store.add_signal(run_id="r1", name="approve", payload={"n": 1})
    assert created is True and first.id
    keyed, created = store.add_signal(
        run_id="r1", name="approve", payload={"n": 1}, signal_id="key-1"
    )
    assert created is True and keyed.id == "key-1"
    assert store.signal_record(signal_id="key-1") == keyed
    assert store.signal_record(signal_id="missing") is None
    clock[0] = 200.0
    replay, created = store.add_signal(
        run_id="r1", name="approve", payload={"n": 1}, signal_id="key-1"
    )
    assert created is False
    assert replay.id == "key-1"
    assert replay.created_at == keyed.created_at
    assert len(store.pending_signals(run_id="r1")) == 2

    with pytest.raises(SignalConflictError):
        store.add_signal(
            run_id="r1", name="approve", payload={"n": 2}, signal_id="key-1"
        )
    with pytest.raises(SignalConflictError):
        store.add_signal(
            run_id="r1", name="other", payload={"n": 1}, signal_id="key-1"
        )
    with pytest.raises(SignalConflictError):
        store.add_signal(
            run_id="r2", name="approve", payload={"n": 1}, signal_id="key-1"
        )


def test_control_runs_page_and_validation(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _seed_runs(store)
    control = ControlPlane(store=store)

    page = control.runs_page(limit=2)
    assert [item["run_id"] for item in page["items"]] == ["r1", "r2"]
    assert page["has_more"] is True
    assert page["total"] == 4
    assert page["next_cursor"] is not None
    rest = control.runs_page(limit=2, cursor=page["next_cursor"])
    assert [item["run_id"] for item in rest["items"]] == ["r3", "r4"]
    assert rest["has_more"] is False
    assert rest["next_cursor"] is None
    assert rest["total"] == 4

    by_priority = control.runs_page(sort="priority", order="asc", limit=1)
    assert [item["run_id"] for item in by_priority["items"]] == ["r4"]
    assert by_priority["next_cursor"] is not None
    by_priority_rest = control.runs_page(
        sort="priority", order="asc", limit=2, cursor=by_priority["next_cursor"]
    )
    assert [item["run_id"] for item in by_priority_rest["items"]] == ["r1", "r2"]

    created = control.runs_page(sort="created_at", statuses=["succeeded"], flow="f1")
    assert [item["run_id"] for item in created["items"]] == ["r3"]

    with pytest.raises(ControlError) as bad_status:
        control.runs_page(statuses=["exploded"])
    assert bad_status.value.code == "invalid_status"
    with pytest.raises(ControlError) as bad_sort:
        control.runs_page(sort="nope")
    assert bad_sort.value.code == "invalid_sort"
    with pytest.raises(ControlError) as bad_order:
        control.runs_page(order="sideways")
    assert bad_order.value.code == "invalid_order"
    with pytest.raises(ControlError) as bad_labels:
        control.runs_page(labels="tenant:a")  # type: ignore[arg-type]
    assert bad_labels.value.code == "invalid_labels"
    with pytest.raises(ControlError) as bad_label_value:
        control.runs_page(labels={"tenant": 1})  # type: ignore[dict-item]
    assert bad_label_value.value.code == "invalid_labels"
    with pytest.raises(ControlError) as bad_limit:
        control.runs_page(limit=0)
    assert bad_limit.value.code == "invalid_limit"


def _cursor(payload: Any) -> str:
    raw = json.dumps(payload, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def test_control_run_cursor_validation(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _seed_runs(store)
    control = ControlPlane(store=store)

    for raw in (
        "!!!",
        _cursor([]),
        _cursor({"v": 2, "s": "updated_at", "d": True, "k": 1.0, "id": "r1"}),
        _cursor({"v": 1, "s": "updated_at", "d": False, "k": 1.0, "id": "r1"}),
        _cursor({"v": 1, "s": "updated_at", "d": True, "k": True, "id": "r1"}),
        _cursor({"v": 1, "s": "updated_at", "d": True, "k": 1.0}),
        _cursor({"v": 1, "s": "updated_at", "d": True, "k": 1.0, "id": ""}),
        _cursor({"v": 1, "s": "priority", "d": True, "k": 1.5, "id": "r1"}),
    ):
        with pytest.raises(ControlError) as error:
            control.runs_page(cursor=raw)
        assert error.value.code == "invalid_cursor"

    priority_page = control.runs_page(sort="priority", limit=1)
    assert priority_page["next_cursor"] is not None
    valid = control.runs_page(sort="priority", limit=1, cursor=priority_page["next_cursor"])
    assert len(valid["items"]) == 1
    time_page = control.runs_page(sort="created_at", limit=1)
    assert time_page["next_cursor"] is not None
    valid_time = control.runs_page(
        sort="created_at", limit=1, cursor=time_page["next_cursor"]
    )
    assert len(valid_time["items"]) == 1


def test_control_events_page_and_feed(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _create(store, "r1")
    for index in range(3):
        store.append_event(
            event=RunEvent(
                run_id="r1",
                seq=0,
                type=EventType.CUSTOM if index % 2 else EventType.RUN_STARTED,
                at=10.0 + index,
                stage=None,
                data={"index": index},
            )
        )
    control = ControlPlane(store=store)

    page = control.events_page(run_id="r1", limit=2)
    assert [item["seq"] for item in page["items"]] == [1, 2]
    assert page["has_more"] is True
    assert page["next_after_seq"] == 2
    rest = control.events_page(run_id="r1", after_seq=2, limit=2)
    assert [item["seq"] for item in rest["items"]] == [3]
    assert rest["has_more"] is False
    assert rest["next_after_seq"] == 3
    empty = control.events_page(run_id="r1", after_seq=99, limit=2)
    assert empty["items"] == []
    assert empty["next_after_seq"] is None
    with pytest.raises(ControlError) as bad_after:
        control.events_page(run_id="r1", after_seq=-1)
    assert bad_after.value.code == "invalid_query"
    with pytest.raises(NotFoundError):
        control.events_page(run_id="missing")

    feed = control.events_feed(limit=2)
    assert [item["seq"] for item in feed["items"]] == [1, 2]
    assert feed["has_more"] is True
    assert feed["next_cursor"] is not None
    rest_feed = control.events_feed(limit=5, cursor=feed["next_cursor"])
    assert [item["seq"] for item in rest_feed["items"]] == [3]
    assert rest_feed["has_more"] is False
    assert rest_feed["next_cursor"] is None
    typed = control.events_feed(types=["custom"])
    assert [item["type"] for item in typed["items"]] == ["custom"]
    assert [item["seq"] for item in typed["items"]] == [2]
    assert control.events_feed(types=[])["items"] == []
    with pytest.raises(ControlError) as bad_type:
        control.events_feed(types=["bogus"])
    assert bad_type.value.code == "invalid_event_type"
    for raw in (
        "!!!",
        _cursor({"v": 1, "at": 1.0, "run": "r1", "seq": True}),
        _cursor({"v": 1, "at": 1.0, "run": "", "seq": 0}),
        _cursor({"v": 1, "at": 1.0, "run": "r1", "seq": -1}),
    ):
        with pytest.raises(ControlError) as error:
            control.events_feed(cursor=raw)
        assert error.value.code == "invalid_cursor"


def test_control_commands_page_and_delete(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _create(store, "r1")
    _create(store, "r2")
    for index in range(3):
        store.enqueue_command(run_id="r1", stage=f"s{index}")
    control = ControlPlane(store=store)

    page = control.commands_page(run_id="r1", limit=2)
    assert len(page["items"]) == 2
    assert page["has_more"] is True
    all_commands = control.commands_page(run_id="r1", limit=10)
    assert len(all_commands["items"]) == 3
    assert all_commands["has_more"] is False
    with pytest.raises(NotFoundError):
        control.commands_page(run_id="missing")

    with pytest.raises(ConflictError) as active:
        control.delete(run_id="r1")
    assert active.value.code == "run_not_terminal"

    _create(store, "done", status=RunStatus.SUCCEEDED)
    with pytest.raises(ConflictError) as stale:
        control.delete(run_id="done", expected_version=999)
    assert stale.value.code == "version_conflict"
    control.delete(run_id="done", expected_version=1)
    with pytest.raises(NotFoundError) as missing:
        control.delete(run_id="done")
    assert missing.value.code == "run_not_found"


def test_control_delete_rejects_open_commands(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _create(store, "busy", status=RunStatus.SUCCEEDED)
    store.enqueue_command(run_id="busy", stage="s")
    control = ControlPlane(store=store)
    with pytest.raises(ConflictError) as busy:
        control.delete(run_id="busy")
    assert busy.value.code == "run_busy"


def test_control_delete_race_maps_not_found(clocked_store: Any) -> None:
    store, _clock = clocked_store

    class _VanishingStore:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        def snapshot(
            self, *, run_id: str, include_state: bool = True
        ) -> RunSnapshot | None:
            snapshot: RunSnapshot | None = self._inner.snapshot(
                run_id=run_id, include_state=include_state
            )
            return snapshot

        def has_open_command(self, *, run_id: str) -> bool:
            return False

        def delete_run(
            self, *, run_id: str, expected_version: int | None = None
        ) -> None:
            raise RunNotFoundError(f"run {run_id!r} vanished")

    _create(store, "done", status=RunStatus.SUCCEEDED)
    control = ControlPlane(store=_VanishingStore(store))
    with pytest.raises(NotFoundError) as error:
        control.delete(run_id="done")
    assert error.value.code == "run_not_found"


def test_control_signal_idempotency_and_validation(clocked_store: Any) -> None:
    store, _clock = clocked_store
    wait = WaitRecord(stage="s", job=None, name="gate", deadline=None, created_at=1.0)
    _create(store, "r1", status=RunStatus.WAITING, waits=[wait])
    _create(store, "r2")
    _create(store, "done", status=RunStatus.SUCCEEDED)
    control = ControlPlane(store=store)

    receipt = control.signal_receipt(
        run_id="r1", name="gate", payload={"ok": True}, signal_id="sig-1"
    )
    assert receipt["created"] is True
    assert receipt["signal_id"] == "sig-1"
    assert receipt["run"]["status"] == "running"
    events_after_first = len(store.events(run_id="r1"))

    replay = control.signal_receipt(
        run_id="r1", name="gate", payload={"ok": True}, signal_id="sig-1"
    )
    assert replay["created"] is False
    assert replay["signal_id"] == "sig-1"
    assert len(store.events(run_id="r1")) == events_after_first

    assert control.signal_receipt(run_id="r2", name="other")["run_id"] == "r2"
    with pytest.raises(ConflictError) as conflict:
        control.signal_receipt(
            run_id="r2", name="gate", payload={"ok": False}, signal_id="sig-1"
        )
    assert conflict.value.code == "signal_conflict"
    with pytest.raises(ConflictError) as terminal:
        control.signal_receipt(run_id="done", name="gate")
    assert terminal.value.code == "run_terminal"
    with pytest.raises(ControlError) as bad_name:
        control.signal_receipt(run_id="r2", name="")
    assert bad_name.value.code == "invalid_signal"
    with pytest.raises(ControlError) as bad_name_type:
        control.signal_receipt(run_id="r2", name=123)  # type: ignore[arg-type]
    assert bad_name_type.value.code == "invalid_signal"
    with pytest.raises(ControlError) as bad_id:
        control.signal_receipt(run_id="r2", name="gate", signal_id="")
    assert bad_id.value.code == "invalid_signal"
    with pytest.raises(ControlError) as bad_payload:
        control.signal_receipt(run_id="r2", name="gate", payload=object())
    assert bad_payload.value.code == "state_not_serializable"


def test_control_versions_and_cas_branches(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _create(store, "r1")
    _create(store, "failed", status=RunStatus.FAILED, stage_status=StageStatus.FAILED)
    control = ControlPlane(store=store)

    paused = control.pause(run_id="r1", expected_version=1)
    assert paused["status"] == "paused"
    with pytest.raises(ConflictError) as stale:
        control.resume(run_id="r1", expected_version=1)
    assert stale.value.code == "version_conflict"

    current = store.snapshot(run_id="failed")
    assert current is not None
    with pytest.raises(ConflictError) as retry_stale:
        control.retry(run_id="failed", stage="s", expected_version=current.version + 10)
    assert retry_stale.value.code == "version_conflict"
    retried = control.retry(run_id="failed", stage="s", expected_version=current.version)
    assert retried["status"] == "pending"

    class _ConflictWrapper:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self.conflict = True

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        def save_snapshot(
            self, *, snapshot: RunSnapshot, expected_version: int
        ) -> int:
            if self.conflict:
                self.conflict = False
                raise SnapshotConflictError("injected")
            return int(
                self._inner.save_snapshot(
                    snapshot=snapshot, expected_version=expected_version
                )
            )

    race_store = _ConflictWrapper(store)
    _create(race_store, "race")
    race_control = ControlPlane(store=race_store)
    with pytest.raises(ConflictError) as raced:
        race_control.pause(run_id="race", expected_version=1)
    assert raced.value.code == "version_conflict"
    assert race_control.pause(run_id="race")["status"] == "paused"

    with pytest.raises(ConflictError) as inject_stale:
        control.inject(run_id="r1", state={"k": 1}, expected_version=1)
    assert inject_stale.value.code == "version_conflict"


def test_control_signal_store_race_paths(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _create(store, "r1")
    _create(store, "r2")

    class _SignalRaceStore:
        def __init__(self, inner: Any, mode: str) -> None:
            self._inner = inner
            self._mode = mode

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        def signal_record(self, *, signal_id: str) -> Any:
            return None

        def add_signal(self, **kwargs: Any) -> Any:
            if self._mode == "conflict":
                raise SignalConflictError("injected")
            return (
                SignalRecord(
                    id=kwargs["signal_id"],
                    run_id=kwargs["run_id"],
                    name=kwargs["name"],
                    payload=kwargs["payload"],
                    created_at=1.0,
                ),
                False,
            )

    conflict_control = ControlPlane(store=_SignalRaceStore(store, "conflict"))
    with pytest.raises(ConflictError) as conflict:
        conflict_control.signal_receipt(
            run_id="r1", name="gate", payload={"ok": True}, signal_id="sig-dup"
        )
    assert conflict.value.code == "signal_conflict"

    duplicate_control = ControlPlane(store=_SignalRaceStore(store, "duplicate"))
    receipt = duplicate_control.signal_receipt(
        run_id="r2", name="gate", payload={"ok": True}, signal_id="sig-dup"
    )
    assert receipt["created"] is False
    assert receipt["run"]["run_id"] == "r2"


def test_query_runs_search_fields_and_counts(clocked_store: Any) -> None:
    store, _clock = clocked_store
    _seed_runs(store)

    def search(q: str, field: str = "all") -> list[str]:
        return _ids(store.query_runs(query=RunQuery(q=q, q_field=field)))

    assert search("r1") == ["r1"]
    assert search("f2") == ["r2"]
    assert search("r3", "run_id") == ["r3"]
    assert search("f1", "flow") == ["r1", "r3", "r4"]
    assert search("tenant=a") == ["r1", "r2", "r4"]
    assert search("tax", "label") == ["r1"]
    assert search("tenant=a tax", "label") == ["r1"]
    assert search("f1 tenant=a") == ["r1", "r4"]
    assert search("zzz") == []

    assert store.count_runs(query=RunQuery(q="tenant=b")) == 1
    assert store.run_counts(query=RunQuery()) == {
        "f1": {"running": 2, "succeeded": 1},
        "f2": {"failed": 1},
    }
    assert store.run_counts(query=RunQuery(flow_name="f2")) == {"f2": {"failed": 1}}
    assert store.run_counts(query=RunQuery(q="zzz")) == {}


def test_run_events_tail_before_and_last_position(clocked_store: Any) -> None:
    store, _clock = clocked_store
    assert store.last_event_position() is None

    _create(store, "r1")
    _create(store, "r2")

    def add(run_id: str, at: float) -> RunEvent:
        return store.append_event(
            event=RunEvent(
                run_id=run_id,
                seq=0,
                type=EventType.CUSTOM,
                at=at,
                stage=None,
                data={"at": at},
            )
        )

    add("r1", 50.0)
    add("r1", 51.0)
    add("r1", 52.0)
    add("r2", 51.5)
    add("r2", 52.0)

    def seqs(**kwargs: Any) -> list[int]:
        return [event.seq for event in store.events(run_id="r1", **kwargs)]

    assert seqs() == [1, 2, 3]
    assert seqs(after_seq=1, limit=2) == [2, 3]
    assert seqs(tail=True, limit=2) == [2, 3]
    assert seqs(tail=True) == [1, 2, 3]
    assert seqs(before_seq=3, limit=2) == [1, 2]
    assert seqs(before_seq=2, limit=2) == [1]
    assert seqs(before_seq=3) == [1, 2]
    assert seqs(before_seq=1) == []
    assert store.events(run_id="missing", tail=True) == []
    assert store.events(run_id="missing", before_seq=2) == []

    latest = store.last_event_position()
    assert latest == EventPosition(at=52.0, run_id="r2", seq=2)
