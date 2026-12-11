from __future__ import annotations

from typing import Any

import pytest
from helpers import chain, make_snapshot

from crawlflow import (
    ConflictError,
    ControlError,
    ControlPlane,
    EventType,
    InMemoryStateStore,
    NotFoundError,
    RunSnapshot,
    RunStatus,
    SnapshotConflictError,
    StageSnapshot,
    StageStatus,
    stage,
)


class _ConflictingSaveStore(InMemoryStateStore):
    """In-memory store that answers the first ``fail_saves`` CAS writes with a conflict.

    Deterministic on purpose: the control plane calls ``save_snapshot`` exactly
    once per attempt on the calling thread, so counting calls reproduces
    "another writer won the race" without threads, sleeps or real contention.
    """

    def __init__(self, *, fail_saves: int = 0) -> None:
        super().__init__()
        self._fail_saves = fail_saves
        self.save_attempts: list[str] = []

    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int:
        self.save_attempts.append(snapshot.run_id)
        if self._fail_saves > 0:
            self._fail_saves -= 1
            raise SnapshotConflictError(
                f"injected conflict for run {snapshot.run_id!r} at version {expected_version}"
            )
        return super().save_snapshot(snapshot=snapshot, expected_version=expected_version)


def failed_run(store: Any, failing_flow: Any) -> None:
    flow, _ = failing_flow
    flow.build(store=store).run(run_id="r1")


def test_runs_and_payloads(store: Any, failing_flow: Any) -> None:
    failed_run(store, failing_flow)
    control = ControlPlane(store=store)

    runs = control.runs()
    assert [item["run_id"] for item in runs] == ["r1"]
    assert runs[0]["status"] == "failed"

    detail = control.run(run_id="r1")
    assert "version" in detail
    assert [item["name"] for item in detail["stages"]] == ["collect", "parse", "upload"]
    assert detail["state"] == {"collected": True}

    assert [item["name"] for item in control.stages(run_id="r1")] == [
        "collect",
        "parse",
        "upload",
    ]

    all_events = control.events(run_id="r1")
    assert all_events[0]["type"] == "run_started"
    assert len(control.events(run_id="r1", limit=2)) == 2
    assert len(control.events(run_id="r1", after_seq=all_events[0]["seq"])) == len(all_events) - 1


def test_retry_only_for_failed_stage(store: Any, failing_flow: Any) -> None:
    failed_run(store, failing_flow)
    control = ControlPlane(store=store)

    with pytest.raises(ConflictError):
        control.retry(run_id="r1", stage="collect")

    with pytest.raises(NotFoundError):
        control.retry(run_id="r1", stage="unknown")

    with pytest.raises(NotFoundError):
        control.retry(run_id="missing", stage="parse")

    payload = control.retry(run_id="r1", stage="parse")
    assert payload["status"] == "pending"
    assert payload["stage"] == "parse"
    assert store.snapshot(run_id="r1").status is RunStatus.RUNNING


def test_retry_on_succeeded_run_conflicts(store: Any) -> None:
    @stage(name="only")
    def only(ctx: Any) -> None:
        ctx.state["done"] = True

    chain("ok", only).build(store=store).run(run_id="ok-1")

    with pytest.raises(ConflictError):
        ControlPlane(store=store).retry(run_id="ok-1", stage="only")


def test_visible_stages_filter(store: Any, failing_flow: Any) -> None:
    failed_run(store, failing_flow)
    control = ControlPlane(store=store, visible_stages={"collect"})

    assert [item["name"] for item in control.stages(run_id="r1")] == ["collect"]
    detail = control.run(run_id="r1")
    assert [item["name"] for item in detail["stages"]] == ["collect"]
    with pytest.raises(NotFoundError):
        control.retry(run_id="r1", stage="parse")


def test_invalid_filters(store: Any, failing_flow: Any) -> None:
    failed_run(store, failing_flow)
    control = ControlPlane(store=store)

    with pytest.raises(ControlError):
        control.runs(status="exploded")
    with pytest.raises(ControlError):
        control.runs(limit=0)
    with pytest.raises(ControlError):
        control.runs(limit=5000)
    with pytest.raises(ControlError):
        control.events(run_id="r1", limit=0)


def test_retry_conflicts_once_stage_is_requeued(store: Any, failing_flow: Any) -> None:
    failed_run(store, failing_flow)
    control = ControlPlane(store=store)

    first = control.retry(run_id="r1", stage="parse")
    assert first["status"] == "pending"
    # the stage is pending now, so a second retry is rejected
    with pytest.raises(ConflictError):
        control.retry(run_id="r1", stage="parse")

    assert store.claim_command(worker_id="w1") is not None
    assert store.claim_command(worker_id="w2") is None


def test_cancel_requires_running_run(store: Any, failing_flow: Any) -> None:
    failed_run(store, failing_flow)
    control = ControlPlane(store=store)

    with pytest.raises(ConflictError):
        control.cancel(run_id="r1")
    with pytest.raises(NotFoundError):
        control.cancel(run_id="missing")


def test_cancel_payload_and_event(store: Any) -> None:
    store.create_run(
        snapshot=RunSnapshot(
            run_id="r1",
            flow_name="f",
            status=RunStatus.RUNNING,
            version=0,
            created_at=0.0,
            updated_at=0.0,
            stages={"collect": StageSnapshot(name="collect", status=StageStatus.RUNNING)},
            state={},
        )
    )

    payload = ControlPlane(store=store).cancel(run_id="r1")

    assert payload["status"] == "cancelled"
    assert [event.type for event in store.events(run_id="r1")] == [EventType.RUN_CANCELLED]


def test_events_and_children_require_an_existing_run(store: Any) -> None:
    control = ControlPlane(store=store)

    with pytest.raises(NotFoundError, match="not found"):
        control.events(run_id="missing")
    with pytest.raises(NotFoundError, match="not found"):
        control.children(run_id="missing")


def test_inject_rejects_empty_and_non_dict_state(store: Any) -> None:
    store.create_run(snapshot=make_snapshot(run_id="r1", state={}))
    control = ControlPlane(store=store)

    with pytest.raises(ControlError, match="non-empty object"):
        control.inject(run_id="r1", state={})
    with pytest.raises(ControlError, match="non-empty object"):
        control.inject(run_id="r1", state=["k"])  # type: ignore[arg-type]

    assert store.snapshot(run_id="r1").state == {}
    assert store.events(run_id="r1") == []


def test_inject_rejects_state_the_store_cannot_encode(store: Any) -> None:
    store.create_run(snapshot=make_snapshot(run_id="r1", state={}))
    control = ControlPlane(store=store)

    # ControlError, not the store's StateSerializationError: the adapter turns
    # an unencodable payload into a client error before touching the run.
    with pytest.raises(ControlError, match="not serializable") as raised:
        control.inject(run_id="r1", state={"bad": object()})

    assert not isinstance(raised.value, ConflictError)
    assert store.snapshot(run_id="r1").state == {}
    assert store.events(run_id="r1") == []


def test_inject_into_succeeded_run_conflicts(store: Any) -> None:
    store.create_run(
        snapshot=make_snapshot(run_id="r1", status=RunStatus.SUCCEEDED, state={})
    )

    with pytest.raises(ConflictError, match="succeeded"):
        ControlPlane(store=store).inject(run_id="r1", state={"k": 1})

    assert store.snapshot(run_id="r1").state == {}


def test_retry_resets_the_descendants_of_the_stage(store: Any) -> None:
    snapshot = make_snapshot(
        run_id="r1", status=RunStatus.FAILED, stages=("parse", "upload"), state={}
    )
    snapshot.stages["parse"].status = StageStatus.FAILED
    snapshot.stages["upload"].status = StageStatus.FAILED
    store.create_run(snapshot=snapshot)

    control = ControlPlane(store=store, descendants=lambda flow_name, stage: ("upload",))
    control.retry(run_id="r1", stage="parse")

    after = store.snapshot(run_id="r1")
    assert after.status is RunStatus.RUNNING
    assert after.stages["parse"].status is StageStatus.PENDING
    assert after.stages["upload"].status is StageStatus.PENDING


def test_retry_keeps_a_running_descendant_running(store: Any) -> None:
    snapshot = make_snapshot(
        run_id="r1", status=RunStatus.FAILED, stages=("parse", "upload"), state={}
    )
    snapshot.stages["parse"].status = StageStatus.FAILED
    snapshot.stages["upload"].status = StageStatus.RUNNING
    store.create_run(snapshot=snapshot)

    control = ControlPlane(store=store, descendants=lambda flow_name, stage: ("upload",))
    control.retry(run_id="r1", stage="parse")

    after = store.snapshot(run_id="r1")
    assert after.stages["parse"].status is StageStatus.PENDING
    # another worker already owns that stage; resetting it would fork the run
    assert after.stages["upload"].status is StageStatus.RUNNING


def test_retry_and_resume_reject_a_leased_run(store: Any) -> None:
    snapshot = make_snapshot(run_id="r1", status=RunStatus.FAILED, state={})
    snapshot.stages["parse"].status = StageStatus.FAILED
    store.create_run(snapshot=snapshot)
    assert store.claim_run(run_id="r1", owner="w1", lease=60.0)

    control = ControlPlane(store=store)
    with pytest.raises(ConflictError, match="driven by 'w1'"):
        control.retry(run_id="r1", stage="parse")
    with pytest.raises(ConflictError, match="driven by 'w1'"):
        control.resume(run_id="r1")

    store.release_run(run_id="r1", owner="w1")
    assert control.retry(run_id="r1", stage="parse")["status"] == "pending"


def test_inject_retries_after_a_snapshot_conflict() -> None:
    store = _ConflictingSaveStore(fail_saves=1)
    store.create_run(snapshot=make_snapshot(run_id="r1", state={}))

    detail = ControlPlane(store=store).inject(run_id="r1", state={"k": 1})

    assert detail["state"] == {"k": 1}
    assert store.save_attempts == ["r1", "r1"]
    assert [event.type for event in store.events(run_id="r1")] == [EventType.STATE_INJECTED]


def test_inject_gives_up_after_three_conflicts() -> None:
    store = _ConflictingSaveStore(fail_saves=3)
    store.create_run(snapshot=make_snapshot(run_id="r1", state={}))

    with pytest.raises(ConflictError, match="being modified concurrently"):
        ControlPlane(store=store).inject(run_id="r1", state={"k": 1})

    assert store.save_attempts == ["r1", "r1", "r1"]
    assert store.snapshot(run_id="r1").state == {}
    assert store.events(run_id="r1") == []


def test_inject_with_expected_version_reports_a_conflict() -> None:
    store = _ConflictingSaveStore(fail_saves=1)
    store.create_run(snapshot=make_snapshot(run_id="r1", state={}))
    current = store.snapshot(run_id="r1")

    with pytest.raises(ConflictError, match="changed since version"):
        ControlPlane(store=store).inject(
            run_id="r1", state={"k": 1}, expected_version=current.version
        )

    # a version-guarded inject must not silently retry against a newer snapshot
    assert store.save_attempts == ["r1"]
    assert store.snapshot(run_id="r1").state == {}
    assert store.events(run_id="r1") == []
