from __future__ import annotations

from typing import Any

import pytest
from helpers import chain, make_snapshot, stage

from crawlflow import (
    ConflictError,
    ControlError,
    ControlPlane,
    EventType,
    InMemoryStateStore,
    JobSnapshot,
    NotFoundError,
    RunSnapshot,
    RunStatus,
    SnapshotConflictError,
    StageSnapshot,
    StageStatus,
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

    runs = control.runs_page()["items"]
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

    all_events = control.events_page(run_id="r1", limit=500)["items"]
    assert all_events[0]["type"] == "run_started"
    assert len(control.events_page(run_id="r1", limit=2)["items"]) == 2
    assert (
        len(control.events_page(run_id="r1", after_seq=all_events[0]["seq"])["items"])
        == len(all_events) - 1
    )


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



def test_invalid_filters(store: Any, failing_flow: Any) -> None:
    failed_run(store, failing_flow)
    control = ControlPlane(store=store)

    with pytest.raises(ControlError):
        control.runs_page(statuses=["exploded"])
    with pytest.raises(ControlError):
        control.runs_page(limit=0)
    with pytest.raises(ControlError):
        control.runs_page(limit=5000)
    with pytest.raises(ControlError):
        control.events_page(run_id="r1", limit=0)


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


def test_events_require_an_existing_run(store: Any) -> None:
    control = ControlPlane(store=store)

    with pytest.raises(NotFoundError, match="not found"):
        control.events_page(run_id="missing")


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


def test_run_stats_search_and_validation(store: Any, failing_flow: Any) -> None:
    failed_run(store, failing_flow)
    control = ControlPlane(store=store)

    stats = control.runs_stats()
    assert stats["total"] == 1
    assert set(stats["by_status"]) == {status.value for status in RunStatus}
    assert stats["by_status"]["failed"] == 1
    assert stats["by_flow"]["demo"]["failed"] == 1
    assert stats["by_flow"]["demo"]["running"] == 0

    filtered = control.runs_stats(flow="other")
    assert filtered == {
        "total": 0,
        "by_status": {status.value: 0 for status in RunStatus},
        "by_flow": {},
    }
    assert control.runs_page(q="r1")["total"] == 1
    assert control.runs_page(q="   ")["total"] == 1
    assert control.runs_stats(q="zzz")["total"] == 0

    with pytest.raises(ControlError) as bad_field:
        control.runs_page(q="r1", q_field="bogus")
    assert bad_field.value.code == "invalid_search_field"
    with pytest.raises(ControlError) as stats_field:
        control.runs_stats(q_field="bogus")
    assert stats_field.value.code == "invalid_search_field"
    with pytest.raises(ControlError) as bad_q:
        control.runs_page(q=123)  # type: ignore[arg-type]
    assert bad_q.value.code == "invalid_query"


def test_events_page_tail_older_and_validation(store: Any, failing_flow: Any) -> None:
    failed_run(store, failing_flow)
    control = ControlPlane(store=store)
    full = control.events_page(run_id="r1", limit=500)["items"]
    assert len(full) > 2

    tail = control.events_page(run_id="r1", tail=True, limit=2)
    assert tail["items"] == full[-2:]
    assert tail["has_more"] is True
    assert tail["next_after_seq"] == full[-1]["seq"]

    everything = control.events_page(run_id="r1", tail=True, limit=500)
    assert everything["items"] == full
    assert everything["has_more"] is False

    older = control.events_page(
        run_id="r1", before_seq=full[2]["seq"], limit=1
    )
    assert older["items"] == [full[1]]
    assert older["has_more"] is True

    oldest = control.events_page(run_id="r1", before_seq=full[1]["seq"], limit=5)
    assert oldest["items"] == [full[0]]
    assert oldest["has_more"] is False

    for kwargs in (
        {"before_seq": 0},
        {"after_seq": -1},
        {"after_seq": 0, "tail": True},
        {"before_seq": 1, "tail": True},
        {"after_seq": 0, "before_seq": 1},
    ):
        with pytest.raises(ControlError) as error:
            control.events_page(run_id="r1", **kwargs)
        assert error.value.code == "invalid_query"


def test_retry_single_job_preserves_other_failures(store: Any) -> None:
    stage_record = StageSnapshot(
        name="s",
        status=StageStatus.FAILED,
        finished_at=2.0,
        error="stage boom",
        jobs={
            "a": JobSnapshot(
                name="a",
                status=StageStatus.FAILED,
                attempts=2,
                error="a boom",
                finished_at=1.5,
                retry_at=1.7,
                retry_attempt=1,
            ),
            "b": JobSnapshot(
                name="b",
                status=StageStatus.FAILED,
                attempts=1,
                error="b boom",
                finished_at=1.4,
            ),
            "c": JobSnapshot(
                name="c",
                status=StageStatus.SUCCEEDED,
                attempts=1,
                finished_at=1.2,
            ),
        },
    )
    store.create_run(
        snapshot=RunSnapshot(
            run_id="r1",
            flow_name="demo",
            status=RunStatus.FAILED,
            version=0,
            created_at=1.0,
            updated_at=2.0,
            stages={"s": stage_record},
            state={},
            error="stage boom",
        )
    )
    control = ControlPlane(store=store)

    with pytest.raises(ControlError) as combined:
        control.retry(run_id="r1", stage="s", job="a", mode="all")
    assert combined.value.code == "invalid_retry_mode"
    with pytest.raises(NotFoundError) as missing:
        control.retry(run_id="r1", stage="s", job="nope")
    assert missing.value.code == "job_not_found"
    with pytest.raises(ConflictError) as succeeded:
        control.retry(run_id="r1", stage="s", job="c")
    assert succeeded.value.code == "job_not_failed"

    payload = control.retry(run_id="r1", stage="s", job="a")
    assert payload["status"] == "pending"
    snapshot = store.snapshot(run_id="r1")
    assert snapshot is not None
    assert snapshot.status is RunStatus.RUNNING
    assert snapshot.error is None
    record = snapshot.stages["s"]
    assert record.status is StageStatus.PENDING
    assert record.error is None
    assert record.finished_at is None
    target = record.jobs["a"]
    assert target.status is StageStatus.PENDING
    assert target.error is None
    assert target.finished_at is None
    assert target.retry_at is None
    assert target.retry_attempt == 0
    assert target.attempts == 2
    assert record.jobs["b"].status is StageStatus.FAILED
    assert record.jobs["b"].error == "b boom"
    assert record.jobs["c"].status is StageStatus.SUCCEEDED
