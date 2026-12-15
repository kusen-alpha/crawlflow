from __future__ import annotations

from typing import Any

import pytest
from helpers import make_snapshot

from crawlflow import (
    CommandKind,
    ConflictError,
    ControlPlane,
    EventType,
    InMemoryStateStore,
    RunSnapshot,
    RunStatus,
    SnapshotConflictError,
)


class _ConflictStore(InMemoryStateStore):
    """In-memory store with deterministic, injected CAS conflicts.

    ``fail_run_ids`` makes every ``save_snapshot`` for those runs conflict;
    ``fail_saves`` makes the first N calls conflict whatever the run. Both are
    counted on the calling thread, so the control plane's retry loop and its
    cascade are exercised without threads, sleeps or real contention.
    """

    def __init__(
        self, *, fail_saves: int = 0, fail_run_ids: frozenset[str] = frozenset()
    ) -> None:
        super().__init__()
        self._fail_saves = fail_saves
        self._fail_run_ids = fail_run_ids
        self.save_attempts: list[str] = []

    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int:
        self.save_attempts.append(snapshot.run_id)
        if snapshot.run_id in self._fail_run_ids:
            raise SnapshotConflictError(f"injected conflict for run {snapshot.run_id!r}")
        if self._fail_saves > 0:
            self._fail_saves -= 1
            raise SnapshotConflictError(f"injected conflict for run {snapshot.run_id!r}")
        return super().save_snapshot(snapshot=snapshot, expected_version=expected_version)


def test_pause_then_resume_transitions_and_events(store: Any) -> None:
    store.create_run(snapshot=make_snapshot(run_id="r1", status=RunStatus.RUNNING))
    control = ControlPlane(store=store)

    paused = control.pause(run_id="r1")
    assert paused["status"] == "paused"
    assert store.events(run_id="r1")[-1].type is EventType.RUN_PAUSED

    resumed = control.resume(run_id="r1")
    assert resumed["status"] == "running"
    assert EventType.RUN_RESUMED in [event.type for event in store.events(run_id="r1")]

    command = store.claim_command(worker_id="w1")
    assert command is not None
    assert command.kind is CommandKind.START
    assert command.stage is None


def test_pause_rejects_non_running_run(store: Any) -> None:
    store.create_run(snapshot=make_snapshot(run_id="r1", status=RunStatus.SUCCEEDED))
    with pytest.raises(ConflictError):
        ControlPlane(store=store).pause(run_id="r1")




@pytest.fixture
def client(store: Any) -> Any:
    pytest.importorskip("fastapi")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from crawlflow.control.fastapi import build_router

    app = FastAPI()
    app.include_router(build_router(control=ControlPlane(store=store)))
    return TestClient(app)


def test_fastapi_pause_resume_inject(client: Any, store: Any) -> None:
    store.create_run(snapshot=make_snapshot(run_id="r1", status=RunStatus.RUNNING, state={}))

    paused = client.post("/runs/r1/pause")
    assert paused.status_code == 202
    assert paused.json()["status"] == "paused"

    resumed = client.post("/runs/r1/resume")
    assert resumed.status_code == 202
    assert resumed.json()["status"] == "running"

    patched = client.patch("/runs/r1/state", json={"state": {"k": 1}})
    assert patched.status_code == 200
    assert patched.json()["state"] == {"k": 1}

    stale = client.patch(
        "/runs/r1/state", json={"state": {"k": 2}, "expected_version": 999}
    )
    assert stale.status_code == 409

    assert client.post("/runs/missing/pause").status_code == 404


def test_transition_retries_after_a_snapshot_conflict() -> None:
    store = _ConflictStore(fail_saves=1)
    store.create_run(snapshot=make_snapshot(run_id="r1", status=RunStatus.RUNNING))

    payload = ControlPlane(store=store).pause(run_id="r1")

    assert payload["status"] == "paused"
    assert store.save_attempts == ["r1", "r1"]
    assert [event.type for event in store.events(run_id="r1")] == [EventType.RUN_PAUSED]


def test_transition_gives_up_after_three_conflicts() -> None:
    store = _ConflictStore(fail_saves=3)
    store.create_run(snapshot=make_snapshot(run_id="r1", status=RunStatus.RUNNING))

    with pytest.raises(ConflictError, match="being modified concurrently"):
        ControlPlane(store=store).pause(run_id="r1")

    assert store.save_attempts == ["r1", "r1", "r1"]
    assert store.snapshot(run_id="r1").status is RunStatus.RUNNING
    assert store.events(run_id="r1") == []




