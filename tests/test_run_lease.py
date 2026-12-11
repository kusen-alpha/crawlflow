from __future__ import annotations

import time
from typing import Any

import pytest
from helpers import chain, make_snapshot, wait_until

from crawlflow import (
    App,
    ConflictError,
    ControlPlane,
    EventType,
    InMemoryStateStore,
    RunLockedError,
    RunNotFoundError,
    RunStatus,
    SQLiteStateStore,
    StageStatus,
    stage,
)


class FakeClock:
    def __init__(self, now: float = 100.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def _store(kind: str, tmp_path: Any, clock: FakeClock) -> Any:
    if kind == "memory":
        return InMemoryStateStore(clock=clock)
    return SQLiteStateStore(str(tmp_path / "runs.db"), clock=clock)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_run_lease_claim_expiry_renew_release(kind: str, tmp_path: Any) -> None:
    clock = FakeClock()
    store = _store(kind, tmp_path, clock)
    store.create_run(snapshot=make_snapshot())

    assert store.claim_run(run_id="r1", owner="a", lease=10.0)
    assert store.run_owner(run_id="r1") == "a"

    assert not store.claim_run(run_id="r1", owner="b", lease=10.0)
    assert store.run_owner(run_id="r1") == "a"

    clock.now += 11.0
    assert store.run_owner(run_id="r1") is None
    assert store.claim_run(run_id="r1", owner="b", lease=10.0)
    assert not store.renew_run(run_id="r1", owner="a", lease=10.0)
    assert store.renew_run(run_id="r1", owner="b", lease=5.0)

    store.release_run(run_id="r1", owner="a")
    assert store.run_owner(run_id="r1") == "b"
    store.release_run(run_id="r1", owner="b")
    assert store.run_owner(run_id="r1") is None


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_run_lease_must_be_positive(kind: str, tmp_path: Any) -> None:
    store = _store(kind, tmp_path, FakeClock())
    store.create_run(snapshot=make_snapshot())

    with pytest.raises(ValueError):
        store.claim_run(run_id="r1", owner="a", lease=0)
    with pytest.raises(ValueError):
        store.claim_run(run_id="r1", owner="a", lease=-1.0)
    with pytest.raises(ValueError):
        store.renew_run(run_id="r1", owner="a", lease=0)
    with pytest.raises(ValueError):
        store.renew_run(run_id="r1", owner="a", lease=-1.0)

    assert store.run_owner(run_id="r1") is None


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_claim_run_requires_an_existing_run(kind: str, tmp_path: Any) -> None:
    store = _store(kind, tmp_path, FakeClock())
    store.create_run(snapshot=make_snapshot())

    with pytest.raises(RunNotFoundError):
        store.claim_run(run_id="missing", owner="a", lease=10.0)

    assert store.run_owner(run_id="missing") is None


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_owner_may_extend_its_own_lease(kind: str, tmp_path: Any) -> None:
    clock = FakeClock()
    store = _store(kind, tmp_path, clock)
    store.create_run(snapshot=make_snapshot())

    assert not store.renew_run(run_id="r1", owner="a", lease=10.0)
    store.release_run(run_id="r1", owner="a")

    assert store.claim_run(run_id="r1", owner="a", lease=10.0)
    clock.now += 9.0
    assert store.claim_run(run_id="r1", owner="a", lease=10.0)
    assert store.run_owner(run_id="r1") == "a"

    clock.now += 5.0
    assert store.run_owner(run_id="r1") == "a"
    assert not store.claim_run(run_id="r1", owner="b", lease=10.0)

    assert store.renew_run(run_id="r1", owner="a", lease=10.0)
    clock.now += 9.0
    assert store.run_owner(run_id="r1") == "a"


def test_engine_refuses_a_run_owned_elsewhere() -> None:
    store = InMemoryStateStore()

    @stage(name="only")
    def only(ctx: Any) -> None:
        ctx.state["x"] = 1

    engine = chain("f", only).build(store=store, run_lease=30.0)
    try:
        engine.create(run_id="r1")
        assert store.claim_run(run_id="r1", owner="other-process", lease=60.0)
        with pytest.raises(RunLockedError):
            engine.resume(run_id="r1")
    finally:
        store.release_run(run_id="r1", owner="other-process")
        engine.close()


def test_control_resume_rejects_an_active_owner() -> None:
    store = InMemoryStateStore()
    store.create_run(snapshot=make_snapshot(status=RunStatus.PAUSED))
    assert store.claim_run(run_id="r1", owner="driver", lease=60.0)

    with pytest.raises(ConflictError):
        ControlPlane(store=store).resume(run_id="r1")


def test_control_retry_rejects_an_active_owner() -> None:
    store = InMemoryStateStore()
    snapshot = make_snapshot(status=RunStatus.FAILED)
    snapshot.stages["parse"].status = StageStatus.FAILED
    snapshot.stages["parse"].error = "boom"
    store.create_run(snapshot=snapshot)
    assert store.claim_run(run_id="r1", owner="driver", lease=60.0)

    with pytest.raises(ConflictError):
        ControlPlane(store=store).retry(run_id="r1", stage="parse")


def test_app_reaps_only_orphaned_runs() -> None:
    store = InMemoryStateStore()

    @stage(name="only")
    def only(ctx: Any) -> None:
        ctx.state["x"] = 1

    flow = chain("f", only)
    creator = flow.build(store=store)
    creator.create(run_id="r1")
    assert store.claim_run(run_id="r1", owner="dead-process", lease=60.0)

    app = App(
        store=store, flows=[flow], workers=1, poll_interval=0.05, run_lease=30.0
    )
    app.open()
    try:
        time.sleep(0.2)
        assert store.run_status(run_id="r1") is RunStatus.RUNNING
        assert not any(
            event.type is EventType.COMMAND_ENQUEUED
            for event in store.events(run_id="r1")
        )

        store.release_run(run_id="r1", owner="dead-process")
        assert wait_until(
            lambda: store.run_status(run_id="r1") is RunStatus.SUCCEEDED, timeout=5.0
        )
    finally:
        app.close()
        creator.close()
