"""Coverage gap tests for ``crawlflow.engine`` and ``crawlflow.executor``.

Every case here drives a real engine path that the behavioural suites do not
reach: constructor validation, lease heartbeat outcomes, crash recovery of a
stage task, coordination permits, and the defensive branches that only fire on
inconsistent or interrupted state.

Fault injection (fake stores, a same-thread executor) is used only where the
branch cannot be reached otherwise; each test documents why the injection makes
the branch deterministic.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from concurrent.futures import Future
from typing import Any

import pytest
from helpers import chain, link, make_snapshot, wait_until

import crawlflow.engine as engine_module
from crawlflow import (
    ControlPlane,
    Coordinator,
    CrawlflowError,
    EventType,
    Executor,
    Flow,
    InMemoryStateStore,
    Job,
    Policy,
    RetryPolicy,
    RunLockedError,
    RunNotFoundError,
    RunSnapshot,
    RunStatus,
    SnapshotConflictError,
    Stage,
    StageStatus,
    stage,
)


def _noop_stage(name: str = "only") -> Any:
    return stage(name=name)(lambda ctx: None)


def _reacquire(
    coordinator: Coordinator, policy: Policy, key: str, timeout: float = 10.0
) -> None:
    """Prove a permit was handed back without risking a hang on failure."""
    box: list[Any] = []
    thread = threading.Thread(
        target=lambda: box.append(coordinator.acquire(policy, key=key)), daemon=True
    )
    thread.start()
    assert wait_until(lambda: bool(box), timeout=timeout)
    box[0].release()


# --------------------------------------------------------------------- doubles


class InlineExecutor(Executor):
    """Runs submitted work on the calling thread.

    The engine only refuses an async stage when it finds a running asyncio loop
    on the thread that executes the stage. A pool thread never has one, so the
    branch is only reachable with a same-thread executor.
    """

    def submit(self, fn: Any) -> Future[None]:
        future: Future[None] = Future()
        try:
            fn()
        except BaseException as error:  # noqa: BLE001 - mirrored to the future
            future.set_exception(error)
        else:
            future.set_result(None)
        return future


class RecordingStore(InMemoryStateStore):
    """Records every lease renewal so a stage can wait for the heartbeat."""

    def __init__(self) -> None:
        super().__init__()
        self.renews: list[tuple[str, bool]] = []

    def renew_run(self, *, run_id: str, owner: str, lease: float) -> bool:
        result = super().renew_run(run_id=run_id, owner=owner, lease=lease)
        self.renews.append((run_id, result))
        return result


class LostLeaseStore(InMemoryStateStore):
    """Reports that the lease was taken over by another driver."""

    def __init__(self) -> None:
        super().__init__()
        self.renews: list[str] = []

    def renew_run(self, *, run_id: str, owner: str, lease: float) -> bool:
        self.renews.append(run_id)
        return False


class BrokenRenewStore(InMemoryStateStore):
    """Raises while renewing, so the heartbeat has to log and keep going."""

    def __init__(self) -> None:
        super().__init__()
        self.errors: list[str] = []

    def renew_run(self, *, run_id: str, owner: str, lease: float) -> bool:
        self.errors.append(run_id)
        raise RuntimeError("store unavailable")


class GatedStore(InMemoryStateStore):
    """Blocks inside the snapshot read that ``_advance`` performs.

    ``_advance`` reads the run with ``include_state=False`` right before it
    decides whether to settle, so parking the driver there lets the test drop
    the engine's run states at a known point instead of racing it.
    """

    def __init__(self) -> None:
        super().__init__()
        self.armed = False
        self.entered = threading.Event()
        self.proceed = threading.Event()

    def snapshot(self, *, run_id: str, include_state: bool = True) -> RunSnapshot | None:
        found = super().snapshot(run_id=run_id, include_state=include_state)
        if self.armed and not include_state:
            self.entered.set()
            self.proceed.wait(10.0)
        return found


class ConflictingStore(InMemoryStateStore):
    """Raises ``SnapshotConflictError`` for the first ``conflicts`` writes."""

    def __init__(self, conflicts: int) -> None:
        super().__init__()
        self.remaining = conflicts
        self.writes = 0

    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int:
        self.writes += 1
        if self.remaining > 0:
            self.remaining -= 1
            raise SnapshotConflictError("concurrent write")
        return super().save_snapshot(snapshot=snapshot, expected_version=expected_version)


class VanishingStore(InMemoryStateStore):
    """Hides runs on demand, as if another process deleted the record."""

    def __init__(self) -> None:
        super().__init__()
        self.vanished: set[str] = set()
        self.conflicts: set[str] = set()

    def snapshot(self, *, run_id: str, include_state: bool = True) -> RunSnapshot | None:
        if run_id in self.vanished:
            return None
        return super().snapshot(run_id=run_id, include_state=include_state)

    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int:
        if snapshot.run_id in self.conflicts:
            raise SnapshotConflictError("concurrent write")
        return super().save_snapshot(snapshot=snapshot, expected_version=expected_version)


# ------------------------------------------------------------- construction


def test_engine_rejects_a_non_positive_run_lease() -> None:
    flow = chain("f", _noop_stage())
    store = InMemoryStateStore()

    with pytest.raises(ValueError, match="run_lease"):
        flow.build(store=store, run_lease=0)
    with pytest.raises(ValueError, match="run_lease"):
        flow.build(store=store, run_lease=-1.0)


def test_engine_exposes_its_flow_store_and_executor() -> None:
    flow = chain("f", _noop_stage())
    store = InMemoryStateStore()
    executor = Executor(max_workers=1)
    engine = flow.build(store=store, executor=executor)
    try:
        assert engine.flow is flow
        assert engine.store is store
        assert engine.executor is executor
    finally:
        engine.close()
        executor.shutdown(wait=True)


def test_executor_requires_at_least_one_worker() -> None:
    with pytest.raises(ValueError, match="max_workers"):
        Executor(max_workers=0)


def test_checkpoint_on_an_unknown_run_raises() -> None:
    engine = chain("f", _noop_stage()).build(store=InMemoryStateStore())
    try:
        with pytest.raises(RunNotFoundError):
            engine.checkpoint("missing")
    finally:
        engine.close()


def test_resume_refuses_a_run_of_another_flow() -> None:
    store = InMemoryStateStore()
    other = chain("other", _noop_stage()).build(store=store)
    other.create(run_id="r1")
    other.close()

    engine = chain("demo", _noop_stage()).build(store=store)
    try:
        with pytest.raises(CrawlflowError, match="belongs to flow"):
            engine.resume(run_id="r1")
    finally:
        engine.close()


def test_engine_without_a_run_lease_never_claims_the_run() -> None:
    @stage(name="only")
    def only(ctx: Any) -> None:
        ctx.state["x"] = 1

    store = InMemoryStateStore()
    engine = chain("f", only).build(store=store, run_lease=None)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert store.run_owner(run_id="r1") is None


# ------------------------------------------------------------------ resume


def test_resume_rearms_an_interrupted_stage_and_a_paused_run() -> None:
    seen: list[str] = []

    @stage(name="collect")
    def collect(ctx: Any) -> None:
        seen.append("collect")
        ctx.state["collected"] = True

    @stage(name="parse")
    def parse(ctx: Any) -> None:
        seen.append("parse")
        ctx.state["parsed"] = True

    store = InMemoryStateStore()
    crashed = make_snapshot(run_id="r1", status=RunStatus.PAUSED)
    record = crashed.stages["collect"]
    record.status = StageStatus.RUNNING
    record.started_at = 1.0
    record.finished_at = 2.0
    record.error = "process died"
    store.create_run(snapshot=crashed)

    engine = chain("demo", collect, parse).build(store=store)
    try:
        resumed = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert resumed.status is RunStatus.SUCCEEDED
    assert seen == ["collect", "parse"]
    assert resumed.stages["collect"].visits == 1
    assert resumed.stages["collect"].error is None
    # a run that never started a stage is not announced as resumed
    assert EventType.RUN_RESUMED not in [e.type for e in store.events(run_id="r1")]


def test_resume_while_a_stage_is_in_flight_does_not_rearm() -> None:
    started = threading.Event()
    release = threading.Event()

    @stage(name="only")
    def only(ctx: Any) -> None:
        started.set()
        release.wait(10.0)
        ctx.state["x"] = 1

    store = InMemoryStateStore()
    engine = chain("f", only).build(store=store, run_lease=30.0)
    driver = threading.Thread(target=engine.run, kwargs={"run_id": "r1"}, daemon=True)
    driver.start()
    try:
        assert started.wait(10.0)
        # the first driver owns the lease, so the second drive is refused
        with pytest.raises(RunLockedError):
            engine.resume(run_id="r1")
    finally:
        release.set()
        driver.join(10.0)
        engine.close()

    snapshot = store.snapshot(run_id="r1")
    assert snapshot is not None
    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["only"].visits == 1
    assert EventType.RUN_RESUMED not in [e.type for e in store.events(run_id="r1")]



# ---------------------------------------------------------------- heartbeat


def test_heartbeat_renews_the_run_lease() -> None:
    store = RecordingStore()

    @stage(name="only")
    def only(ctx: Any) -> None:
        assert wait_until(lambda: len(store.renews) >= 1, timeout=10.0)
        ctx.state["x"] = 1

    engine = chain("f", only).build(store=store, run_lease=0.15)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert store.renews
    assert all(ok for _, ok in store.renews)


def test_heartbeat_gives_up_when_the_lease_is_lost(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="crawlflow.engine")
    store = LostLeaseStore()

    @stage(name="only")
    def only(ctx: Any) -> None:
        assert wait_until(lambda: len(store.renews) >= 1, timeout=10.0)
        ctx.state["x"] = 1

    engine = chain("f", only).build(store=store, run_lease=0.15)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert store.renews == ["r1"]
    assert "lost the run lease" in caplog.text


def test_heartbeat_survives_a_failing_renewal(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger="crawlflow.engine")
    store = BrokenRenewStore()

    @stage(name="only")
    def only(ctx: Any) -> None:
        assert wait_until(lambda: len(store.errors) >= 1, timeout=10.0)
        ctx.state["x"] = 1

    engine = chain("f", only).build(store=store, run_lease=0.15)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert store.errors
    assert "could not renew the run lease" in caplog.text


# ------------------------------------------------------------- settle/advance


def test_advance_waits_for_a_registered_stage_before_settling() -> None:
    ran: list[str] = []
    store = InMemoryStateStore()
    control = ControlPlane(store=store)

    @stage(name="first")
    def first(ctx: Any) -> None:
        ran.append("first")
        control.cancel(run_id="r1")

    @stage(name="second")
    def second(ctx: Any) -> None:
        ran.append("second")

    # one worker: "second" is registered as running but cannot start before
    # "first" finishes, so the stop is observed with a stage still registered
    executor = Executor(max_workers=1)
    engine = Flow(name="f", entry=link(first, second)).build(
        store=store, executor=executor
    )
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()
        executor.shutdown(wait=True)

    assert snapshot.status is RunStatus.CANCELLED
    # the registered stage got a worker only after the cancel was visible, so
    # the engine settled only once that task returned without running the job
    assert ran == ["first"]
    assert snapshot.stages["second"].status is StageStatus.PENDING
    assert snapshot.stages["second"].visits == 0


def test_settle_ignores_a_run_state_dropped_by_close() -> None:
    started = threading.Event()
    release = threading.Event()

    @stage(name="only")
    def only(ctx: Any) -> None:
        started.set()
        release.wait(10.0)
        ctx.state["x"] = 1

    store = GatedStore()
    control = ControlPlane(store=store)
    executor = Executor(max_workers=2)
    engine = chain("f", only).build(store=store, executor=executor)
    driver = threading.Thread(target=engine.run, kwargs={"run_id": "r1"}, daemon=True)
    driver.start()
    try:
        assert started.wait(10.0)
        control.cancel(run_id="r1")
        store.armed = True
        release.set()
        # park the driver inside _advance, then drop every run state
        assert store.entered.wait(10.0)
        engine.close()
        store.proceed.set()
        driver.join(10.0)
    finally:
        store.proceed.set()
        release.set()
        engine.close()
        executor.shutdown(wait=True)

    snapshot = store.snapshot(run_id="r1")
    assert snapshot is not None
    assert snapshot.status is RunStatus.CANCELLED
    assert not driver.is_alive()


def test_advance_rechecks_a_run_state_replaced_mid_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = InMemoryStateStore()
    engine = chain("f", _noop_stage()).build(store=store)
    try:
        engine.run(run_id="r1")
        original = engine._run_state
        calls = {"n": 0}

        def fake(run_id: str) -> Any:
            state = original(run_id)
            calls["n"] += 1
            if calls["n"] == 1:
                # A resume may swap the identity of the registered state while
                # an old task advances; hand back a detached state to prove the
                # engine re-fetches instead of scheduling against it.
                return engine_module._RunState(
                    lock=threading.RLock(), running={}, scope=state.scope
                )
            return state

        monkeypatch.setattr(engine, "_run_state", fake)
        engine._advance("r1")
    finally:
        engine.close()

    assert calls["n"] >= 2
    assert store.snapshot(run_id="r1").status is RunStatus.SUCCEEDED


def test_stage_task_crash_is_logged_and_the_stage_runs_again(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger="crawlflow.engine")
    runs: list[str] = []

    @stage(name="only")
    def only(ctx: Any) -> None:
        runs.append("run")
        ctx.state["x"] = 1

    # six conflicts: the start commit and the crash report both exhaust their
    # three attempts, then the re-submitted task is allowed to write
    store = ConflictingStore(conflicts=6)
    engine = chain("f", only).build(store=store)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert runs == ["run"]
    assert "crashed" in caplog.text
    assert "could not record crash" in caplog.text


# ------------------------------------------------------------------ stage run


def test_retry_without_backoff_does_not_sleep() -> None:
    calls = {"n": 0}
    sleeps: list[float] = []

    def flaky(ctx: Any) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("boom")
        ctx.state["ok"] = True

    item = Stage(
        name="flaky",
        jobs=(Job(flaky, name="flaky", retry=RetryPolicy(max_attempts=2, backoff=0.0)),),
    )
    engine = chain("f", item).build(
        store=InMemoryStateStore(), sleep=sleeps.append
    )
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["flaky"].jobs["flaky"].attempts == 2
    assert sleeps == []



def test_stage_may_delete_a_state_key() -> None:
    @stage(name="only")
    def only(ctx: Any) -> None:
        ctx.state.pop("drop", None)
        ctx.state["keep"] = 2

    engine = chain("f", only).build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1", initial_state={"drop": 1, "keep": 1})
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"keep": 2}



# ----------------------------------------------------------------- contracts


def test_timed_sync_job_returns_its_result() -> None:
    def only(ctx: Any) -> None:
        ctx.state["x"] = 1

    item = Stage(name="only", jobs=(Job(only, name="only", timeout=5.0),))
    engine = chain("f", item).build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"x": 1}


def test_timed_sync_job_propagates_its_error() -> None:
    def only(ctx: Any) -> None:
        raise RuntimeError("boom")

    item = Stage(name="only", jobs=(Job(only, name="only", timeout=5.0),))
    engine = chain("f", item).build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert "RuntimeError: boom" in (snapshot.stages["only"].error or "")


def test_sync_stage_may_return_an_awaitable() -> None:
    @stage(name="only")
    def only(ctx: Any) -> Any:
        async def inner() -> None:
            ctx.state["x"] = 1

        return inner()

    engine = chain("f", only).build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"x": 1}


def test_timed_sync_job_may_return_an_awaitable() -> None:
    def only(ctx: Any) -> Any:
        async def inner() -> None:
            ctx.state["x"] = 1

        return inner()

    item = Stage(name="only", jobs=(Job(only, name="only", timeout=5.0),))
    engine = chain("f", item).build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"x": 1}


def test_async_stage_is_refused_inside_a_running_event_loop() -> None:
    async def only(ctx: Any) -> None:
        ctx.state["x"] = 1

    store = InMemoryStateStore()
    executor = InlineExecutor(max_workers=1)
    engine = chain("f", stage(name="only")(only)).build(
        store=store, executor=executor
    )

    async def drive() -> RunSnapshot:
        return engine.run(run_id="r1")

    try:
        snapshot = asyncio.run(drive())
    finally:
        engine.close()
        executor.shutdown(wait=True)

    assert snapshot.status is RunStatus.FAILED
    assert "running asyncio loop" in (snapshot.stages["only"].error or "")





# ------------------------------------------------------------------ policies


def test_stage_permits_are_released_after_the_stage() -> None:
    coordinator = Coordinator()
    executor = Executor(max_workers=2, coordinator=coordinator)
    policy = Policy(key="slot-{run_id}", max_concurrency=1)

    @stage(name="only", policies=(policy,))
    def only(ctx: Any) -> None:
        ctx.state["x"] = 1

    engine = chain("f", only).build(
        store=InMemoryStateStore(), executor=executor
    )
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()
        executor.shutdown(wait=True)

    assert snapshot.status is RunStatus.SUCCEEDED
    _reacquire(coordinator, policy, "slot-r1")


def test_stage_waiting_for_a_permit_stops_when_the_run_is_cancelled() -> None:
    coordinator = Coordinator()
    executor = Executor(max_workers=2, coordinator=coordinator)
    store = InMemoryStateStore()
    control = ControlPlane(store=store)
    free = Policy(key="free", max_concurrency=1)
    busy = Policy(key="busy", exclusive=True)
    held = coordinator.acquire(busy, key="busy")
    assert held is not None

    @stage(name="only", policies=(free, busy))
    def only(ctx: Any) -> None:
        ctx.state["x"] = 1

    engine = chain("f", only).build(store=store, executor=executor)
    driver = threading.Thread(target=engine.run, kwargs={"run_id": "r1"}, daemon=True)
    driver.start()
    try:
        assert wait_until(
            lambda: store.snapshot(run_id="r1").stages["only"].status
            is StageStatus.RUNNING,
            timeout=10.0,
        )
        control.cancel(run_id="r1")
        driver.join(10.0)
    finally:
        held.release()
        driver.join(10.0)
        engine.close()
        executor.shutdown(wait=True)

    snapshot = store.snapshot(run_id="r1")
    assert snapshot is not None
    assert snapshot.status is RunStatus.CANCELLED
    assert snapshot.stages["only"].status is StageStatus.PENDING
    assert "x" not in snapshot.state
    # the first permit was handed back when the second one could not be taken
    _reacquire(coordinator, free, "free")


def test_same_thread_executor_accessors_and_wait_stopped_exit_paths() -> None:
    executor = Executor(max_workers=2)
    try:
        assert executor.max_workers == 2
        assert executor.wait_stopped("r1", lambda: False, abort=lambda: True) is False
        assert executor.wait_stopped("r1", lambda: False, timeout=0.0) is False
    finally:
        executor.shutdown(wait=True)


def test_discard_handles_coroutines_and_plain_objects() -> None:
    async def _pending() -> None:
        return None

    coroutine = _pending()
    engine_module._discard(coroutine)
    assert coroutine.cr_frame is None
    engine_module._discard(object())


def test_advance_defers_while_a_stage_task_is_still_registered() -> None:
    store = InMemoryStateStore()
    engine = chain("f", _noop_stage()).build(store=store, run_lease=None)
    try:
        engine.create(run_id="r1")
        run_state = engine._run_state("r1")
        stale = object()
        run_state.running["only"] = stale

        paused = store.snapshot(run_id="r1")
        assert paused is not None
        paused.status = RunStatus.PAUSED
        store.save_snapshot(snapshot=paused, expected_version=paused.version)
        engine._advance(run_id="r1")
        assert store.snapshot(run_id="r1").status is RunStatus.PAUSED  # type: ignore[union-attr]
        assert engine._states.get("r1") is run_state

        failed = store.snapshot(run_id="r1")
        assert failed is not None
        failed.status = RunStatus.RUNNING
        failed.stages["only"].status = StageStatus.FAILED
        store.save_snapshot(snapshot=failed, expected_version=failed.version)
        engine._advance(run_id="r1")
        assert store.snapshot(run_id="r1").status is RunStatus.RUNNING  # type: ignore[union-attr]

        running = store.snapshot(run_id="r1")
        assert running is not None
        running.stages["only"].status = StageStatus.RUNNING
        store.save_snapshot(snapshot=running, expected_version=running.version)
        engine._advance(run_id="r1")
        assert store.snapshot(run_id="r1").status is RunStatus.RUNNING  # type: ignore[union-attr]
        assert run_state.running["only"] is stale
    finally:
        engine.close()


def test_run_task_ignores_a_stale_running_token() -> None:
    store = InMemoryStateStore()
    engine = chain("f", _noop_stage()).build(store=store, run_lease=None)
    try:
        engine.create(run_id="r1")
        run_state = engine._run_state("r1")
        stale = object()
        run_state.running["only"] = stale

        engine._run_task("r1", "only", object())

        snapshot = store.snapshot(run_id="r1")
        assert snapshot is not None
        assert snapshot.stages["only"].status is StageStatus.SUCCEEDED
        assert snapshot.status is RunStatus.RUNNING
        assert run_state.running["only"] is stale
    finally:
        engine.close()


def test_execute_stage_skips_when_run_is_already_paused() -> None:
    store = InMemoryStateStore()
    engine = chain("f", _noop_stage()).build(store=store, run_lease=None)
    try:
        engine.create(run_id="r1")
        ControlPlane(store=store).pause(run_id="r1")

        engine._execute_stage("r1", "only")

        snapshot = store.snapshot(run_id="r1")
        assert snapshot is not None
        assert snapshot.stages["only"].visits == 0
        assert snapshot.stages["only"].status is StageStatus.PENDING
    finally:
        engine.close()
