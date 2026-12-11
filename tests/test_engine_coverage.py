"""Coverage gap tests for ``crawlflow.engine`` and ``crawlflow.executor``.

Every case here drives a real engine path that the behavioural suites do not
reach: constructor validation, lease heartbeat outcomes, crash recovery of a
stage task, coordination permits, sub-run abandonment and the defensive
branches that only fire on inconsistent or interrupted state.

Fault injection (fake stores, a fake SubRunner, a same-thread executor) is used
only where the branch cannot be reached otherwise; each test documents why the
injection makes the branch deterministic.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import threading
from concurrent.futures import Future
from typing import Any

import pytest
from helpers import chain, make_snapshot, wait_until

import crawlflow.engine as engine_module
from crawlflow import (
    App,
    ControlPlane,
    Coordinator,
    CrawlflowError,
    EventType,
    Executor,
    Flow,
    InMemoryStateStore,
    Policy,
    RetryPolicy,
    RunLockedError,
    RunNotFoundError,
    RunSnapshot,
    RunStatus,
    SnapshotConflictError,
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


class FakeSubRunner:
    """A SubRunner whose child runs are real store records we fully control."""

    def __init__(
        self,
        store: InMemoryStateStore,
        *,
        link_parent: bool = True,
        execute: Any = None,
        wait: Any = None,
    ) -> None:
        self._store = store
        self._link_parent = link_parent
        self._execute = execute
        self._wait = wait
        self.created: list[str] = []
        self.executed: list[str] = []
        self.waited: list[list[str]] = []

    def create_child(
        self,
        *,
        parent_run_id: str,
        flow: str,
        state: dict[str, Any],
        run_id: str | None,
    ) -> str:
        child_id = run_id if run_id is not None else f"child-{len(self.created) + 1}"
        self.created.append(child_id)
        self._store.create_run(
            snapshot=RunSnapshot(
                run_id=child_id,
                flow_name=flow,
                status=RunStatus.RUNNING,
                version=0,
                created_at=1.0,
                updated_at=1.0,
                stages={},
                state=dict(state),
                parent_run_id=parent_run_id if self._link_parent else None,
            )
        )
        return child_id

    def execute(self, run_id: str) -> None:
        self.executed.append(run_id)
        if self._execute is not None:
            self._execute(run_id)

    def wait(
        self,
        *,
        run_ids: Any,
        abort: Any,
        timeout: float | None = None,
    ) -> None:
        self.waited.append(list(run_ids))
        if self._wait is not None:
            self._wait(run_ids, abort, timeout)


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


def test_run_fails_when_the_snapshot_holds_a_stage_the_flow_dropped() -> None:
    @stage(name="collect")
    def collect(ctx: Any) -> None:
        ctx.state["collected"] = True

    @stage(name="parse")
    def parse(ctx: Any) -> None:
        ctx.state["parsed"] = True

    @stage(name="legacy")
    def legacy(ctx: Any) -> None:
        ctx.state["legacy"] = True

    store = InMemoryStateStore()
    creator = chain("demo", collect, parse, legacy).build(store=store)
    creator.create(run_id="r1")
    creator.close()

    # the deployed flow no longer declares "legacy", but the pending run does
    @stage(name="collect")
    def collect2(ctx: Any) -> None:
        ctx.state["collected"] = True

    @stage(name="parse")
    def parse2(ctx: Any) -> None:
        ctx.state["parsed"] = True

    engine = chain("demo", collect2, parse2).build(store=store)
    try:
        snapshot = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert "unsatisfiable dependencies" in (snapshot.error or "")
    assert "legacy" in (snapshot.error or "")
    assert snapshot.stages["legacy"].status is StageStatus.PENDING
    assert snapshot.stages["collect"].status is StageStatus.SUCCEEDED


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
    engine = Flow(name="f", entry=("first", "second"), stages=[first, second]).build(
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

    @stage(name="flaky", retry=RetryPolicy(max_attempts=2, backoff=0.0))
    def flaky(ctx: Any) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("boom")
        ctx.state["ok"] = True

    engine = chain("f", flaky).build(
        store=InMemoryStateStore(), sleep=sleeps.append
    )
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["flaky"].attempts == 2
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


def test_loop_leaves_a_descendant_that_is_still_running_alone() -> None:
    slow_running = threading.Event()
    release_slow = threading.Event()
    visits = {"loop": 0}

    @stage(name="root", next_stages=("slow", "loop"))
    def root(ctx: Any) -> None:
        ctx.state["root"] = ctx.state.get("root", 0) + 1

    @stage(name="slow")
    def slow(ctx: Any) -> None:
        slow_running.set()
        release_slow.wait(10.0)
        ctx.state["slow"] = True

    @stage(name="loop")
    def loop(ctx: Any) -> str | None:
        visits["loop"] += 1
        if visits["loop"] == 1:
            # "slow" is a descendant of "root" and is still running
            assert wait_until(
                lambda: store.snapshot(run_id="r1").stages["slow"].status
                is StageStatus.RUNNING,
                timeout=10.0,
            )
            return "root"
        ctx.state["loop"] = True
        return None

    store = InMemoryStateStore()
    engine = Flow(name="f", entry=("root",), stages=[root, slow, loop]).build(store=store)
    driver = threading.Thread(target=engine.run, kwargs={"run_id": "r1"}, daemon=True)
    driver.start()
    try:
        assert slow_running.wait(10.0)
        assert wait_until(
            lambda: store.snapshot(run_id="r1").stages["loop"].visits == 2
            and store.snapshot(run_id="r1").stages["loop"].status
            is StageStatus.SUCCEEDED,
            timeout=10.0,
        )
        release_slow.set()
        driver.join(10.0)
    finally:
        release_slow.set()
        driver.join(10.0)
        engine.close()

    snapshot = store.snapshot(run_id="r1")
    assert snapshot is not None
    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["slow"].visits == 1
    assert snapshot.stages["root"].visits == 2
    assert snapshot.stages["loop"].visits == 2


# ----------------------------------------------------------------- contracts


def test_timed_sync_stage_returns_its_result() -> None:
    @stage(name="only", timeout=5.0)
    def only(ctx: Any) -> None:
        ctx.state["x"] = 1

    engine = chain("f", only).build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"x": 1}


def test_timed_sync_stage_propagates_its_error() -> None:
    @stage(name="only", timeout=5.0)
    def only(ctx: Any) -> None:
        raise RuntimeError("boom")

    engine = chain("f", only).build(store=InMemoryStateStore())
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


def test_timed_sync_stage_may_return_an_awaitable() -> None:
    @stage(name="only", timeout=5.0)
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


def test_async_stage_is_refused_under_gevent_monkey_patching(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(engine_module, "_gevent_patched", lambda: True)

    async def only(ctx: Any) -> None:
        ctx.state["x"] = 1

    engine = chain("f", stage(name="only")(only)).build(
        store=InMemoryStateStore()
    )
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert "gevent" in (snapshot.stages["only"].error or "")


def test_async_refusal_tolerates_a_plain_awaitable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(engine_module, "_gevent_patched", lambda: True)

    class Plain:
        def __await__(self) -> Any:
            yield from ()

    @stage(name="only")
    def only(ctx: Any) -> Any:
        return Plain()

    engine = chain("f", only).build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert "gevent" in (snapshot.stages["only"].error or "")


def test_async_stage_runs_when_gevent_is_not_installed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # a None entry in sys.modules makes `import gevent.monkey` raise ImportError
    monkeypatch.setitem(sys.modules, "gevent.monkey", None)

    async def only(ctx: Any) -> None:
        ctx.state["x"] = 1

    engine = chain("f", stage(name="only")(only)).build(
        store=InMemoryStateStore()
    )
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"x": 1}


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


# ------------------------------------------------------------------ sub-runs


def test_spawn_without_a_subrunner_fails_the_stage() -> None:
    @stage(name="only")
    def only(ctx: Any) -> None:
        ctx.spawn(flow="child")

    engine = chain("f", only).build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert "SubRunner" in (snapshot.stages["only"].error or "")


def test_join_without_a_subrunner_fails_the_stage() -> None:
    @stage(name="only")
    def only(ctx: Any) -> None:
        ctx.join(["child"])

    engine = chain("f", only).build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert "SubRunner" in (snapshot.stages["only"].error or "")


def test_join_of_no_sub_runs_only_checkpoints() -> None:
    store = InMemoryStateStore()
    subrunner = FakeSubRunner(store)
    joined: list[Any] = []

    @stage(name="only")
    def only(ctx: Any) -> None:
        joined.append(ctx.join([]))

    engine = chain("f", only).build(store=store, subrunner=subrunner)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert joined == [[]]
    assert subrunner.waited == []


def test_join_accepts_a_run_this_engine_did_not_spawn() -> None:
    store = InMemoryStateStore()
    store.create_run(snapshot=make_snapshot(run_id="other", status=RunStatus.SUCCEEDED))
    subrunner = FakeSubRunner(store)
    seen: list[str] = []

    @stage(name="only")
    def only(ctx: Any) -> None:
        summaries = ctx.join(["other"])
        seen.extend(summary.run_id for summary in summaries)

    engine = chain("f", only).build(store=store, subrunner=subrunner)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert seen == ["other"]
    assert subrunner.waited == [["other"]]


def test_join_reports_a_sub_run_that_disappeared() -> None:
    store = VanishingStore()
    subrunner = FakeSubRunner(
        store, wait=lambda run_ids, abort, timeout: store.vanished.update(run_ids)
    )

    @stage(name="only")
    def only(ctx: Any) -> None:
        child = ctx.spawn(flow="child", run_id="c1")
        ctx.join([child])

    engine = chain("f", only).build(store=store, subrunner=subrunner)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert "disappeared" in (snapshot.stages["only"].error or "")


def test_sub_run_policies_are_acquired_and_released() -> None:
    coordinator = Coordinator()
    executor = Executor(max_workers=2, coordinator=coordinator)
    store = InMemoryStateStore()
    subrunner = FakeSubRunner(store)
    policy = Policy(key="child-{run_id}", max_concurrency=1)

    @stage(name="fan", sub_run_policies=(policy,))
    def fan(ctx: Any) -> None:
        child = ctx.spawn(flow="child", run_id="c1")
        ctx.join([child])

    engine = chain("parent", fan).build(
        store=store, executor=executor, subrunner=subrunner
    )
    try:
        snapshot = engine.run(run_id="p1")
    finally:
        engine.close()
        executor.shutdown(wait=True)

    assert snapshot.status is RunStatus.SUCCEEDED
    assert subrunner.executed == ["c1"]
    _reacquire(coordinator, policy, "child-p1")


def test_child_crash_is_logged_and_reported_as_finished(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger="crawlflow.engine")
    store = InMemoryStateStore()

    def boom(run_id: str) -> None:
        raise RuntimeError("child boom")

    subrunner = FakeSubRunner(store, execute=boom)

    @stage(name="fan")
    def fan(ctx: Any) -> None:
        child = ctx.spawn(flow="child", run_id="c1")
        ctx.join([child])

    engine = chain("parent", fan).build(
        store=store, subrunner=subrunner
    )
    try:
        snapshot = engine.run(run_id="p1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert "sub-run c1 crashed" in caplog.text
    finished = [
        event
        for event in store.events(run_id="p1")
        if event.type is EventType.SUB_RUN_FINISHED
    ]
    assert [event.data["sub_run_id"] for event in finished] == ["c1"]


def test_unstarted_sub_run_is_cancelled_when_the_parent_stops() -> None:
    coordinator = Coordinator()
    executor = Executor(max_workers=2, coordinator=coordinator)
    store = InMemoryStateStore()
    control = ControlPlane(store=store)
    busy = Policy(key="busy", exclusive=True)
    held = coordinator.acquire(busy, key="busy")
    assert held is not None
    # the child is not linked to the parent, so cancelling the parent does not
    # cascade into it and the engine has to abandon it itself
    subrunner = FakeSubRunner(store, link_parent=False)

    @stage(name="fan", sub_run_policies=(busy,))
    def fan(ctx: Any) -> None:
        ctx.spawn(flow="child", run_id="c1")
        control.cancel(run_id="p1")
        assert wait_until(
            lambda: store.run_status(run_id="c1") is RunStatus.CANCELLED, timeout=10.0
        )

    engine = chain("parent", fan).build(
        store=store, executor=executor, subrunner=subrunner
    )
    try:
        snapshot = engine.run(run_id="p1")
    finally:
        held.release()
        engine.close()
        executor.shutdown(wait=True)

    assert snapshot.status is RunStatus.CANCELLED
    child = store.snapshot(run_id="c1")
    assert child is not None
    assert child.status is RunStatus.CANCELLED
    assert child.error == "parent run stopped before the sub-run started"
    assert subrunner.executed == []
    assert any(
        event.type is EventType.RUN_CANCELLED for event in store.events(run_id="c1")
    )


def test_unstarted_sub_run_survives_a_conflicting_cancel(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="crawlflow.engine")
    coordinator = Coordinator()
    executor = Executor(max_workers=2, coordinator=coordinator)
    store = VanishingStore()
    control = ControlPlane(store=store)
    busy = Policy(key="busy", exclusive=True)
    held = coordinator.acquire(busy, key="busy")
    assert held is not None
    subrunner = FakeSubRunner(store, link_parent=False)

    @stage(name="fan", sub_run_policies=(busy,))
    def fan(ctx: Any) -> None:
        ctx.spawn(flow="child", run_id="c1")
        store.conflicts.add("c1")
        control.cancel(run_id="p1")
        assert wait_until(
            lambda: "could not cancel unstarted sub-run c1" in caplog.text,
            timeout=10.0,
        )

    engine = chain("parent", fan).build(
        store=store, executor=executor, subrunner=subrunner
    )
    try:
        snapshot = engine.run(run_id="p1")
    finally:
        held.release()
        engine.close()
        executor.shutdown(wait=True)

    assert snapshot.status is RunStatus.CANCELLED
    child = store.snapshot(run_id="c1")
    assert child is not None
    assert child.status is RunStatus.RUNNING


def test_already_stopped_sub_run_is_left_alone() -> None:
    coordinator = Coordinator()
    executor = Executor(max_workers=2, coordinator=coordinator)
    store = InMemoryStateStore()
    control = ControlPlane(store=store)
    busy = Policy(key="busy", exclusive=True)
    held = coordinator.acquire(busy, key="busy")
    assert held is not None
    subrunner = FakeSubRunner(store, link_parent=False)

    @stage(name="fan", sub_run_policies=(busy,))
    def fan(ctx: Any) -> None:
        ctx.spawn(flow="child", run_id="c1")
        # the child is already terminal before the parent stops
        control.cancel(run_id="c1")
        control.cancel(run_id="p1")
        assert wait_until(
            lambda: any(
                event.type is EventType.SUB_RUN_FINISHED
                for event in store.events(run_id="p1")
            ),
            timeout=10.0,
        )

    engine = chain("parent", fan).build(
        store=store, executor=executor, subrunner=subrunner
    )
    try:
        snapshot = engine.run(run_id="p1")
    finally:
        held.release()
        engine.close()
        executor.shutdown(wait=True)

    assert snapshot.status is RunStatus.CANCELLED
    child = store.snapshot(run_id="c1")
    assert child is not None
    assert child.status is RunStatus.CANCELLED
    # the engine did not overwrite the child's own cancellation
    assert child.error is None
    assert subrunner.executed == []


def test_missing_sub_run_is_reported_as_missing() -> None:
    coordinator = Coordinator()
    executor = Executor(max_workers=2, coordinator=coordinator)
    store = VanishingStore()
    control = ControlPlane(store=store)
    busy = Policy(key="busy", exclusive=True)
    held = coordinator.acquire(busy, key="busy")
    assert held is not None
    subrunner = FakeSubRunner(store, link_parent=False)

    @stage(name="fan", sub_run_policies=(busy,))
    def fan(ctx: Any) -> None:
        ctx.spawn(flow="child", run_id="c1")
        # the child record disappears before the parent stops
        store.vanished.add("c1")
        control.cancel(run_id="p1")
        assert wait_until(
            lambda: any(
                event.type is EventType.SUB_RUN_FINISHED
                for event in store.events(run_id="p1")
            ),
            timeout=10.0,
        )

    engine = chain("parent", fan).build(
        store=store, executor=executor, subrunner=subrunner
    )
    try:
        snapshot = engine.run(run_id="p1")
    finally:
        held.release()
        engine.close()
        executor.shutdown(wait=True)

    assert snapshot.status is RunStatus.CANCELLED
    finished = [
        event
        for event in store.events(run_id="p1")
        if event.type is EventType.SUB_RUN_FINISHED
    ]
    assert [event.data["status"] for event in finished] == ["missing"]


def test_join_gives_up_when_the_parent_stops_out_of_band() -> None:
    started = threading.Event()
    release = threading.Event()

    @stage(name="slow")
    def slow(ctx: Any) -> None:
        started.set()
        release.wait(10.0)
        ctx.state["slow"] = True

    slow_child = chain("slowchild", slow)

    @stage(name="fan")
    def fan(ctx: Any) -> None:
        ids = [ctx.spawn(flow="slowchild", run_id="c1")]
        ctx.join(ids)

    store = InMemoryStateStore()
    app = App(
        store=store,
        flows=[chain("parent", fan), slow_child],
        workers=2,
        poll_interval=0.05,
    )
    app.open()
    try:
        app.start(flow="parent", run_id="p1")
        assert started.wait(10.0)
        # an out-of-band cancellation that does not cascade into the child
        parent = store.snapshot(run_id="p1")
        assert parent is not None
        parent.status = RunStatus.CANCELLED
        store.save_snapshot(snapshot=parent, expected_version=parent.version)
        assert wait_until(
            lambda: store.snapshot(run_id="p1").stages["fan"].status
            is StageStatus.PENDING,
            timeout=10.0,
        )
    finally:
        release.set()
        app.close()

    assert store.run_status(run_id="p1") is RunStatus.CANCELLED
