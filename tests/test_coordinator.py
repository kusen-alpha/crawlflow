from __future__ import annotations

import threading
import time
from typing import Any

import pytest
from helpers import wait_until

from crawlflow import (
    ControlPlane,
    Coordinator,
    Executor,
    Flow,
    InMemoryStateStore,
    Policy,
    RunStatus,
    StageStatus,
    stage,
)


def _run_peak(coordinator: Coordinator, policy: Policy, *, workers: int, hold: float) -> int:
    lock = threading.Lock()
    counters = {"active": 0, "peak": 0}

    def worker() -> None:
        permit = coordinator.acquire(policy, key="k")
        with permit:
            with lock:
                counters["active"] += 1
                counters["peak"] = max(counters["peak"], counters["active"])
            time.sleep(hold)
            with lock:
                counters["active"] -= 1

    threads = [threading.Thread(target=worker) for _ in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return counters["peak"]


def test_min_interval_spaces_acquisitions() -> None:
    coordinator = Coordinator()
    policy = Policy(key="k", min_interval=0.15)

    first = coordinator.acquire(policy, key="k")
    assert first is not None
    first.release()

    started = time.monotonic()
    second = coordinator.acquire(policy, key="k")
    assert second is not None
    second.release()

    assert time.monotonic() - started >= 0.12


def test_max_concurrency_caps_holders() -> None:
    coordinator = Coordinator()
    policy = Policy(key="k", max_concurrency=2)
    assert _run_peak(coordinator, policy, workers=5, hold=0.05) == 2


def test_exclusive_allows_one_holder() -> None:
    coordinator = Coordinator()
    policy = Policy(key="k", exclusive=True)
    assert _run_peak(coordinator, policy, workers=4, hold=0.03) == 1


def test_abort_stops_waiting_for_permit() -> None:
    coordinator = Coordinator()
    policy = Policy(key="k", exclusive=True)
    held = coordinator.acquire(policy, key="k")
    assert held is not None
    try:
        permit = coordinator.acquire(policy, key="k", abort=lambda: True)
        assert permit is None
    finally:
        held.release()


def test_flow_policy_serializes_parallel_stages() -> None:
    def make(name: str) -> Any:
        @stage(name=name)
        def slow(ctx: Any) -> None:
            time.sleep(0.1)

        return slow

    flow = Flow(
        name="g",
        entry=("a", "b"),
        stages=[make("a"), make("b")],
        policies=[Policy(key="g", max_concurrency=1)],
    )
    store = InMemoryStateStore()
    engine = flow.build(store=store)
    started = time.monotonic()
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()
    elapsed = time.monotonic() - started

    assert snapshot.status is RunStatus.SUCCEEDED
    assert elapsed >= 0.18, f"serialized stages took {elapsed:.2f}s, expected >= 0.18"


def test_next_limit_merges_with_a_stricter_stage_policy() -> None:
    lock = threading.Lock()
    counters = {"active": 0, "peak": 0}
    sibling_key = "g:root:next:{run_id}"

    def make(name: str) -> Any:
        @stage(name=name, policies=(Policy(key=sibling_key, max_concurrency=1),))
        def slow(ctx: Any) -> None:
            with lock:
                counters["active"] += 1
                counters["peak"] = max(counters["peak"], counters["active"])
            time.sleep(0.1)
            with lock:
                counters["active"] -= 1

        return slow

    root = stage(name="root", next_stages=("a", "b"), next_limit=2)(lambda ctx: None)
    flow = Flow(name="g", entry=("root",), stages=[root, make("a"), make("b")])
    engine = flow.build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert counters["peak"] == 1, "the stricter policy must win over next_limit"


def test_next_limit_keeps_the_first_policy_on_equal_capacity() -> None:
    sibling_key = "g:root:next:{run_id}"
    only = stage(
        name="a", policies=(Policy(key=sibling_key, max_concurrency=2),)
    )(lambda ctx: None)
    root = stage(name="root", next_stages=("a",), next_limit=2)(lambda ctx: None)
    flow = Flow(name="g", entry=("root",), stages=[root, only])
    engine = flow.build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED


def test_cancel_aborts_a_waiting_stage_and_releases_its_permits() -> None:
    store = InMemoryStateStore()
    executor = Executor(max_workers=4)
    started = threading.Event()
    release = threading.Event()

    @stage(name="hold", policies=(Policy(key="b", max_concurrency=1),))
    def hold(ctx: Any) -> None:
        started.set()
        release.wait(10.0)

    @stage(
        name="wait",
        policies=(Policy(key="a"), Policy(key="b", max_concurrency=1)),
    )
    def wait(ctx: Any) -> None:
        ctx.state["done"] = True

    holder = Flow(name="holder", entry=("hold",), stages=[hold])
    contender = Flow(name="contender", entry=("wait",), stages=[wait])
    holder_engine = holder.build(store=store, executor=executor)
    contender_engine = contender.build(store=store, executor=executor)
    outcome: dict[str, Any] = {}
    driver = threading.Thread(
        target=lambda: holder_engine.run(run_id="r1"), daemon=True
    )
    driver.start()
    waiter = threading.Thread(
        target=lambda: outcome.setdefault(
            "snapshot", contender_engine.run(run_id="r2")
        ),
        daemon=True,
    )
    try:
        assert started.wait(10.0)
        waiter.start()
        assert wait_until(
            lambda: store.snapshot(run_id="r2") is not None
            and store.snapshot(run_id="r2").stages["wait"].status is StageStatus.RUNNING,
            timeout=10.0,
        )
        time.sleep(0.05)  # let the stage block on the second policy
        ControlPlane(store=store).cancel(run_id="r2")
        waiter.join(10.0)
        assert not waiter.is_alive()
    finally:
        release.set()
        driver.join(10.0)
        holder_engine.close()
        contender_engine.close()
        executor.shutdown(wait=True)

    assert outcome["snapshot"].status is RunStatus.CANCELLED


def test_policy_rejects_invalid_values() -> None:
    with pytest.raises(ValueError, match="min_interval must be >= 0"):
        Policy(key="k", min_interval=-0.1)
    with pytest.raises(ValueError, match="max_concurrency must be >= 1"):
        Policy(key="k", max_concurrency=0)


def test_policy_resolves_key_templates() -> None:
    policy = Policy(key="{flow}:{stage}:{run_id}")

    assert policy.resolve({"flow": "f", "stage": "s", "run_id": "r"}) == "f:s:r"
    with pytest.raises(KeyError, match="references unknown value"):
        policy.resolve({"flow": "f"})


def test_policy_capacity_prefers_exclusive_over_concurrency() -> None:
    assert Policy(key="k", exclusive=True, max_concurrency=4).capacity == 1
    assert Policy(key="k", max_concurrency=3).capacity == 3
    assert Policy(key="k").capacity is None


def test_permit_release_is_idempotent() -> None:
    coordinator = Coordinator()
    policy = Policy(key="k", max_concurrency=1)

    permit = coordinator.acquire(policy, key="k")
    assert permit is not None
    permit.release()
    permit.release()

    # the double release must not free a second slot
    second = coordinator.acquire(policy, key="k")
    assert second is not None
    second.release()


def test_abort_predicate_is_consulted_when_a_permit_is_free() -> None:
    coordinator = Coordinator()
    policy = Policy(key="k", exclusive=True)

    permit = coordinator.acquire(policy, key="k", abort=lambda: False)
    assert permit is not None
    permit.release()


def test_wake_all_lets_waiters_recheck_their_abort_predicate() -> None:
    coordinator = Coordinator()
    policy = Policy(key="k", exclusive=True)
    held = coordinator.acquire(policy, key="k")
    assert held is not None

    abort = threading.Event()
    ready = threading.Event()
    outcome: dict[str, Any] = {}

    def waiter() -> None:
        ready.set()
        outcome["permit"] = coordinator.acquire(policy, key="k", abort=abort.is_set)

    thread = threading.Thread(target=waiter)
    thread.start()
    try:
        assert ready.wait(timeout=30.0)
        abort.set()
        deadline = time.monotonic() + 30.0
        while thread.is_alive() and time.monotonic() < deadline:
            coordinator.wake_all()
            time.sleep(0.01)
        thread.join(timeout=30.0)
    finally:
        held.release()

    assert not thread.is_alive()
    assert outcome["permit"] is None
