from __future__ import annotations

import os
import threading
import time
from typing import Any

import pytest

from crawlflow import (
    Backend,
    Executor,
    Flow,
    FlowConfigError,
    InMemoryStateStore,
    Job,
    JobGroup,
    Stage,
    parallel,
)


def _noop(ctx: Any) -> None:
    return None


def _branch(ctx: Any, key: str, delay: float) -> None:
    ctx.state[f"{key}_pid"] = os.getpid()
    ctx.state[f"{key}_thread"] = threading.get_ident()
    ctx.state[f"{key}_start"] = time.monotonic()
    time.sleep(delay)
    ctx.state[f"{key}_end"] = time.monotonic()


def _branch_a(ctx: Any) -> None:
    _branch(ctx, "a", 0.2)


def _branch_b(ctx: Any) -> None:
    _branch(ctx, "b", 0.2)


def _stage_left(ctx: Any) -> None:
    ctx.state["left_pid"] = os.getpid()
    ctx.state["left_start"] = time.monotonic()
    time.sleep(0.2)
    ctx.state["left_end"] = time.monotonic()


def _stage_right(ctx: Any) -> None:
    ctx.state["right_pid"] = os.getpid()
    ctx.state["right_start"] = time.monotonic()
    time.sleep(0.2)
    ctx.state["right_end"] = time.monotonic()


def _stage_tail(ctx: Any) -> None:
    ctx.state["tail_pid"] = os.getpid()


def _entry_process(ctx: Any) -> None:
    ctx.state["entry_pid"] = os.getpid()


def _job_process_a(ctx: Any) -> None:
    ctx.state["job_a_pid"] = os.getpid()


def _job_process_b(ctx: Any) -> None:
    ctx.state["job_b_pid"] = os.getpid()


def _overlap(state: dict[str, Any], left: str, right: str) -> bool:
    return max(state[f"{left}_start"], state[f"{right}_start"]) < min(
        state[f"{left}_end"], state[f"{right}_end"]
    )


# ---------------------------------------------------------------- validation


def test_parallel_executor_defaults_and_validation() -> None:
    group = parallel(Job(_noop, name="a"))
    assert group.executor is Backend.THREAD
    assert parallel(Job(_noop, name="a"), executor="process").executor is Backend.PROCESS
    direct = JobGroup((Job(_noop, name="a"),), executor="process")  # type: ignore[arg-type]
    assert direct.executor is Backend.PROCESS
    default = JobGroup((Job(_noop, name="a"),), executor=None)  # type: ignore[arg-type]
    assert default.executor is Backend.THREAD
    with pytest.raises(FlowConfigError, match="executor must be 'thread' or 'process'"):
        parallel(Job(_noop, name="a"), executor="gpu")
    with pytest.raises(FlowConfigError, match="executor must be 'thread' or 'process'"):
        Flow(
            name="bad",
            entry=Stage(name="s", jobs=(Job(_noop, name="j"),)),
            entry_executor="gpu",
        )


def test_executor_exposes_process_pool_settings() -> None:
    executor = Executor(
        max_workers=1,
        max_tasks_per_child=5,
        cancel_grace=1.5,
    )
    try:
        assert executor.max_tasks_per_child == 5
        assert executor.cancel_grace == 1.5
    finally:
        executor.shutdown()


def test_nested_process_groups_rejected() -> None:
    with pytest.raises(FlowConfigError, match="nested process"):
        Flow(
            name="bad",
            entry=Stage(
                name="s",
                jobs=(parallel(Job(_noop, name="a"), executor="process"),),
            ),
            entry_executor="process",
        )
    root = Stage(name="root", jobs=(Job(_noop, name="root"),))
    inner = Stage(
        name="inner",
        jobs=(parallel(Job(_noop, name="inner"), executor="process"),),
    )
    root.next_stages = parallel(inner, executor="process")
    with pytest.raises(FlowConfigError, match="nested process"):
        Flow(name="bad", entry=root)

    nested_root = Stage(name="root", jobs=(Job(_noop, name="root"),))
    middle = Stage(name="middle", jobs=(Job(_noop, name="middle"),))
    leaf = Stage(name="leaf", jobs=(Job(_noop, name="leaf"),))
    middle.next_stages = parallel(leaf, executor="process")
    nested_root.next_stages = parallel(middle, executor="process")
    with pytest.raises(FlowConfigError, match="nested process"):
        Flow(name="bad", entry=nested_root)


def test_process_definitions_require_picklable_jobs() -> None:
    with pytest.raises(FlowConfigError, match="not picklable"):
        Flow(
            name="bad",
            entry=Stage(
                name="s",
                jobs=(parallel(Job(lambda ctx: None, name="j"), executor="process"),),
            ),
        )
    with pytest.raises(FlowConfigError, match="not picklable"):
        Flow(
            name="bad",
            entry=Stage(
                name="s",
                jobs=(Job(lambda ctx: None, name="j"),),
            ),
            entry_executor="process",
        )


# ---------------------------------------------------------------- execution


def test_job_process_group_sizes_its_own_process_pool() -> None:
    flow = Flow(
        name="f",
        entry=Stage(
            name="s",
            jobs=(
                parallel(
                    Job(_branch_a, name="a"),
                    Job(_branch_b, name="b"),
                    max_workers=2,
                    executor="process",
                ),
            ),
        ),
    )
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    try:
        snap = flow.build(store=store, executor=executor).run(run_id="r1")
    finally:
        executor.shutdown()
    assert snap.status.value == "succeeded", snap.error
    assert snap.state["a_pid"] != os.getpid()
    assert snap.state["b_pid"] != os.getpid()
    assert snap.state["a_pid"] != snap.state["b_pid"]
    assert _overlap(snap.state, "a", "b")


def test_job_process_group_max_workers_one_serializes() -> None:
    flow = Flow(
        name="f",
        entry=Stage(
            name="s",
            jobs=(
                parallel(
                    Job(_branch_a, name="a"),
                    Job(_branch_b, name="b"),
                    max_workers=1,
                    executor="process",
                ),
            ),
        ),
    )
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=2)
    try:
        snap = flow.build(store=store, executor=executor).run(run_id="r1")
    finally:
        executor.shutdown()
    assert snap.status.value == "succeeded", snap.error
    assert not _overlap(snap.state, "a", "b")


def test_job_thread_group_runs_on_group_owned_threads() -> None:
    flow = Flow(
        name="f",
        entry=Stage(
            name="s",
            jobs=(
                parallel(
                    Job(_branch_a, name="a"),
                    Job(_branch_b, name="b"),
                    max_workers=2,
                ),
            ),
        ),
    )
    store = InMemoryStateStore()
    engine = flow.build(store=store)
    try:
        snap = engine.run(run_id="r1")
    finally:
        engine.close()
    assert snap.status.value == "succeeded", snap.error
    assert snap.state["a_pid"] == os.getpid()
    assert snap.state["a_thread"] != snap.state["b_thread"]
    assert _overlap(snap.state, "a", "b")


def test_engine_close_shuts_down_cached_stage_group_pool() -> None:
    started = threading.Event()
    release = threading.Event()

    def block(ctx: Any) -> None:
        started.set()
        release.wait(10.0)

    root = Stage(name="root", jobs=(Job(_noop, name="root"),))
    blocked = Stage(name="blocked", jobs=(Job(block, name="block"),))
    root.next_stages = parallel(blocked, max_workers=1)
    executor = Executor(max_workers=2)
    engine = Flow(name="f", entry=root).build(
        store=InMemoryStateStore(), executor=executor
    )
    driver = threading.Thread(
        target=lambda: engine.run(run_id="r1"), daemon=True
    )
    driver.start()
    try:
        assert started.wait(10.0)
        engine.close()
    finally:
        release.set()
        driver.join(10.0)
        engine.close()
        executor.shutdown(wait=True)
    assert not driver.is_alive()


def test_job_group_surfaces_unexpected_worker_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    flow = Flow(
        name="f",
        entry=Stage(
            name="s",
            jobs=(
                parallel(
                    Job(_noop, name="a"),
                    Job(_noop, name="b"),
                    max_workers=2,
                ),
            ),
        ),
    )
    store = InMemoryStateStore()
    engine = flow.build(store=store)
    original = engine._interrupted

    def interrupted(run_id: str) -> bool:
        if threading.current_thread().name.startswith("crawlflow-job-"):
            raise RuntimeError("worker boom")
        return original(run_id)

    monkeypatch.setattr(engine, "_interrupted", interrupted)
    try:
        snap = engine.run(run_id="r1")
    finally:
        engine.close()
    assert snap.status.value == "failed"
    assert snap.stages["s"].error is not None
    assert "worker boom" in snap.stages["s"].error


def test_stage_process_group_sizes_its_own_process_pool() -> None:
    root = Stage(name="root", jobs=(Job(_noop, name="root"),))
    left = Stage(name="left", jobs=(Job(_stage_left, name="left"),))
    right = Stage(name="right", jobs=(Job(_stage_right, name="right"),))
    tail = Stage(name="tail", jobs=(Job(_stage_tail, name="tail"),))
    right.next_stages = (tail,)
    root.next_stages = parallel(left, right, max_workers=2, executor="process")
    flow = Flow(name="f", entry=root)
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    try:
        snap = flow.build(store=store, executor=executor).run(run_id="r1")
    finally:
        executor.shutdown()
    assert snap.status.value == "succeeded", snap.error
    assert snap.state["left_pid"] != os.getpid()
    assert snap.state["right_pid"] != os.getpid()
    assert snap.state["left_pid"] != snap.state["right_pid"]
    assert snap.state["tail_pid"] != os.getpid()
    assert _overlap(snap.state, "left", "right")


def test_process_entry_and_thread_group_in_child_process() -> None:
    flow = Flow(
        name="f",
        entry=Stage(
            name="s",
            jobs=(
                parallel(
                    Job(_job_process_a, name="a"),
                    Job(_job_process_b, name="b"),
                    max_workers=2,
                ),
            ),
        ),
        entry_executor="process",
    )
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=1)
    try:
        snap = flow.build(store=store, executor=executor).run(run_id="r1")
    finally:
        executor.shutdown()
    assert snap.status.value == "succeeded", snap.error
    assert snap.state["job_a_pid"] != os.getpid()
    assert snap.state["job_a_pid"] == snap.state["job_b_pid"]


def test_process_entry_stage_runs_in_child_process() -> None:
    flow = Flow(
        name="f",
        entry=Stage(name="s", jobs=(Job(_entry_process, name="j"),)),
        entry_executor=Backend.PROCESS,
    )
    store = InMemoryStateStore()
    executor = Executor(max_workers=2, process_workers=2)
    try:
        snap = flow.build(store=store, executor=executor).run(run_id="r1")
    finally:
        executor.shutdown()
    assert snap.status.value == "succeeded", snap.error
    assert snap.state["entry_pid"] != os.getpid()
