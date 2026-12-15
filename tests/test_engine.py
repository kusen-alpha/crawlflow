from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest
from helpers import chain

from crawlflow import (
    Context,
    ControlPlane,
    EventType,
    InMemoryStateStore,
    Job,
    RetryPolicy,
    RunExistsError,
    RunNotFoundError,
    RunStatus,
    Stage,
    StageStatus,
    stage,
)


def event_types(store: Any, run_id: str) -> list[EventType]:
    return [event.type for event in store.events(run_id=run_id)]


def test_linear_success_passes_state_and_records_events() -> None:
    def add(ctx: Context[dict[str, Any]]) -> None:
        ctx.state["n"] = ctx.state.get("n", 0) + 1

    class Add(Stage[dict[str, Any]]):
        name = "add"
        jobs = (Job(add, name="add"),)

    @stage(name="double")
    def double(ctx: Context[dict[str, Any]]) -> None:
        ctx.state["n"] *= 2

    store = InMemoryStateStore()
    engine = chain("math", Add(), double).build(store=store)
    try:
        snapshot = engine.run(run_id="r1", initial_state={"n": 1})
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"n": 4}
    assert snapshot.stages["add"].status is StageStatus.SUCCEEDED
    assert snapshot.stages["add"].visits == 1

    types = event_types(store, "r1")
    assert types[0] is EventType.RUN_STARTED
    assert types[-1] is EventType.RUN_SUCCEEDED
    assert types.count(EventType.STAGE_STARTED) == 2
    assert types.count(EventType.STAGE_SUCCEEDED) == 2


def test_retry_succeeds_after_transient_failures() -> None:
    attempts = {"count": 0}

    def flaky(ctx: Context[dict[str, Any]]) -> None:
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise RuntimeError("boom")

    item = Stage(
        name="flaky",
        jobs=(Job(flaky, name="flaky", retry=RetryPolicy(max_attempts=3, backoff=5.0)),),
    )

    sleeps: list[float] = []
    store = InMemoryStateStore()
    engine = chain("retry", item).build(store=store, sleep=sleeps.append)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["flaky"].visits == 1
    assert snapshot.stages["flaky"].jobs["flaky"].attempts == 3
    assert sleeps == [5.0, 5.0]
    types = event_types(store, "r1")
    assert types.count(EventType.JOB_RETRY_SCHEDULED) == 2


def test_abort_marks_run_failed_and_discards_partial_state() -> None:
    def collect(ctx: Context[dict[str, Any]]) -> None:
        ctx.state["n"] = 1

    def parse(ctx: Context[dict[str, Any]]) -> None:
        ctx.state["n"] = 99
        raise RuntimeError("parse boom")

    class Collect(Stage[dict[str, Any]]):
        name = "collect"
        jobs = (Job(collect, name="collect"),)

    class Parse(Stage[dict[str, Any]]):
        name = "parse"
        jobs = (Job(parse, name="parse"),)

    store = InMemoryStateStore()
    engine = chain("f", Collect(), Parse()).build(store=store)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert snapshot.state == {"n": 1}
    assert snapshot.stages["parse"].status is StageStatus.FAILED
    assert "RuntimeError: parse boom" in (snapshot.stages["parse"].error or "")


def test_on_error_skip_continues_chain() -> None:
    def optional(ctx: Context[dict[str, Any]]) -> None:
        raise RuntimeError("not critical")

    @stage(name="final")
    def final(ctx: Context[dict[str, Any]]) -> None:
        ctx.state["done"] = True

    item = Stage(
        name="optional",
        jobs=(Job(optional, name="optional", on_error="skip"),),
    )
    store = InMemoryStateStore()
    engine = chain("f", item, final).build(store=store)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.stages["optional"].status is StageStatus.SUCCEEDED
    assert snapshot.stages["optional"].jobs["optional"].status is StageStatus.FAILED
    assert snapshot.stages["final"].status is StageStatus.SUCCEEDED
    assert snapshot.state == {"done": True}


def test_sync_job_timeout() -> None:
    def slow(ctx: Context[dict[str, Any]]) -> None:
        time.sleep(0.5)

    item = Stage(name="slow", jobs=(Job(slow, name="slow", timeout=0.05),))
    store = InMemoryStateStore()
    engine = chain("f", item).build(store=store)
    try:
        started = time.monotonic()
        snapshot = engine.run(run_id="r1")
        elapsed = time.monotonic() - started
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert elapsed < 2.0
    assert "timed out" in (snapshot.stages["slow"].error or "")


def test_async_and_sync_stages_mix() -> None:
    async def first(ctx: Context[dict[str, Any]]) -> None:
        await asyncio.sleep(0.01)
        ctx.state["first"] = True

    @stage(name="second")
    def second(ctx: Context[dict[str, Any]]) -> None:
        ctx.state["second"] = True

    store = InMemoryStateStore()
    engine = chain("f", stage(name="first")(first), second).build(store=store)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"first": True, "second": True}


def test_async_job_timeout() -> None:
    async def slow(ctx: Context[dict[str, Any]]) -> None:
        await asyncio.sleep(5)

    item = Stage(name="slow", jobs=(Job(slow, name="slow", timeout=0.05),))
    store = InMemoryStateStore()
    engine = chain("f", item).build(store=store)
    try:
        started = time.monotonic()
        snapshot = engine.run(run_id="r1")
        elapsed = time.monotonic() - started
    finally:
        engine.close()

    assert snapshot.status is RunStatus.FAILED
    assert elapsed < 2.0
    assert "timed out" in (snapshot.stages["slow"].error or "")


def test_runtime_rebuilt_lazily_on_resume() -> None:
    builds: list[str] = []
    failure = {"now": True}

    def make_client() -> dict[str, bool]:
        builds.append("build")
        return {"ok": True}

    @stage(name="open")
    def open_(ctx: Context[dict[str, Any]]) -> None:
        ctx.acquire("client", make_client)

    @stage(name="parse")
    def parse(ctx: Context[dict[str, Any]]) -> None:
        assert ctx.acquire("client", make_client)["ok"]
        if failure["now"]:
            raise RuntimeError("parse boom")
        ctx.state["parsed"] = True

    @stage(name="upload")
    def upload(ctx: Context[dict[str, Any]]) -> None:
        ctx.state["uploaded"] = True

    store = InMemoryStateStore()
    flow = chain("f", open_, parse, upload)
    engine = flow.build(store=store)
    try:
        first = engine.run(run_id="r1")
    finally:
        engine.close()
    assert first.status is RunStatus.FAILED
    assert builds == ["build"]

    failure["now"] = False
    ControlPlane(store=store).retry(run_id="r1", stage="parse")
    fresh = flow.build(store=store)
    try:
        resumed = fresh.resume(run_id="r1")
    finally:
        fresh.close()

    assert resumed.status is RunStatus.SUCCEEDED
    # fresh engine, so the resource was rebuilt once for the resumed run
    assert builds == ["build", "build"]
    assert resumed.state == {"parsed": True, "uploaded": True}


def test_resume_finished_run_is_noop() -> None:
    store = InMemoryStateStore()

    @stage(name="only")
    def only(ctx: Context[dict[str, Any]]) -> None:
        ctx.state["x"] = 1

    flow = chain("f", only)
    engine = flow.build(store=store)
    try:
        engine.run(run_id="r1")
        before = len(store.events(run_id="r1"))
        snapshot = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.SUCCEEDED
    assert len(store.events(run_id="r1")) == before


def test_resume_missing_run_raises() -> None:
    engine = chain("f", stage(name="only")(lambda ctx: None)).build(
        store=InMemoryStateStore()
    )
    try:
        with pytest.raises(RunNotFoundError):
            engine.resume(run_id="missing")
    finally:
        engine.close()


def test_run_with_duplicate_id_raises() -> None:
    engine = chain("f", stage(name="only")(lambda ctx: None)).build(
        store=InMemoryStateStore()
    )
    try:
        engine.run(run_id="r1")
        with pytest.raises(RunExistsError):
            engine.run(run_id="r1")
    finally:
        engine.close()


def test_cancel_during_stage_stops_run() -> None:
    calls: list[str] = []
    store = InMemoryStateStore()
    control = ControlPlane(store=store)

    @stage(name="first")
    def first(ctx: Context[dict[str, Any]]) -> None:
        calls.append("first")
        control.cancel(run_id="r1")

    @stage(name="second")
    def second(ctx: Context[dict[str, Any]]) -> None:
        calls.append("second")

    engine = chain("f", first, second).build(store=store)
    try:
        snapshot = engine.run(run_id="r1")
    finally:
        engine.close()

    assert snapshot.status is RunStatus.CANCELLED
    assert calls == ["first"]
    assert store.snapshot(run_id="r1").status is RunStatus.CANCELLED
    assert snapshot.stages["second"].status is StageStatus.PENDING
    types = event_types(store, "r1")
    assert EventType.RUN_CANCELLED in types
    assert EventType.RUN_SUCCEEDED not in types


def test_cancelled_run_can_be_resumed() -> None:
    calls: list[str] = []
    store = InMemoryStateStore()
    control = ControlPlane(store=store)
    cancelled = {"done": False}

    @stage(name="first")
    def first(ctx: Context[dict[str, Any]]) -> None:
        calls.append("first")
        if not cancelled["done"]:
            cancelled["done"] = True
            control.cancel(run_id="r1")
        ctx.state["first"] = True

    @stage(name="second")
    def second(ctx: Context[dict[str, Any]]) -> None:
        calls.append("second")
        ctx.state["second"] = True

    engine = chain("f", first, second).build(store=store)
    try:
        assert engine.run(run_id="r1").status is RunStatus.CANCELLED
        control.resume(run_id="r1")
        resumed = engine.resume(run_id="r1")
    finally:
        engine.close()

    assert resumed.status is RunStatus.SUCCEEDED
    assert calls == ["first", "second"]
    assert resumed.state == {"first": True, "second": True}
