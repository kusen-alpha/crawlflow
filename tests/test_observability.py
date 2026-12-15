from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

import pytest

from crawlflow import (
    Context,
    CrawlflowError,
    EventType,
    Flow,
    InMemoryStateStore,
    Job,
    Stage,
)
from crawlflow.hooks import EventHooks
from crawlflow.log_context import (
    LogContextFilter,
    current_log_context,
    install_log_context_filter,
    log_context,
)


def test_context_validation_without_services() -> None:
    ctx: Context[dict[str, Any]] = Context(
        run_id="r1", stage="s", attempt=1, state={}
    )
    with pytest.raises(CrawlflowError, match="cleanup"):
        ctx.on_cleanup(lambda: None)
    with pytest.raises(CrawlflowError, match="wait"):
        ctx.wait("approve")
    with pytest.raises(CrawlflowError, match="emit"):
        ctx.emit("evt")
    with pytest.raises(CrawlflowError, match="acquire"):
        ctx.acquire("k", object)
    ctx.checkpoint()


class _RecordingServices:
    def __init__(self) -> None:
        self.acquired: list[tuple[str, Any, Any]] = []
        self.cleanups: list[Any] = []
        self.waits: list[tuple[str, float | None, str | None]] = []
        self.emits: list[tuple[str, dict[str, Any]]] = []

    def checkpoint(self) -> None:
        pass

    def acquire(self, key: str, factory: Any, dispose: Any = None) -> Any:
        value = factory()
        self.acquired.append((key, value, dispose))
        return value

    def on_cleanup(self, fn: Any) -> None:
        self.cleanups.append(fn)

    def wait(
        self, name: str, timeout: float | None = None, *, job: str | None = None
    ) -> Any:
        self.waits.append((name, timeout, job))
        return {"name": name}

    def emit(self, name: str, data: dict[str, Any]) -> None:
        self.emits.append((name, data))


def test_context_validation_with_services() -> None:
    services = _RecordingServices()
    ctx: Context[dict[str, Any]] = Context(
        run_id="r1",
        stage="s",
        attempt=1,
        state={},
        services=services,
        job="j",
    )
    with pytest.raises(TypeError, match="callable"):
        ctx.on_cleanup("nope")  # type: ignore[arg-type]
    ctx.on_cleanup(lambda: None)
    assert len(services.cleanups) == 1
    with pytest.raises(ValueError, match="wait name"):
        ctx.wait("")
    with pytest.raises(ValueError, match="timeout"):
        ctx.wait("approve", timeout=0)
    assert ctx.wait("approve", timeout=None) == {"name": "approve"}
    assert services.waits[-1] == ("approve", None, "j")
    with pytest.raises(ValueError, match="event name"):
        ctx.emit("bad name!")
    with pytest.raises(TypeError, match="mapping"):
        ctx.emit("ok", ["not", "mapping"])  # type: ignore[arg-type]
    ctx.emit("invoice.uploaded", {"n": 1})
    assert services.emits == [("invoice.uploaded", {"n": 1})]
    ctx.emit("empty")
    assert services.emits[-1] == ("empty", {})
    marker = object()
    assert ctx.acquire("res", lambda: marker) is marker
    assert ctx.acquire("res2", lambda: marker, dispose=lambda _v: None) is marker
    assert services.acquired[-1][2] is not None
    data: Mapping[str, Any] = {"x": 1}
    ctx.emit("mapped", data)


def test_custom_event_and_subscription() -> None:
    seen: list[tuple[str, dict[str, Any]]] = []

    def body(ctx: Any) -> None:
        ctx.emit("invoice.uploaded", {"n": 1})

    flow = Flow(name="c", entry=Stage(name="s", jobs=(Job(body,),)))
    store = InMemoryStateStore()
    hooks = EventHooks(store)
    listener = lambda e: seen.append((e.data["name"], e.data["payload"]))  # noqa: E731
    hooks.subscribe("invoice.uploaded", listener)
    engine = flow.build(store=hooks)
    engine.run(run_id="r1")
    events = store.events(run_id="r1")
    custom = [e for e in events if e.type is EventType.CUSTOM]
    assert len(custom) == 1
    assert custom[0].data == {"name": "invoice.uploaded", "payload": {"n": 1}}
    assert seen == [("invoice.uploaded", {"n": 1})]
    hooks.unsubscribe("invoice.uploaded", listener)
    hooks.unsubscribe("invoice.uploaded", listener)
    hooks.unsubscribe("missing", listener)


def test_custom_event_serialization_error() -> None:
    def body(ctx: Any) -> None:
        ctx.emit("bad.event", {"obj": object()})

    flow = Flow(name="c", entry=Stage(name="s", jobs=(Job(body,),)))
    store = InMemoryStateStore()
    snap = flow.build(store=store).run(run_id="r1")
    assert snap.status.value == "failed"
    assert "StateSerializationError" in (snap.error or "")
    assert not any(e.type is EventType.CUSTOM for e in store.events(run_id="r1"))


def test_event_hooks_validation_and_builtin_subscription() -> None:
    store = InMemoryStateStore()
    hooks = EventHooks(store)
    with pytest.raises(ValueError, match="non-empty"):
        hooks.subscribe("", lambda e: None)
    with pytest.raises(TypeError, match="callable"):
        hooks.subscribe("evt", "not-callable")  # type: ignore[arg-type]
    seen: list[EventType] = []
    listener = lambda e: seen.append(e.type)  # noqa: E731
    hooks.subscribe("job_finished", listener)
    hooks.subscribe("job_finished", listener)
    # custom event without a string name falls back to the event type name
    unknown_seen: list[EventType] = []
    hooks.subscribe("custom", lambda e: unknown_seen.append(e.type))
    flow = Flow(
        name="c",
        entry=Stage(name="s", jobs=(Job(lambda ctx: None, name="j"),)),
    )
    flow.build(store=hooks).run(run_id="r1")
    assert seen.count(EventType.JOB_FINISHED) == 2
    hooks.unsubscribe("job_finished", listener)
    remaining = hooks._named.get("job_finished")
    assert remaining is not None and len(remaining) == 1
    hooks.unsubscribe("job_finished", listener)
    assert "job_finished" not in hooks._named
    hooks.append_event(
        event=__import__("crawlflow").RunEvent(
            run_id="r1", seq=0, type=EventType.CUSTOM, at=1.0, data={"name": 123}
        )
    )
    assert EventType.CUSTOM in unknown_seen


def test_log_context_propagates_into_thread_and_job() -> None:
    seen: list[dict[str, Any]] = []

    def body(ctx: Any) -> None:
        seen.append(current_log_context())

    flow = Flow(name="c", entry=Stage(name="s", jobs=(Job(body, name="j"),)))
    engine = flow.build(store=InMemoryStateStore())
    engine.run(run_id="r1")
    assert seen == [{"run_id": "r1", "stage": "s", "job": "j", "attempt": 1}]

    record = logging.LogRecord("x", logging.INFO, __file__, 1, "msg", (), None)
    with log_context(run_id="r9", stage="st", job="jb", attempt=2):
        assert current_log_context() == {
            "run_id": "r9",
            "stage": "st",
            "job": "jb",
            "attempt": 2,
        }
        LogContextFilter().filter(record)
        with log_context(job=None):
            assert "job" not in current_log_context()
    assert record.crawlflow_run_id == "r9"
    assert record.crawlflow_stage == "st"
    assert record.crawlflow_job == "jb"
    assert record.crawlflow_attempt == 2
    assert current_log_context() == {}


def test_install_log_context_filter_idempotent() -> None:
    logger = logging.getLogger("crawlflow.test.logctx")
    logger.propagate = False
    handler_one = logging.NullHandler()
    handler_two = logging.NullHandler()
    logger.handlers = [handler_one, handler_two]
    try:
        first = install_log_context_filter(logger)
        install_log_context_filter(logger)
        assert len(handler_one.filters) == 1
        assert len(handler_two.filters) == 1
        assert isinstance(handler_one.filters[0], LogContextFilter)
        assert first.filter(logging.LogRecord("x", 1, __file__, 1, "m", (), None))
        root = logging.getLogger()
        before = [list(handler.filters) for handler in root.handlers]
        install_log_context_filter()
        for handler, original in zip(root.handlers, before, strict=True):
            added = [f for f in handler.filters if isinstance(f, LogContextFilter)]
            assert len(added) <= 1
            handler.filters = original
    finally:
        logger.handlers = []
