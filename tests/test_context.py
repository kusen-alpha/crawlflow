from __future__ import annotations

from collections.abc import Callable
from typing import Any, TypedDict

import pytest

from crawlflow import Context, CrawlflowError


class DemoState(TypedDict):
    cookies: str
    count: int


def test_typed_state_supports_item_access() -> None:
    ctx: Context[DemoState] = Context(
        run_id="r1", stage="collect", attempt=1, state=DemoState()
    )
    ctx.state["cookies"] = "abc"
    ctx.state["count"] = 2

    assert ctx.state["cookies"] == "abc"
    assert ctx.state["count"] == 2


def test_require_state_raises_helpful_keyerror() -> None:
    ctx: Context[dict[str, object]] = Context(
        run_id="r1", stage="parse", attempt=1, state={}
    )
    with pytest.raises(KeyError) as info:
        ctx.require_state(key="missing")

    assert "missing" in str(info.value)
    assert "parse" in str(info.value)


def test_require_runtime_raises_helpful_keyerror() -> None:
    ctx: Context[dict[str, object]] = Context(
        run_id="r1", stage="upload", attempt=1, state={}, runtime={"client": object()}
    )
    assert ctx.require_runtime(key="client") is not None

    with pytest.raises(KeyError) as info:
        ctx.require_runtime(key="session")

    assert "session" in str(info.value)


class _RecordingServices:
    """Minimal ``RunServices`` double that records what the context delegates."""

    def __init__(self) -> None:
        self.checkpoints = 0
        self.acquired: list[str] = []
        self.emitted: list[tuple[str, dict[str, Any]]] = []
        self.waits: list[tuple[str, float | None, str | None]] = []

    def checkpoint(self) -> None:
        self.checkpoints += 1

    def acquire(
        self,
        key: str,
        factory: Callable[[], Any],
        dispose: Callable[[Any], Any] | None = None,
    ) -> Any:
        self.acquired.append(key)
        return factory()

    def on_cleanup(self, fn: Callable[[], Any]) -> None:
        pass

    def emit(self, name: str, data: dict[str, Any]) -> None:
        self.emitted.append((name, data))

    def wait(
        self, name: str, timeout: float | None = None, *, job: str | None = None
    ) -> Any:
        self.waits.append((name, timeout, job))
        return None


def test_context_without_services_refuses_engine_only_operations() -> None:
    ctx: Context[dict[str, Any]] = Context(
        run_id="r1", stage="collect", attempt=1, state={}
    )

    with pytest.raises(CrawlflowError, match="cannot acquire runtime resources"):
        ctx.acquire("session", object)
    with pytest.raises(CrawlflowError, match="cannot wait for signals"):
        ctx.wait("approve")
    with pytest.raises(CrawlflowError, match="cannot emit events"):
        ctx.emit("done", {"n": 1})
    with pytest.raises(CrawlflowError, match="cannot register cleanup"):
        ctx.on_cleanup(lambda: None)

    # a checkpoint without an engine has nothing to observe, so it is a no-op
    assert ctx.checkpoint() is None


def test_context_delegates_to_the_engine_services() -> None:
    services = _RecordingServices()
    ctx: Context[dict[str, Any]] = Context(
        run_id="r1", stage="collect", attempt=1, state={}, services=services
    )

    sentinel = object()
    assert ctx.acquire("session", lambda: sentinel) is sentinel
    assert services.acquired == ["session"]

    ctx.checkpoint()
    assert services.checkpoints == 1

    ctx.emit("progress", {"n": 1})
    assert services.emitted == [("progress", {"n": 1})]

    ctx.job = "work"
    ctx.wait("approve", timeout=2.5)
    assert services.waits == [("approve", 2.5, "work")]
