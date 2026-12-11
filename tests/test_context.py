from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any, TypedDict

import pytest

from crawlflow import Context, CrawlflowError, RunStatus, RunSummary


class DemoState(TypedDict, total=False):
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
        self.spawned: list[dict[str, Any]] = []
        self.joined: list[tuple[list[str], float | None]] = []

    def checkpoint(self) -> None:
        self.checkpoints += 1

    def acquire(self, key: str, factory: Callable[[], Any]) -> Any:
        self.acquired.append(key)
        return factory()

    def spawn(
        self,
        *,
        flow: str,
        state: dict[str, Any] | None = None,
        run_id: str | None = None,
    ) -> str:
        self.spawned.append({"flow": flow, "state": state, "run_id": run_id})
        return run_id if run_id is not None else "generated-child"

    def join(
        self, run_ids: Sequence[str], *, timeout: float | None = None
    ) -> list[RunSummary]:
        self.joined.append((list(run_ids), timeout))
        return [
            RunSummary(
                run_id=run_id,
                flow_name="child",
                status=RunStatus.SUCCEEDED,
                created_at=0.0,
                updated_at=0.0,
                error=None,
            )
            for run_id in run_ids
        ]


def test_context_without_services_refuses_engine_only_operations() -> None:
    ctx: Context[dict[str, Any]] = Context(
        run_id="r1", stage="collect", attempt=1, state={}
    )

    with pytest.raises(CrawlflowError, match="cannot acquire runtime resources"):
        ctx.acquire("session", object)
    with pytest.raises(CrawlflowError, match="cannot spawn sub-runs"):
        ctx.spawn(flow="child")
    with pytest.raises(CrawlflowError, match="cannot join sub-runs"):
        ctx.join(["c1"])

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

    assert ctx.spawn(flow="child", state={"i": 1}) == "generated-child"
    assert ctx.spawn(flow="child", state={"i": 2}, run_id="c2") == "c2"
    assert services.spawned == [
        {"flow": "child", "state": {"i": 1}, "run_id": None},
        {"flow": "child", "state": {"i": 2}, "run_id": "c2"},
    ]

    summaries = ctx.join(["c1", "c2"], timeout=1.5)
    assert [summary.run_id for summary in summaries] == ["c1", "c2"]
    assert services.joined == [(["c1", "c2"], 1.5)]
