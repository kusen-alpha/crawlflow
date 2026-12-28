from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from typing import Any

from crawlflow import (
    Flow,
    Hooks,
    Job,
    RunSnapshot,
    RunStatus,
    Stage,
    StageSnapshot,
)
from crawlflow.stage import as_stage


def stage(
    *,
    name: str | None = None,
    policies: tuple[Any, ...] = (),
    hooks: Hooks[Any] | None = None,
) -> Callable[[Callable[[Any], Any]], Stage[Any]]:
    """Test-only one-job Stage decorator built on the public Stage/Job API."""

    def decorate(fn: Callable[[Any], Any]) -> Stage[Any]:
        resolved = name if name is not None else getattr(fn, "__name__", "")
        return Stage(
            name=resolved,
            jobs=(Job(fn, name=resolved),),
            policies=policies,
            hooks=hooks,
        )

    return decorate


def link(*stages: Any) -> Any:
    """Wire stages into a linear chain via ``next_stages`` and return the entry."""
    normalized = [as_stage(item) for item in stages]
    if not normalized:
        raise ValueError("link requires at least one stage")
    for current, successor in zip(normalized, normalized[1:], strict=False):
        current.next_stages = (successor,)
    return normalized[0]


def chain(name: str, *stages: Any) -> Flow[Any]:
    """Build a linear flow: stages execute in chain order."""
    return Flow(name=name, entry=link(*stages))


def make_snapshot(
    *,
    run_id: str = "r1",
    status: RunStatus = RunStatus.RUNNING,
    stages: Sequence[str] = ("collect", "parse"),
    state: dict[str, Any] | None = None,
) -> RunSnapshot:
    return RunSnapshot(
        run_id=run_id,
        flow_name="demo",
        status=status,
        version=0,
        created_at=1.0,
        updated_at=1.0,
        stages={name: StageSnapshot(name=name) for name in stages},
        state={"n": 1} if state is None else state,
    )


def wait_until(predicate: Callable[[], bool], timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False
