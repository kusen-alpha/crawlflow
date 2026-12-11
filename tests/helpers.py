from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from typing import Any

from crawlflow import Flow, RunSnapshot, RunStatus, StageSnapshot
from crawlflow.stage import as_stage


def chain(name: str, *stages: Any) -> Flow[Any]:
    """Wire stages into a linear flow: each stage points at the next one."""
    items = [as_stage(item) for item in stages]
    for current, following in zip(items, items[1:], strict=False):
        current.next_stages = (following.name,)
    return Flow(name=name, entry=(items[0].name,), stages=items)


def flow(name: str, *stages: Any) -> Flow[Any]:
    """Build a flow with explicit edges; stages without predecessors are entry."""
    items = [as_stage(item) for item in stages]
    roots = tuple(
        stage.name
        for stage in items
        if not any(stage.name in other.next_stages for other in items)
    )
    return Flow(name=name, entry=roots, stages=items)


def make_snapshot(
    *,
    run_id: str = "r1",
    status: RunStatus = RunStatus.RUNNING,
    stages: Sequence[str] = ("collect", "parse"),
    state: dict[str, Any] | None = None,
    parent_run_id: str | None = None,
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
        parent_run_id=parent_run_id,
    )


def wait_until(predicate: Callable[[], bool], timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False
