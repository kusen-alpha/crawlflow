from __future__ import annotations

from typing import Any

import pytest
from helpers import chain

from crawlflow import Flow, InMemoryStateStore, RetryPolicy, SQLiteStateStore, stage


@pytest.fixture(params=["memory", "sqlite"])
def store(request: pytest.FixtureRequest, tmp_path: Any) -> Any:
    if request.param == "memory":
        return InMemoryStateStore()
    return SQLiteStateStore(str(tmp_path / "runs.db"))


@pytest.fixture
def failing_flow() -> Any:
    """A three-stage flow whose ``parse`` stage fails until ``state['fail']`` is cleared."""
    state: dict[str, bool] = {"fail": True}

    @stage(name="collect")
    def collect(ctx: Any) -> None:
        ctx.state["collected"] = True

    @stage(name="parse", retry=RetryPolicy(max_attempts=1))
    def parse(ctx: Any) -> None:
        if state["fail"]:
            raise RuntimeError("boom")
        ctx.state["parsed"] = True

    @stage(name="upload")
    def upload(ctx: Any) -> None:
        ctx.state["uploaded"] = True

    flow: Flow[dict[str, Any]] = chain("demo", collect, parse, upload)
    return flow, state
