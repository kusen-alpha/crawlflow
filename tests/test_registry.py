from __future__ import annotations

from typing import Any

import pytest
from helpers import chain

from crawlflow import Executor, Flow, FlowConfigError, InMemoryStateStore, stage
from crawlflow.registry import FlowRegistry


def make_flow(name: str, tag: str) -> Flow[dict[str, Any]]:
    @stage(name="only")
    def only(ctx: Any) -> None:
        ctx.state["flow"] = tag

    return chain(name, only)


def test_registry_dispatches_by_flow_name() -> None:
    registry = FlowRegistry(store=InMemoryStateStore())
    registry.add(make_flow("alpha", "alpha"))
    registry.add(make_flow("beta", "beta"))

    assert registry.flows() == ["alpha", "beta"]

    snapshot = registry.run(flow="beta", run_id="r1")
    assert snapshot.flow_name == "beta"
    assert snapshot.state == {"flow": "beta"}

    assert registry.engine("beta") is registry.engine("beta")
    registry.close()


def test_registry_rejects_duplicates_and_unknown_flows() -> None:
    registry = FlowRegistry(store=InMemoryStateStore())
    registry.add(make_flow("alpha", "alpha"))

    with pytest.raises(FlowConfigError):
        registry.add(make_flow("alpha", "other"))
    with pytest.raises(FlowConfigError):
        registry.engine("missing")
    with pytest.raises(FlowConfigError):
        registry.run(flow="missing", run_id="r1")

    registry.close()


def test_registry_exposes_the_store_it_wraps() -> None:
    store = InMemoryStateStore()
    registry = FlowRegistry(store=store)

    assert registry.store is store
    # a lazily created executor is reused across engines
    assert registry.executor is registry.executor

    registry.close()


def test_registry_close_leaves_a_borrowed_executor_usable() -> None:
    executor = Executor(max_workers=2)
    registry = FlowRegistry(store=InMemoryStateStore(), executor=executor)
    registry.add(make_flow("alpha", "alpha"))

    assert registry.engine("alpha").executor is executor
    registry.close()

    # the caller still owns the pool, so closing the registry must not stop it
    executor.submit(lambda: None).result(timeout=20.0)
    executor.shutdown(wait=True)