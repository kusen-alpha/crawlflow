from __future__ import annotations

from typing import Any

import pytest
from helpers import chain

from crawlflow import (
    ConflictError,
    ControlError,
    ControlPlane,
    EventType,
    InMemoryStateStore,
    RunStatus,
    stage,
)


def seeded_run(store: InMemoryStateStore, *, state: dict[str, Any] | None = None) -> None:
    engine = chain("f", stage(name="only")(lambda ctx: None)).build(store=store)
    try:
        engine.create(run_id="r1", initial_state=state)
    finally:
        engine.close()


def test_inject_merges_any_keys_and_records_event() -> None:
    store = InMemoryStateStore()
    seeded_run(store, state={"a": 1})

    payload = ControlPlane(store=store).inject(run_id="r1", state={"a": 2, "b": 3})

    assert payload["state"] == {"a": 2, "b": 3}
    events = store.events(run_id="r1")
    injected = [event for event in events if event.type is EventType.STATE_INJECTED]
    assert len(injected) == 1
    assert injected[0].data["keys"] == ["a", "b"]


def test_inject_version_guard() -> None:
    store = InMemoryStateStore()
    seeded_run(store)
    control = ControlPlane(store=store)

    version = store.snapshot(run_id="r1").version
    control.inject(run_id="r1", state={"x": 1}, expected_version=version)

    with pytest.raises(ConflictError):
        control.inject(run_id="r1", state={"y": 1}, expected_version=version)


def test_inject_rejects_succeeded_run() -> None:
    store = InMemoryStateStore()

    @stage(name="only")
    def only(ctx: Any) -> None:
        ctx.state["done"] = True

    chain("f", only).build(store=store).run(run_id="r1")
    assert store.snapshot(run_id="r1").status is RunStatus.SUCCEEDED

    with pytest.raises(ConflictError):
        ControlPlane(store=store).inject(run_id="r1", state={"late": True})


def test_inject_rejects_empty_state() -> None:
    store = InMemoryStateStore()
    seeded_run(store)

    with pytest.raises(ControlError):
        ControlPlane(store=store).inject(run_id="r1", state={})


def test_inject_rejects_non_serializable_state() -> None:
    store = InMemoryStateStore()
    seeded_run(store)

    with pytest.raises(ControlError, match="not serializable"):
        ControlPlane(store=store).inject(run_id="r1", state={"bad": object()})


def test_inject_missing_run_is_not_found() -> None:
    store = InMemoryStateStore()
    with pytest.raises(ControlError):
        ControlPlane(store=store).inject(run_id="missing", state={"x": 1})
