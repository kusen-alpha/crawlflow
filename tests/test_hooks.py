"""Event observation wrapper: delegation, listeners, isolation and strict mode."""

from __future__ import annotations

import logging
from typing import Any

import pytest
from helpers import make_snapshot

from crawlflow import CommandKind, EventType, RunEvent, RunStatus
from crawlflow.hooks import EventHooks


class FakeStore:
    """Records delegations so the wrapper can be checked without a real store."""

    command_lease = 7.5

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def _record(self, name: str, **kwargs: Any) -> tuple[str, str]:
        self.calls.append((name, kwargs))
        return ("ok", name)

    def create_run(self, *, snapshot: Any) -> Any:
        return self._record("create_run", snapshot=snapshot)

    def snapshot(self, *, run_id: str, include_state: bool = True) -> Any:
        return self._record("snapshot", run_id=run_id, include_state=include_state)

    def run_status(self, *, run_id: str) -> Any:
        return self._record("run_status", run_id=run_id)

    def check_state(self, *, state: dict[str, Any]) -> Any:
        return self._record("check_state", state=state)

    def save_snapshot(self, *, snapshot: Any, expected_version: int) -> Any:
        return self._record(
            "save_snapshot", snapshot=snapshot, expected_version=expected_version
        )

    def append_event(self, *, event: RunEvent) -> RunEvent:
        self.calls.append(("append_event", {"event": event}))
        return event

    def events(
        self,
        *,
        run_id: str,
        after_seq: int | None = None,
        limit: int | None = None,
        before_seq: int | None = None,
        tail: bool = False,
    ) -> Any:
        return self._record(
            "events",
            run_id=run_id,
            after_seq=after_seq,
            limit=limit,
            before_seq=before_seq,
            tail=tail,
        )

    def runs(self, *, status: RunStatus | None = None, limit: int = 50) -> Any:
        return self._record("runs", status=status, limit=limit)

    def query_runs(self, *, query: Any) -> Any:
        return self._record("query_runs", query=query)

    def count_runs(self, *, query: Any) -> Any:
        return self._record("count_runs", query=query)

    def run_counts(self, *, query: Any) -> Any:
        return self._record("run_counts", query=query)

    def last_event_position(self) -> Any:
        return self._record("last_event_position")

    def enqueue_command(
        self,
        *,
        run_id: str,
        stage: str | None = None,
        kind: CommandKind = CommandKind.START,
    ) -> Any:
        return self._record("enqueue_command", run_id=run_id, stage=stage, kind=kind)

    def claim_command(self, *, worker_id: str) -> Any:
        return self._record("claim_command", worker_id=worker_id)

    def renew_command(self, *, command_id: str, worker_id: str) -> Any:
        return self._record("renew_command", command_id=command_id, worker_id=worker_id)

    def complete_command(self, *, command_id: str, result: str, worker_id: str) -> Any:
        return self._record(
            "complete_command", command_id=command_id, result=result, worker_id=worker_id
        )

    def claim_run(self, *, run_id: str, owner: str, lease: float) -> Any:
        return self._record("claim_run", run_id=run_id, owner=owner, lease=lease)

    def renew_run(self, *, run_id: str, owner: str, lease: float) -> Any:
        return self._record("renew_run", run_id=run_id, owner=owner, lease=lease)

    def release_run(self, *, run_id: str, owner: str) -> Any:
        return self._record("release_run", run_id=run_id, owner=owner)

    def run_owner(self, *, run_id: str) -> Any:
        return self._record("run_owner", run_id=run_id)


def make_event(*, seq: int = 0) -> RunEvent:
    return RunEvent(
        run_id="r1",
        seq=seq,
        type=EventType.RUN_STARTED,
        at=1.0,
        stage=None,
        data={},
    )


def test_event_hooks_delegates_every_store_operation() -> None:
    store = FakeStore()
    hooks = EventHooks(store)
    snapshot = make_snapshot()

    assert hooks.store is store
    assert hooks.command_lease == 7.5
    assert hooks.create_run(snapshot=snapshot) == ("ok", "create_run")
    assert hooks.snapshot(run_id="r1") == ("ok", "snapshot")
    assert hooks.snapshot(run_id="r1", include_state=False) == ("ok", "snapshot")
    assert hooks.run_status(run_id="r1") == ("ok", "run_status")
    assert hooks.check_state(state={"n": 1}) is None
    assert hooks.save_snapshot(snapshot=snapshot, expected_version=2) == (
        "ok",
        "save_snapshot",
    )
    assert hooks.events(run_id="r1", after_seq=3, limit=4) == ("ok", "events")
    assert hooks.events(run_id="r1", before_seq=9, limit=4) == ("ok", "events")
    assert hooks.events(run_id="r1", tail=True, limit=4) == ("ok", "events")
    assert hooks.runs(status=RunStatus.FAILED, limit=5) == ("ok", "runs")
    assert hooks.query_runs(query="q") == ("ok", "query_runs")
    assert hooks.count_runs(query="q") == ("ok", "count_runs")
    assert hooks.run_counts(query="q") == ("ok", "run_counts")
    assert hooks.last_event_position() == ("ok", "last_event_position")
    assert hooks.enqueue_command(run_id="r1", stage="s", kind=CommandKind.RETRY) == (
        "ok",
        "enqueue_command",
    )
    assert hooks.claim_command(worker_id="w") == ("ok", "claim_command")
    assert hooks.renew_command(command_id="c", worker_id="w") == (
        "ok",
        "renew_command",
    )
    assert hooks.complete_command(command_id="c", result="done", worker_id="w") is None
    assert hooks.claim_run(run_id="r1", owner="o", lease=30.0) == ("ok", "claim_run")
    assert hooks.renew_run(run_id="r1", owner="o", lease=30.0) == ("ok", "renew_run")
    assert hooks.release_run(run_id="r1", owner="o") is None
    assert hooks.run_owner(run_id="r1") == ("ok", "run_owner")

    names = [name for name, _ in store.calls]
    assert names == [
        "create_run",
        "snapshot",
        "snapshot",
        "run_status",
        "check_state",
        "save_snapshot",
        "events",
        "events",
        "events",
        "runs",
        "query_runs",
        "count_runs",
        "run_counts",
        "last_event_position",
        "enqueue_command",
        "claim_command",
        "renew_command",
        "complete_command",
        "claim_run",
        "renew_run",
        "release_run",
        "run_owner",
    ]
    defaults = store.calls[1][1]
    assert defaults == {"run_id": "r1", "include_state": True}
    assert store.calls[7][1] == {
        "run_id": "r1",
        "after_seq": None,
        "limit": 4,
        "before_seq": 9,
        "tail": False,
    }
    assert store.calls[8][1] == {
        "run_id": "r1",
        "after_seq": None,
        "limit": 4,
        "before_seq": None,
        "tail": True,
    }
    assert store.calls[9][1] == {"status": RunStatus.FAILED, "limit": 5}
    assert store.calls[10][1] == {"query": "q"}
    assert store.calls[13][1] == {}


def test_listeners_receive_events_and_can_be_removed() -> None:
    store = FakeStore()
    seen: list[tuple[str, int]] = []

    def first(event: RunEvent) -> None:
        seen.append(("first", event.seq))

    def second(event: RunEvent) -> None:
        seen.append(("second", event.seq))

    hooks = EventHooks(store, on_event=first)
    hooks.add(second)

    event = make_event(seq=1)
    assert hooks.append_event(event=event) is event
    assert seen == [("first", 1), ("second", 1)]

    hooks.remove(second)
    hooks.remove(second)
    hooks.append_event(event=make_event(seq=2))
    assert seen == [("first", 1), ("second", 1), ("first", 2)]


def test_failing_listener_is_logged_and_isolated(caplog: pytest.LogCaptureFixture) -> None:
    seen: list[RunEvent] = []

    def broken(event: RunEvent) -> None:
        raise RuntimeError("listener failed")

    hooks = EventHooks(FakeStore(), on_event=broken)
    hooks.add(lambda event: seen.append(event))

    event = make_event()
    with caplog.at_level(logging.ERROR, logger="crawlflow.hooks"):
        assert hooks.append_event(event=event) is event

    assert seen == [event]
    assert "event listener failed for run_started" in caplog.text


def test_strict_listener_failure_is_reraised_after_every_listener() -> None:
    seen: list[RunEvent] = []

    def broken(event: RunEvent) -> None:
        raise RuntimeError("listener failed")

    hooks = EventHooks(FakeStore(), on_event=broken, strict=True)
    hooks.add(lambda event: seen.append(event))

    with pytest.raises(RuntimeError, match="listener failed"):
        hooks.append_event(event=make_event())
    assert seen == [make_event()]


def test_strict_mode_reraised_only_the_first_of_several_failures() -> None:
    called: list[str] = []

    def broken(name: str):
        def listener(event: RunEvent) -> None:
            called.append(name)
            raise RuntimeError(name)

        return listener

    hooks = EventHooks(FakeStore(), on_event=broken("first"), strict=True)
    hooks.add(broken("second"))

    with pytest.raises(RuntimeError, match="first"):
        hooks.append_event(event=make_event())
    assert called == ["first", "second"]


def test_strict_mode_without_failures_returns_the_stored_event() -> None:
    hooks = EventHooks(FakeStore(), strict=True)
    event = make_event()
    assert hooks.append_event(event=event) is event
