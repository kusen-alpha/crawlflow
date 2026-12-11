from __future__ import annotations

import threading
from typing import Any

from helpers import make_snapshot

from crawlflow import (
    Command,
    CommandError,
    CommandKind,
    ControlPlane,
    EventType,
    InMemoryStateStore,
    RunStatus,
)
from crawlflow.worker import claim_and_run, execute_pending_command, run_worker


def test_worker_resumes_failed_run(store: Any, failing_flow: Any) -> None:
    flow, state = failing_flow
    engine = flow.build(store=store)
    try:
        assert engine.run(run_id="r1").status is RunStatus.FAILED

        state["fail"] = False
        payload = ControlPlane(store=store).retry(run_id="r1", stage="parse")

        command = execute_pending_command(engine=engine, store=store, worker_id="w1")
    finally:
        engine.close()

    assert command is not None
    assert command.id == payload["id"]
    snapshot = store.snapshot(run_id="r1")
    assert snapshot.status is RunStatus.SUCCEEDED
    assert snapshot.state == {"collected": True, "parsed": True, "uploaded": True}

    done_events = [
        event
        for event in store.events(run_id="r1")
        if event.type is EventType.COMMAND_DONE
    ]
    assert done_events[-1].data["result"] == "ok"
    assert store.claim_command(worker_id="w2") is None


def test_worker_records_failure_result(store: Any, failing_flow: Any) -> None:
    flow, _ = failing_flow
    flow.build(store=store).run(run_id="r1")
    ControlPlane(store=store).retry(run_id="r1", stage="parse")

    def exploding_runner(command: Command) -> None:
        raise RuntimeError("worker boom")

    claim_and_run(store=store, worker_id="w1", runner=exploding_runner)

    done_events = [
        event
        for event in store.events(run_id="r1")
        if event.type is EventType.COMMAND_DONE
    ]
    assert done_events[-1].data["result"].startswith("failed: RuntimeError: worker boom")
    # the runner raised before resuming, so the run itself is untouched
    assert store.snapshot(run_id="r1").status is RunStatus.RUNNING
    assert store.claim_command(worker_id="w2") is None


def test_run_worker_once_processes_one_command(store: Any, failing_flow: Any) -> None:
    flow, _ = failing_flow
    flow.build(store=store).run(run_id="r1")
    ControlPlane(store=store).retry(run_id="r1", stage="parse")

    executed: list[str] = []

    def runner(command: Command) -> None:
        executed.append(command.id)

    run_worker(store=store, worker_id="w1", runner=runner, once=True)

    assert len(executed) == 1
    run_worker(store=store, worker_id="w1", runner=runner, once=True)
    assert len(executed) == 1


def test_run_worker_stops_when_event_is_set(store: Any, failing_flow: Any) -> None:
    flow, _ = failing_flow
    flow.build(store=store).run(run_id="r1")
    ControlPlane(store=store).retry(run_id="r1", stage="parse")

    stop = threading.Event()

    def runner(command: Command) -> None:
        stop.set()

    run_worker(store=store, worker_id="w1", runner=runner, interval=0.01, stop=stop)

    assert stop.is_set()


class _DelegatingStore:
    """Forwards every attribute to an inner store, so tests can override one."""

    def __init__(self, inner: InMemoryStateStore) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _queued_store() -> InMemoryStateStore:
    inner = InMemoryStateStore(command_lease=0.15)
    inner.create_run(snapshot=make_snapshot(run_id="r1"))
    inner.enqueue_command(run_id="r1", kind=CommandKind.START)
    return inner


def test_worker_drops_the_result_when_the_command_lease_was_lost() -> None:
    inner = _queued_store()
    lost = threading.Event()

    class _Store(_DelegatingStore):
        def renew_command(self, *, command_id: str, worker_id: str) -> bool:
            lost.set()
            return False

        def complete_command(
            self, *, command_id: str, result: str, worker_id: str
        ) -> None:
            raise CommandError(f"command {command_id!r} is not claimed by {worker_id!r}")

    store = _Store(inner)

    def runner(command: Command) -> None:
        assert lost.wait(timeout=20.0)

    command = claim_and_run(store=store, worker_id="w1", runner=runner)

    assert command is not None
    # the lease was lost, so no COMMAND_DONE may be recorded
    assert [event.type for event in inner.events(run_id="r1")] == [
        EventType.COMMAND_CLAIMED
    ]


def test_worker_survives_a_failing_lease_renewal() -> None:
    inner = _queued_store()
    failed = threading.Event()

    class _Store(_DelegatingStore):
        def renew_command(self, *, command_id: str, worker_id: str) -> bool:
            failed.set()
            raise RuntimeError("store unavailable")

    store = _Store(inner)

    def runner(command: Command) -> None:
        assert failed.wait(timeout=20.0)

    command = claim_and_run(store=store, worker_id="w1", runner=runner)

    assert command is not None
    assert [event.type for event in inner.events(run_id="r1")] == [
        EventType.COMMAND_CLAIMED,
        EventType.COMMAND_DONE,
    ]
