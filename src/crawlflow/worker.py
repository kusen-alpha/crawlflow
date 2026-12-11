"""Helpers for polling retry commands from a StateStore and executing them."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from typing import Any

from .engine import Engine
from .errors import CommandError
from .state import Command, EventType, RunEvent, StateStore

logger = logging.getLogger("crawlflow.worker")


def claim_and_run(
    *,
    store: StateStore,
    worker_id: str,
    runner: Callable[[Command], None],
    clock: Callable[[], float] = time.time,
) -> Command | None:
    """Claim one pending command and hand it to ``runner``.

    While the runner works, the claim is renewed every ``command_lease / 3``
    seconds so long runs are not reclaimed by other workers; a crashed worker
    still loses its claim after the lease expires. The command is marked done
    with ``ok`` or ``failed: ...`` afterwards, and claim/completion are
    recorded in the run's event timeline.
    """
    command = store.claim_command(worker_id=worker_id)
    if command is None:
        return None
    store.append_event(
        event=RunEvent(
            run_id=command.run_id,
            seq=0,
            type=EventType.COMMAND_CLAIMED,
            at=clock(),
            stage=command.stage,
            data={"command_id": command.id, "worker_id": worker_id},
        )
    )
    lease = store.command_lease
    stop_renew = threading.Event()
    renewer: threading.Thread | None = None
    if lease is not None:
        renewer = threading.Thread(
            target=_renew_loop,
            args=(store, command.id, worker_id, max(lease / 3, 0.05), stop_renew),
            name=f"crawlflow-lease-{command.id[:8]}",
            daemon=True,
        )
        renewer.start()
    try:
        runner(command)
    except Exception as error:  # the command result records the failure
        result = f"failed: {type(error).__name__}: {error}"
        logger.warning("command %s failed: %s", command.id, result)
    else:
        result = "ok"
    finally:
        stop_renew.set()
        if renewer is not None:
            renewer.join(timeout=1.0)
    try:
        store.complete_command(
            command_id=command.id, result=result, worker_id=worker_id
        )
    except CommandError:
        logger.warning("command %s lease was lost before completion", command.id)
        return command
    store.append_event(
        event=RunEvent(
            run_id=command.run_id,
            seq=0,
            type=EventType.COMMAND_DONE,
            at=clock(),
            stage=command.stage,
            data={"command_id": command.id, "result": result},
        )
    )
    return command


def _renew_loop(
    store: StateStore,
    command_id: str,
    worker_id: str,
    interval: float,
    stop: threading.Event,
) -> None:
    while not stop.wait(interval):
        try:
            renewed = store.renew_command(command_id=command_id, worker_id=worker_id)
        except Exception:
            logger.exception("failed to renew command %s", command_id)
            return
        if not renewed:
            logger.warning("command %s lease was lost", command_id)
            return


def execute_pending_command(
    *, engine: Engine[Any], store: StateStore, worker_id: str
) -> Command | None:
    """Claim one command and resume the referenced run with ``engine``."""
    def runner(command: Command) -> None:
        engine.resume(run_id=command.run_id)

    return claim_and_run(store=store, worker_id=worker_id, runner=runner)


def run_worker(
    *,
    store: StateStore,
    worker_id: str,
    runner: Callable[[Command], None],
    interval: float = 1.0,
    once: bool = False,
    stop: threading.Event | None = None,
) -> None:
    """Poll the store for commands until stopped (or a single pass with ``once``)."""
    while stop is None or not stop.is_set():
        command = claim_and_run(store=store, worker_id=worker_id, runner=runner)
        if once:
            return
        if command is None:
            time.sleep(interval)
