"""Shared thread pool and per-run stop notifications.

Every engine in an ``App`` submits its work here, so DAG branches, sub-runs
and different flows compete for the same bounded worker pool.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor

from .coordinator import Coordinator

_POLL = 0.05


class Executor:
    """A fixed-size pool plus run-stop events.

    The pool size is a hard bound. A parent stage blocked in ``ctx.join`` holds
    one worker while its sub-runs queue for the rest. The engine therefore
    refuses a join when every other worker is already waiting in one, and
    ``ctx.join(timeout=...)`` bounds the wait. Keep simultaneous joins below
    ``max_workers``; there is no automatic pool growth.
    """

    def __init__(
        self, *, max_workers: int = 8, coordinator: Coordinator | None = None
    ) -> None:
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        self._max_workers = max_workers
        self._pool = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="crawlflow"
        )
        self.coordinator = coordinator if coordinator is not None else Coordinator()
        self._stops: dict[str, threading.Event] = {}
        self._lock = threading.Lock()
        self._join_lock = threading.Lock()
        self._join_waiters = 0

    @property
    def max_workers(self) -> int:
        return self._max_workers

    def begin_join(self) -> bool:
        """Reserve a join slot; refuse when no worker would be left to run children."""
        with self._join_lock:
            if self._join_waiters >= self._max_workers - 1:
                return False
            self._join_waiters += 1
            return True

    def end_join(self) -> None:
        with self._join_lock:
            self._join_waiters = max(0, self._join_waiters - 1)

    def submit(self, fn: Callable[[], None]) -> Future[None]:
        return self._pool.submit(fn)

    def reset(self, run_id: str) -> None:
        """Arm a fresh stop event, so an earlier completion is not misread."""
        with self._lock:
            self._stops[run_id] = threading.Event()

    def notify_stopped(self, run_id: str) -> None:
        with self._lock:
            event = self._stops.setdefault(run_id, threading.Event())
        event.set()

    def forget(self, run_id: str) -> None:
        with self._lock:
            self._stops.pop(run_id, None)

    def wait_stopped(
        self,
        run_id: str,
        poll: Callable[[], bool],
        *,
        timeout: float | None = None,
        abort: Callable[[], bool] | None = None,
    ) -> bool:
        """Block until ``poll`` is true; ``False`` on timeout or ``abort``.

        ``poll`` re-reads authoritative state (the store), so a stop signalled
        by another process is still noticed within one poll interval.
        """
        with self._lock:
            event = self._stops.setdefault(run_id, threading.Event())
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if poll():
                return True
            if abort is not None and abort():
                return False
            if deadline is not None and time.monotonic() >= deadline:
                return False
            if event.wait(_POLL):
                event.clear()

    def shutdown(self, *, wait: bool = True) -> None:
        self._pool.shutdown(wait=wait)
