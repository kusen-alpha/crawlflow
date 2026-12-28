"""Shared thread pool and per-run stop notifications.

Every engine in an ``App`` submits its work here, so stages from different
flows compete for the same bounded worker pool.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any

from .coordinator import Coordinator
from .process_backend import ProcessPool, ProcessRequest, ProcessResult

_POLL = 0.05


class Executor:
    """A fixed-size pool plus run-stop events."""

    def __init__(
        self,
        *,
        max_workers: int = 8,
        coordinator: Coordinator | None = None,
        process_workers: int = 1,
        max_tasks_per_child: int | None = None,
        cancel_grace: float = 5.0,
    ) -> None:
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        self._max_workers = max_workers
        self._pool = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="crawlflow"
        )
        self.coordinator = coordinator if coordinator is not None else Coordinator()
        self._max_tasks_per_child = max_tasks_per_child
        self._cancel_grace = cancel_grace
        self._process_pool = ProcessPool(
            max_workers=process_workers,
            max_tasks_per_child=max_tasks_per_child,
            cancel_grace=cancel_grace,
        )
        self._stops: dict[str, threading.Event] = {}
        self._lock = threading.Lock()

    @property
    def max_workers(self) -> int:
        return self._max_workers

    @property
    def max_tasks_per_child(self) -> int | None:
        return self._max_tasks_per_child

    @property
    def cancel_grace(self) -> float:
        return self._cancel_grace

    def new_process_pool(self, max_workers: int) -> ProcessPool:
        """Create a group-owned process pool with this executor's settings."""
        return ProcessPool(
            max_workers=max_workers,
            max_tasks_per_child=self._max_tasks_per_child,
            cancel_grace=self._cancel_grace,
        )

    def submit(self, fn: Callable[[], None]) -> Future[None]:
        return self._pool.submit(fn)

    def run_process(
        self,
        request: ProcessRequest,
        *,
        timeout: float | None,
        status: Callable[[], Any] | None = None,
    ) -> ProcessResult:
        return self._process_pool.run(request, timeout=timeout, status=status)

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
        self._process_pool.shutdown(wait=wait)
