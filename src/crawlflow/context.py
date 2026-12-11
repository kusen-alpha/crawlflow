"""Shared context passed to every stage of a run.

A context has two zones:

* ``state`` - JSON-serializable values that are persisted in the run snapshot
  and survive resumption, possibly in another process.
* ``runtime`` - live objects such as HTTP sessions, browser tabs or file
  handles. They are never persisted, so a stage rebuilds them lazily with
  :meth:`Context.acquire` after a resume.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Generic, Protocol, TypeVar

from .errors import CrawlflowError
from .state import RunSummary

S = TypeVar("S")


class RunServices(Protocol):
    """Engine-provided operations a stage can call through its context."""

    def checkpoint(self) -> None: ...

    def acquire(self, key: str, factory: Callable[[], Any]) -> Any: ...

    def spawn(
        self,
        *,
        flow: str,
        state: dict[str, Any] | None = None,
        run_id: str | None = None,
    ) -> str: ...

    def join(
        self, run_ids: Sequence[str], *, timeout: float | None = None
    ) -> list[RunSummary]: ...


@dataclass
class Context(Generic[S]):
    run_id: str
    stage: str
    attempt: int
    state: S
    runtime: dict[str, Any] = field(default_factory=dict)
    services: RunServices | None = field(default=None, repr=False)
    #: Name of the job being invoked. ``None`` for stage-level hooks.
    job: str | None = None
    #: This job's attempt number, starting at 1. ``0`` for stage-level hooks.
    job_attempt: int = 0

    def require_state(self, *, key: str) -> Any:
        """Return ``state[key]`` or raise ``KeyError`` with a clear message."""
        try:
            return self.state[key]  # type: ignore[index]
        except KeyError:
            raise KeyError(f"state key {key!r} is missing at stage {self.stage!r}") from None

    def require_runtime(self, *, key: str) -> Any:
        """Return ``runtime[key]`` or raise ``KeyError`` with a clear message."""
        try:
            return self.runtime[key]
        except KeyError:
            raise KeyError(f"runtime key {key!r} is missing at stage {self.stage!r}") from None

    def acquire(self, key: str, factory: Callable[[], Any]) -> Any:
        """Return ``runtime[key]``, building it once with ``factory`` if absent.

        Safe under concurrency: parallel stages of one run share the object and
        the factory runs at most once. This is how resource stages rebuild a
        session or browser after a resume, without replaying anything.
        """
        if self.services is None:
            raise CrawlflowError(
                f"stage {self.stage!r} cannot acquire runtime resources without an engine"
            )
        return self.services.acquire(key, factory)

    def checkpoint(self) -> None:
        """Stop the stage cooperatively if the run was paused or cancelled.

        Raises :class:`RunInterrupted`; the engine returns the stage to
        ``pending`` so it runs again after a resume.
        """
        if self.services is None:
            return
        self.services.checkpoint()

    def spawn(
        self,
        *,
        flow: str,
        state: dict[str, Any] | None = None,
        run_id: str | None = None,
    ) -> str:
        """Start a sub-run of another flow and return its run id (non-blocking)."""
        if self.services is None:
            raise CrawlflowError(
                f"stage {self.stage!r} cannot spawn sub-runs without an engine"
            )
        return self.services.spawn(flow=flow, state=state, run_id=run_id)

    def join(
        self, run_ids: Sequence[str], *, timeout: float | None = None
    ) -> list[RunSummary]:
        """Block until every sub-run stops and return one summary per run.

        Failures are data, not exceptions: inspect ``summary.status`` and
        ``summary.error`` and decide whether to raise or to aggregate partial
        results. Raises ``RunInterrupted`` only when *this* run was paused or
        cancelled while waiting; raises ``SubRunError`` when ``timeout`` expires
        first or when the executor has no spare worker left to run the children.
        """
        if self.services is None:
            raise CrawlflowError(
                f"stage {self.stage!r} cannot join sub-runs without an engine"
            )
        return self.services.join(run_ids, timeout=timeout)
