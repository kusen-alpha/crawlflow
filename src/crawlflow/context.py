"""Shared context passed to every stage of a run.

A context has two zones:

* ``state`` - JSON-serializable values that are persisted in the run snapshot
  and survive resumption, possibly in another process.
* ``runtime`` - live objects such as HTTP sessions, browser tabs or file
  handles. They are never persisted, so a stage rebuilds them lazily with
  :meth:`Context.acquire` after a resume.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Generic, Protocol, TypeVar

from .errors import CrawlflowError

S = TypeVar("S")
_EVENT_NAME = re.compile(r"^[A-Za-z0-9_.-]+$")


class RunServices(Protocol):
    """Engine-provided operations a stage can call through its context."""

    def checkpoint(self) -> None: ...

    def acquire(
        self,
        key: str,
        factory: Callable[[], Any],
        dispose: Callable[[Any], Any] | None = None,
    ) -> Any: ...

    def on_cleanup(self, fn: Callable[[], Any]) -> None: ...

    def wait(
        self, name: str, timeout: float | None = None, *, job: str | None = None
    ) -> Any: ...

    def emit(self, name: str, data: dict[str, Any]) -> None: ...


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
        try:
            return self.runtime[key]
        except KeyError:
            raise KeyError(f"runtime key {key!r} is missing at stage {self.stage!r}") from None

    def acquire(
        self,
        key: str,
        factory: Callable[[], Any],
        *,
        dispose: Callable[[Any], Any] | None = None,
    ) -> Any:
        """Return ``runtime[key]``, building it once with ``factory`` if absent.

        ``dispose`` is registered on the current execution scope and invoked
        when that scope closes (Run terminal state for thread scopes, child
        exit for process scopes).
        """
        if self.services is None:
            raise CrawlflowError(
                f"stage {self.stage!r} cannot acquire runtime resources without an engine"
            )
        if dispose is None:
            return self.services.acquire(key, factory)
        return self.services.acquire(key, factory, dispose)

    def on_cleanup(self, fn: Callable[[], Any]) -> None:
        """Register a cleanup callback for the current execution scope (LIFO)."""
        if self.services is None:
            raise CrawlflowError(
                f"stage {self.stage!r} cannot register cleanup without an engine"
            )
        if not callable(fn):
            raise TypeError("cleanup callback must be callable")
        self.services.on_cleanup(fn)

    def wait(self, name: str, *, timeout: float | None = None) -> Any:
        """Wait for a named external signal; suspends the Run without holding threads."""
        if not isinstance(name, str) or not name:
            raise ValueError("wait name must be a non-empty string")
        if timeout is not None and timeout <= 0:
            raise ValueError("wait timeout must be > 0 or None")
        if self.services is None:
            raise CrawlflowError(
                f"stage {self.stage!r} cannot wait for signals without an engine"
            )
        return self.services.wait(name, timeout, job=self.job)

    def emit(self, name: str, data: Mapping[str, Any] | None = None) -> None:
        """Append a custom event to this Run's timeline."""
        if not isinstance(name, str) or not _EVENT_NAME.match(name):
            raise ValueError(
                "event name must match [A-Za-z0-9_.-]+"
            )
        if data is not None and not isinstance(data, Mapping):
            raise TypeError("event data must be a mapping or None")
        if self.services is None:
            raise CrawlflowError(
                f"stage {self.stage!r} cannot emit events without an engine"
            )
        self.services.emit(name, dict(data or {}))

    def checkpoint(self) -> None:
        """Stop the stage cooperatively if the run was paused or cancelled."""
        if self.services is None:
            return
        self.services.checkpoint()
