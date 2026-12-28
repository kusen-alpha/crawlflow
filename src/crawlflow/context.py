"""Shared context passed to every stage of a run.

A context has two zones:

* ``state`` - JSON-serializable values that are persisted in the run snapshot
  and survive resumption, possibly in another process.
* ``runtime`` - live objects such as HTTP sessions, browser tabs or file
  handles. They are never persisted, so a stage rebuilds them lazily with
  :meth:`Context.acquire` (or :meth:`Context.resolve` for a serializable
  :class:`ResourceRef` handle) after a resume.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Generic, Protocol, TypeVar

from .errors import CrawlflowError
from .resources import SCOPE_NAMES, ResourceRef, ScopeName, coerce_ref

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

    def acquire_scoped(
        self,
        scope: str,
        key: str,
        factory: Callable[[], Any],
        dispose: Callable[[Any], Any] | None,
    ) -> Any: ...

    def resolve(
        self,
        ref: ResourceRef,
        *,
        scope: str = "run",
        lease: float | None = None,
    ) -> Any: ...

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
        scope: ScopeName = "run",
    ) -> Any:
        """Return the scoped resource for ``key``, building it once if absent.

        ``scope="run"`` keeps it for the whole run (``runtime[key]``),
        ``"task"`` disposes it when the current job attempt ends, and
        ``"app"`` shares it across runs until ``App.close()``. ``dispose``
        runs when that scope closes, in LIFO order.
        """
        _validate_scope(scope)
        if self.services is None:
            raise CrawlflowError(
                f"stage {self.stage!r} cannot acquire runtime resources without an engine"
            )
        if scope == "run":
            if dispose is None:
                return self.services.acquire(key, factory)
            return self.services.acquire(key, factory, dispose)
        return self.services.acquire_scoped(scope, key, factory, dispose)

    def resolve(
        self,
        ref: ResourceRef | Mapping[str, Any],
        *,
        scope: ScopeName = "run",
        lease: float | None = None,
    ) -> Any:
        """Resolve a serializable :class:`ResourceRef` in the chosen scope.

        The resolver rebuilds the live object, verifies its identity when a
        verifier is registered, caches it in the scope, and optionally claims
        a durable resource lease that is renewed while the scope is open.
        """
        _validate_scope(scope)
        if self.services is None:
            raise CrawlflowError(
                f"stage {self.stage!r} cannot resolve resources without an engine"
            )
        return self.services.resolve(coerce_ref(ref), scope=scope, lease=lease)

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


def _validate_scope(scope: str) -> None:
    if scope not in SCOPE_NAMES:
        raise ValueError(
            f"unknown resource scope {scope!r}; expected one of {', '.join(SCOPE_NAMES)}"
        )
