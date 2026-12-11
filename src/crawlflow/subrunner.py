"""Protocol for the host object that creates and drives sub-runs."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any, Protocol


class SubRunner(Protocol):
    """Owns the cross-flow knowledge a parent stage needs to start children.

    A single engine only knows its own flow; starting a sub-run of another
    flow (and driving it to completion) needs the registry behind an ``App``.
    """

    def create_child(
        self,
        *,
        parent_run_id: str,
        flow: str,
        state: dict[str, Any],
        run_id: str | None,
    ) -> str: ...

    def execute(self, run_id: str) -> None:
        """Run a child to completion on the calling thread."""
        ...

    def wait(
        self,
        *,
        run_ids: Sequence[str],
        abort: Callable[[], bool],
        timeout: float | None = None,
    ) -> None:
        """Block until every child stops (or ``abort``/``timeout`` gives up)."""
        ...
