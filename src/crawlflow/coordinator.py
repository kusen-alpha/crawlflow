"""In-process coordination policies: rate limits, concurrency caps and mutual exclusion.

The coordinator is deliberately process-local. Two processes each get their own
limits, so a multi-process deployment still needs host-side coordination (for
example Redis locks) for cross-process guarantees.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

_MAX_POLL = 0.2


@dataclass(frozen=True)
class Policy:
    """One coordination rule attached to a unit of execution.

    ``key`` is a template resolved against the run context: ``{run_id}``,
    ``{stage}``, ``{flow}`` and any ``state`` key are available.
    """

    key: str
    min_interval: float | None = None
    max_concurrency: int | None = None
    exclusive: bool = False

    def __post_init__(self) -> None:
        if self.min_interval is not None and self.min_interval < 0:
            raise ValueError("min_interval must be >= 0")
        if self.max_concurrency is not None and self.max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")

    def resolve(self, values: dict[str, Any]) -> str:
        try:
            return self.key.format(**values)
        except KeyError as error:
            raise KeyError(
                f"coordination key {self.key!r} references unknown value {error.args[0]!r}"
            ) from None

    @property
    def capacity(self) -> int | None:
        if self.exclusive:
            return 1
        return self.max_concurrency


class Permit:
    """Handle returned by :meth:`Coordinator.acquire`; releases on exit."""

    def __init__(self, coordinator: Coordinator, key: str) -> None:
        self._coordinator = coordinator
        self._key = key
        self._released = False

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        self._coordinator._release(self._key)

    def __enter__(self) -> Permit:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.release()


class _KeyState:
    def __init__(self) -> None:
        self.condition = threading.Condition()
        self.holders = 0
        self.last_acquired: float | None = None


class Coordinator:
    """Blocks callers until their policy allows them to proceed."""

    def __init__(self, *, clock: Callable[[], float] | None = None) -> None:
        self._clock = clock if clock is not None else time.monotonic
        self._keys: dict[str, _KeyState] = {}
        self._lock = threading.Lock()

    def acquire(
        self,
        policy: Policy,
        *,
        key: str,
        abort: Callable[[], bool] | None = None,
    ) -> Permit | None:
        """Wait until ``policy`` allows entry; returns ``None`` when ``abort`` fires.

        ``abort`` is polled while waiting so a paused or cancelled run stops
        blocking on a permit instead of hanging until the policy frees up.
        """
        state = self._state(key)
        capacity = policy.capacity
        with state.condition:
            while True:
                if abort is not None and abort():
                    return None
                now = self._clock()
                wait = self._interval_wait(policy, state, now)
                if (capacity is None or state.holders < capacity) and wait <= 0:
                    state.holders += 1
                    state.last_acquired = now
                    return Permit(self, key)
                state.condition.wait(_MAX_POLL if wait <= 0 else min(wait, _MAX_POLL))

    def _interval_wait(self, policy: Policy, state: _KeyState, now: float) -> float:
        if policy.min_interval is None or state.last_acquired is None:
            return 0.0
        return policy.min_interval - (now - state.last_acquired)

    def _state(self, key: str) -> _KeyState:
        with self._lock:
            state = self._keys.get(key)
            if state is None:
                state = _KeyState()
                self._keys[key] = state
            return state

    def _release(self, key: str) -> None:
        state = self._state(key)
        with state.condition:
            state.holders = max(state.holders - 1, 0)
            state.condition.notify_all()

    def wake_all(self) -> None:
        """Wake every waiter so they re-evaluate their ``abort`` predicate."""
        with self._lock:
            states = list(self._keys.values())
        for state in states:
            with state.condition:
                state.condition.notify_all()
