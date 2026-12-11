"""Multi-flow registry for hosts that dispatch runs by flow name."""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import Any

from .engine import Engine
from .errors import FlowConfigError
from .executor import Executor
from .flow import Flow
from .state import RunSnapshot, StateStore
from .subrunner import SubRunner


class FlowRegistry:
    """Registers flows by name and caches one engine per flow per store."""

    def __init__(
        self,
        *,
        store: StateStore,
        executor: Executor | None = None,
        subrunner: SubRunner | None = None,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] | None = None,
        run_lease: float | None = 30.0,
    ) -> None:
        self._store = store
        self._executor = executor
        self._owns_executor = executor is None
        self._subrunner = subrunner
        self._sleep = sleep
        self._clock = clock
        self._run_lease = run_lease
        self._flows: dict[str, Flow[Any]] = {}
        self._engines: dict[str, Engine[Any]] = {}
        self._lock = threading.RLock()

    @property
    def store(self) -> StateStore:
        return self._store

    @property
    def executor(self) -> Executor:
        with self._lock:
            if self._executor is None:
                self._executor = Executor()
            return self._executor

    def add(self, flow: Flow[Any]) -> None:
        with self._lock:
            if flow.name in self._flows:
                raise FlowConfigError(f"flow {flow.name!r} is already registered")
            self._flows[flow.name] = flow

    def flows(self) -> list[str]:
        with self._lock:
            return sorted(self._flows)

    def engine(self, name: str) -> Engine[Any]:
        with self._lock:
            flow = self._flows.get(name)
            if flow is None:
                raise FlowConfigError(f"flow {name!r} is not registered")
            engine = self._engines.get(name)
            if engine is None:
                engine = flow.build(
                    store=self._store,
                    executor=self.executor,
                    subrunner=self._subrunner,
                    sleep=self._sleep,
                    clock=self._clock,
                    run_lease=self._run_lease,
                )
                self._engines[name] = engine
            return engine

    def run(
        self,
        *,
        flow: str,
        run_id: str,
        initial_state: dict[str, Any] | None = None,
    ) -> RunSnapshot:
        return self.engine(flow).run(run_id=run_id, initial_state=initial_state)

    def close(self) -> None:
        with self._lock:
            engines = list(self._engines.values())
            self._engines.clear()
            executor = self._executor if self._owns_executor else None
            if self._owns_executor:
                self._executor = None
        for engine in engines:
            engine.close()
        if executor is not None:
            executor.shutdown(wait=True)
