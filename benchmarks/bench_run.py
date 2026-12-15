"""Timing probes for crawlflow's hot paths.

Run from the repository root:

    ./.venv/Scripts/python.exe benchmarks/bench_run.py

The numbers are indicative, not a regression gate: they show how run
throughput and snapshot cost move with the number of stages and the size of
``state`` on the local machine.
"""

from __future__ import annotations

import statistics
import time
from collections.abc import Callable
from typing import Any

from crawlflow import Flow, InMemoryStateStore, RunStatus, stage


def build_flow(stages: int) -> Flow[dict[str, Any]]:
    def make(index: int) -> Any:
        @stage(name=f"s{index}")
        def run(ctx: Any, index: int = index) -> None:
            ctx.state[f"s{index}"] = index

        return run

    made = [make(index) for index in range(stages)]
    for current, successor in zip(made, made[1:], strict=False):
        current.next_stages = (successor,)
    return Flow(name=f"bench{stages}", entry=made[0])


def median_ms(fn: Callable[[], Any], repeat: int = 5) -> float:
    samples: list[float] = []
    for _ in range(repeat):
        started = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - started) * 1000)
    return statistics.median(samples)


def bench_run(stages: int) -> None:
    store = InMemoryStateStore()
    flow = build_flow(stages)
    engine = flow.build(store=store)
    counter = {"n": 0}

    def once() -> None:
        counter["n"] += 1
        snapshot = engine.run(run_id=f"run-{counter['n']}")
        assert snapshot.status is RunStatus.SUCCEEDED

    try:
        once()  # warm up imports and code paths
        print(f"run: {stages:>4} stages  {median_ms(once):8.2f} ms/run")
    finally:
        engine.close()


def bench_snapshot(keys: int) -> None:
    store = InMemoryStateStore()
    flow = build_flow(1)
    engine = flow.build(store=store)
    engine.create(
        run_id="big",
        initial_state={f"k{index}": index for index in range(keys)},
    )
    try:
        full = median_ms(lambda: store.snapshot(run_id="big"), repeat=20)
        stages_only = median_ms(
            lambda: store.snapshot(run_id="big", include_state=False), repeat=20
        )
        print(
            f"snapshot: {keys:>6} state keys  full {full:8.3f} ms  "
            f"stages-only {stages_only:8.3f} ms"
        )
    finally:
        engine.close()


if __name__ == "__main__":
    bench_run(10)
    bench_run(50)
    bench_snapshot(1_000)
    bench_snapshot(20_000)
