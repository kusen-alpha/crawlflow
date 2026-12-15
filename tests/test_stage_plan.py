from __future__ import annotations

import time
from typing import Any

from crawlflow import (
    Flow,
    InMemoryStateStore,
    Job,
    Stage,
    parallel,
)


def _run(flow: Flow[Any], run_id: str = "r1") -> Any:
    engine = flow.build(store=InMemoryStateStore())
    try:
        return engine.run(run_id=run_id)
    finally:
        engine.close()


def _timed(name: str, log: dict[str, tuple[float, float]], fail: bool = False) -> Any:
    def job(ctx: Any) -> None:
        start = time.monotonic()
        time.sleep(0.06)
        log[name] = (start, time.monotonic())
        ctx.state[name] = True
        if fail:
            raise RuntimeError(f"{name} failed")

    return Job(job, name=name)


def test_parallel_successors_overlap_and_join_before_continuation() -> None:
    log: dict[str, tuple[float, float]] = {}
    root = Stage(name="root", jobs=(_timed("root", log),))
    tail = Stage(name="tail", jobs=(_timed("tail", log),))
    left = Stage(name="left", jobs=(_timed("left", log),))
    right = Stage(name="right", jobs=(_timed("right", log),))
    right.next_stages = (tail,)
    root.next_stages = parallel(left, right)

    snapshot = _run(Flow(name="fan", entry=root))

    assert snapshot.status.value == "succeeded"
    assert snapshot.state == {"root": True, "left": True, "right": True, "tail": True}
    left_start, left_end = log["left"]
    right_start, right_end = log["right"]
    assert max(left_start, right_start) < min(left_end, right_end)
    assert right_end <= log["tail"][0]


def test_parallel_successors_serialize_with_max_workers_one() -> None:
    log: dict[str, tuple[float, float]] = {}
    root = Stage(name="root", jobs=(_timed("root", log),))
    left = Stage(name="left", jobs=(_timed("left", log),))
    right = Stage(name="right", jobs=(_timed("right", log),))
    root.next_stages = parallel(left, right, max_workers=1)

    snapshot = _run(Flow(name="serial-fan", entry=root))

    assert snapshot.status.value == "succeeded"
    assert log["left"][1] <= log["right"][0]
    assert snapshot.state == {"root": True, "left": True, "right": True}


def test_failed_branch_lets_inflight_sibling_finish_and_skips_continuation() -> None:
    log: dict[str, tuple[float, float]] = {}
    skipped: list[str] = []

    def later(ctx: Any) -> None:
        skipped.append(ctx.stage)

    root = Stage(name="root", jobs=(_timed("root", log),))
    bad = Stage(name="bad", jobs=(_timed("bad", log, fail=True),))
    good = Stage(name="good", jobs=(_timed("good", log),))
    after_bad = Stage(name="after_bad", jobs=(Job(later, name="later"),))
    bad.next_stages = (after_bad,)
    root.next_stages = parallel(bad, good)

    snapshot = _run(Flow(name="fail-fan", entry=root))

    assert snapshot.status.value == "failed"
    assert "good" in log
    assert skipped == []
    assert snapshot.stages["after_bad"].status.value == "pending"


def test_nested_parallel_plan_flattens_depth_first() -> None:
    log: dict[str, tuple[float, float]] = {}
    root = Stage(name="root", jobs=(_timed("root", log),))
    branch_a = Stage(name="a", jobs=(_timed("a", log),))
    c = Stage(name="c", jobs=(_timed("c", log),))
    d = Stage(name="d", jobs=(_timed("d", log),))
    branch_b = Stage(name="b", jobs=(_timed("b", log),))
    branch_a.next_stages = parallel(c, d, max_workers=2)
    root.next_stages = parallel(branch_a, branch_b, max_workers=2)
    flow = Flow(name="nested", entry=root)

    assert [stage.name for stage in flow.stages] == ["root", "a", "c", "d", "b"]
    assert "parallel[2](a, b)" in flow.describe()
    assert "a  jobs=(a)  next=(parallel[2](c, d))" in flow.describe()

    snapshot = _run(flow)

    assert snapshot.status.value == "succeeded"
    assert snapshot.state == {
        "root": True,
        "a": True,
        "b": True,
        "c": True,
        "d": True,
    }