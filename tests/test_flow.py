from __future__ import annotations

from typing import Any

import pytest
from helpers import chain

from crawlflow import (
    Context,
    Flow,
    FlowConfigError,
    FunctionStage,
    InMemoryStateStore,
    Job,
    Policy,
    RetryPolicy,
    Stage,
    stage,
)


def _stage_type(name: Any, **attrs: Any) -> Any:
    """Build a ``Stage`` subclass with the given class attributes."""
    namespace: dict[str, Any] = {
        "name": name,
        "jobs": (Job(lambda ctx: None, name=name or "noop"),),
    }
    namespace.update(attrs)
    return type("GeneratedStage", (Stage,), namespace)


def test_duplicate_stage_names_rejected() -> None:
    def first(ctx: Any) -> None:
        pass

    def second(ctx: Any) -> None:
        pass

    with pytest.raises(FlowConfigError):
        Flow(
            name="f",
            entry=("same",),
            stages=[stage(name="same")(first), stage(name="same")(second)],
        )


def test_empty_flow_rejected() -> None:
    with pytest.raises(FlowConfigError):
        Flow(name="f", entry=("only",), stages=[])


def test_empty_flow_name_rejected() -> None:
    with pytest.raises(FlowConfigError):
        Flow(name="  ", entry=("only",), stages=[stage(name="only")(lambda ctx: None)])


def test_stage_without_name_rejected() -> None:
    class Anonymous(Stage[dict[str, Any]]):
        pass

    with pytest.raises(FlowConfigError):
        Flow(name="f", entry=("x",), stages=[Anonymous()])


def test_plain_callable_uses_function_name() -> None:
    def collect(ctx: Any) -> None:
        pass

    flow = Flow(name="f", entry=("collect",), stages=[collect])

    assert [item.name for item in flow.stages] == ["collect"]


def test_stage_class_is_instantiated() -> None:
    class Collect(Stage[dict[str, Any]]):
        name = "collect"
        jobs = (Job(lambda ctx: None, name="collect"),)

    flow = Flow(name="f", entry=("collect",), stages=[Collect])

    assert isinstance(flow.stages[0], Collect)


def test_invalid_on_error_rejected() -> None:
    class Bad(Stage[dict[str, Any]]):
        name = "bad"
        on_error = "explode"  # type: ignore[assignment]
        jobs = (Job(lambda ctx: None, name="bad"),)

    with pytest.raises(FlowConfigError):
        Flow(name="f", entry=("bad",), stages=[Bad()])


def test_non_positive_timeout_rejected() -> None:
    class Bad(Stage[dict[str, Any]]):
        name = "bad"
        timeout = 0
        jobs = (Job(lambda ctx: None, name="bad"),)

    with pytest.raises(FlowConfigError):
        Flow(name="f", entry=("bad",), stages=[Bad()])


def test_non_callable_rejected() -> None:
    with pytest.raises(FlowConfigError):
        Flow(name="f", entry=("a",), stages=[42])  # type: ignore[list-item]


# ------------------------------------------------------------- flow definition


def test_flow_name_must_be_a_string() -> None:
    with pytest.raises(FlowConfigError, match="flow name must be a non-empty string"):
        Flow(  # type: ignore[arg-type]
            name=None,
            entry=("only",),
            stages=[stage(name="only")(lambda ctx: None)],
        )


def test_flow_rejects_non_policy_entries() -> None:
    with pytest.raises(FlowConfigError, match="policies must be Policy instances"):
        Flow(
            name="f",
            entry=("only",),
            stages=[_stage_type("only")],
            policies=["not-a-policy"],  # type: ignore[list-item]
        )


def test_flow_keeps_valid_policies() -> None:
    policy = Policy(key="k", max_concurrency=1)
    flow = Flow(name="f", entry=("only",), stages=[_stage_type("only")], policies=[policy])

    assert flow.policies == (policy,)
    assert flow.name == "f"


def test_stage_lookup_and_index() -> None:
    flow = chain("f", _stage_type("a"), _stage_type("b"))

    assert flow.stage("a").name == "a"
    assert flow.index_of("b") == 1
    with pytest.raises(FlowConfigError, match="has no stage 'missing'"):
        flow.stage("missing")


def test_flow_reports_ancestors_dependencies_and_descendants() -> None:
    a = _stage_type("a", next_stages=("b", "c"))
    b = _stage_type("b", next_stages=("c",))
    c = _stage_type("c")
    flow = Flow(name="f", entry=("a",), stages=[a, b, c])

    assert flow.dependencies("c") == ("a", "b")
    assert flow.ancestors("c") == frozenset({"a", "b"})
    assert flow.ancestors("a") == frozenset()
    assert flow.descendants("a") == frozenset({"a", "b", "c"})
    assert flow.descendants("c") == frozenset({"c"})


def test_flow_accepts_a_stage_declared_before_its_predecessor() -> None:
    a = _stage_type("a")
    b = _stage_type("b", next_stages=("a",))
    flow = Flow(name="f", entry=("b",), stages=[a, b])

    assert flow.ancestors("a") == frozenset({"b"})
    assert flow.descendants("b") == frozenset({"a", "b"})


def test_flow_rejects_unknown_self_and_duplicate_next_stages() -> None:
    with pytest.raises(FlowConfigError, match="unknown next stage 'ghost'"):
        Flow(name="f", entry=("a",), stages=[_stage_type("a", next_stages=("ghost",))])

    with pytest.raises(FlowConfigError, match="cannot point to itself"):
        Flow(name="f", entry=("a",), stages=[_stage_type("a", next_stages=("a",))])

    with pytest.raises(FlowConfigError, match="lists a next stage twice"):
        Flow(
            name="f",
            entry=("a",),
            stages=[
                _stage_type("a", next_stages=("b", "b")),
                _stage_type("b"),
            ],
        )


def test_flow_rejects_dependency_cycles() -> None:
    a = _stage_type("a", next_stages=("b",))
    b = _stage_type("b", next_stages=("a",))

    with pytest.raises(FlowConfigError, match=r"dependency cycle among stages: \['a', 'b'\]"):
        Flow(name="f", entry=("a",), stages=[a, b])


def test_entry_must_name_existing_reachable_roots() -> None:
    with pytest.raises(FlowConfigError, match="entry must name at least one stage"):
        Flow(name="f", entry=(), stages=[_stage_type("a")])

    with pytest.raises(FlowConfigError, match="entry names unknown stage 'ghost'"):
        Flow(name="f", entry=("ghost",), stages=[_stage_type("a")])

    with pytest.raises(FlowConfigError, match="entry lists a stage twice"):
        Flow(name="f", entry=("a", "a"), stages=[_stage_type("a")])

    with pytest.raises(FlowConfigError, match="must not have predecessors"):
        Flow(
            name="f",
            entry=("b",),
            stages=[_stage_type("a", next_stages=("b",)), _stage_type("b")],
        )


def test_unused_stages_are_reported() -> None:
    a = _stage_type("a", next_stages=("b",))
    b = _stage_type("b")
    detached = _stage_type("detached")
    flow = Flow(name="f", entry=("a",), stages=[a, b, detached])

    assert flow.unused == frozenset({"detached"})
    assert flow.entry == ("a",)


def test_next_limit_is_validated_and_turns_into_group_policies() -> None:
    a = _stage_type("a", next_stages=("b", "c"), next_limit=2)
    b = _stage_type("b")
    c = _stage_type("c")
    flow = Flow(name="f", entry=("a",), stages=[a, b, c])

    [policy_b] = flow.group_policies("b")
    [policy_c] = flow.group_policies("c")
    assert policy_b is policy_c
    assert policy_b.max_concurrency == 2
    assert policy_b.key == "f:a:next:{run_id}"
    assert flow.group_policies("a") == ()

    with pytest.raises(FlowConfigError, match="next_limit must be a positive integer"):
        Flow(name="f", entry=("a",), stages=[_stage_type("a", next_stages=("b",), next_limit=0)])
    with pytest.raises(FlowConfigError, match="next_limit requires next_stages"):
        Flow(name="f", entry=("a",), stages=[_stage_type("a", next_limit=2)])


def test_describe_renders_entry_edges_limits_and_unused() -> None:
    a = _stage_type("a", next_stages=("b", "c"), next_limit=2)
    b = _stage_type("b", next_stages=("d",))
    c = _stage_type("c", next_stages=("d",))
    d = _stage_type("d")
    detached = _stage_type("detached")
    flow = Flow(name="tax", entry=("a",), stages=[a, b, c, d, detached])

    text = flow.describe()
    assert "flow 'tax' entry=('a',)" in text
    assert "a -> b, c (limit 2/run)" in text
    assert "<- b, c" in text
    assert "detached  [unused]" in text


# ------------------------------------------------------------ stage validation


def test_stage_name_must_be_a_string() -> None:
    with pytest.raises(FlowConfigError, match="must have a non-empty name"):
        Flow(name="f", entry=("x",), stages=[_stage_type(None)])


def test_stage_timeout_may_be_positive_or_absent() -> None:
    assert (
        Flow(name="f", entry=("a",), stages=[_stage_type("a", timeout=1.5)]).stages[0].timeout
        == 1.5
    )
    assert Flow(name="f", entry=("a",), stages=[_stage_type("a")]).stages[0].timeout is None


def test_stage_retry_must_be_a_retry_policy() -> None:
    with pytest.raises(FlowConfigError, match="retry must be a RetryPolicy"):
        Flow(name="f", entry=("a",), stages=[_stage_type("a", retry="fast")])


def test_stage_next_stages_must_be_a_tuple_of_non_empty_strings() -> None:
    with pytest.raises(
        FlowConfigError, match="next_stages must be a tuple of non-empty strings"
    ):
        Flow(name="f", entry=("a",), stages=[_stage_type("a", next_stages=["b"])])
    with pytest.raises(
        FlowConfigError, match="next_stages must be a tuple of non-empty strings"
    ):
        Flow(name="f", entry=("a",), stages=[_stage_type("a", next_stages=("",))])


def test_stage_policies_must_be_tuples_of_policy_instances() -> None:
    with pytest.raises(FlowConfigError, match="policies must be a tuple of Policy instances"):
        Flow(
            name="f",
            entry=("a",),
            stages=[_stage_type("a", policies=[Policy(key="k")])],
        )
    with pytest.raises(
        FlowConfigError, match="sub_run_policies must be a tuple of Policy instances"
    ):
        Flow(
            name="f",
            entry=("a",),
            stages=[_stage_type("a", sub_run_policies=("nope",))],
        )

    policy = Policy(key="k")
    flow = Flow(
        name="f",
        entry=("a",),
        stages=[_stage_type("a", policies=(policy,), sub_run_policies=(policy,))],
    )
    assert flow.stages[0].policies == (policy,)
    assert flow.stages[0].sub_run_policies == (policy,)


def test_stage_on_error_accepts_the_documented_values() -> None:
    flow = Flow(name="f", entry=("a",), stages=[_stage_type("a", on_error="skip")])

    assert flow.stages[0].on_error.value == "skip"


# -------------------------------------------------------------- stage module


def test_retry_policy_rejects_invalid_values() -> None:
    with pytest.raises(ValueError, match="max_attempts must be >= 1"):
        RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError, match="backoff must be >= 0"):
        RetryPolicy(backoff=-0.1)

    assert RetryPolicy(max_attempts=2, backoff=0.5).max_attempts == 2


def test_stage_requires_at_least_one_job() -> None:
    class Bare(Stage[dict[str, Any]]):
        name = "bare"

    with pytest.raises(FlowConfigError, match="requires at least one job"):
        Flow(name="f", entry=("bare",), stages=[Bare()])


def test_function_stage_wraps_a_callable() -> None:
    calls: list[Any] = []

    def work(ctx: Any) -> str:
        calls.append(ctx)
        return "done"

    plain = FunctionStage(work)
    ctx: Context[dict[str, Any]] = Context(
        run_id="r1", stage="work", attempt=1, state={}
    )

    assert plain.name == "work"
    assert len(plain.jobs) == 1
    assert plain.jobs[0].name == "work"
    assert plain.jobs[0].is_async is False
    assert plain.jobs[0].run(ctx) == "done"
    assert calls == [ctx]

    @stage(name="explicit")
    async def async_work(ctx: Any) -> None:
        return None

    assert isinstance(async_work, FunctionStage)
    assert async_work.name == "explicit"
    assert async_work.jobs[0].is_async is True


def test_flow_builds_an_engine_over_a_store() -> None:
    store = InMemoryStateStore()
    flow = Flow(name="f", entry=("only",), stages=[_stage_type("only")])

    engine = flow.build(store=store)
    try:
        assert engine.flow is flow
        assert engine.store is store
    finally:
        engine.close()
