from __future__ import annotations

from typing import Any

import pytest
from helpers import link, stage

from crawlflow import (
    Flow,
    FlowConfigError,
    Hooks,
    InMemoryStateStore,
    Job,
    OnError,
    Policy,
    RetryPolicy,
    Stage,
    as_stage,
    job,
    parallel,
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
            entry=link(stage(name="same")(first), stage(name="same")(second)),
        )


def test_empty_flow_rejected() -> None:
    with pytest.raises(FlowConfigError):
        Flow(name="f", entry=None)  # type: ignore[arg-type]


def test_empty_flow_name_rejected() -> None:
    with pytest.raises(FlowConfigError):
        Flow(name="  ", entry=stage(name="only")(lambda ctx: None))


def test_stage_without_name_rejected() -> None:
    class Anonymous(Stage[dict[str, Any]]):
        pass

    with pytest.raises(FlowConfigError):
        Flow(name="f", entry=Anonymous())


def test_plain_callable_is_rejected_as_stage() -> None:
    def collect(ctx: Any) -> None:
        pass

    with pytest.raises(FlowConfigError, match="cannot use"):
        Flow(name="f", entry=collect)  # type: ignore[arg-type]

    left = _stage_type("left")()
    left.next_stages = (collect,)
    with pytest.raises(FlowConfigError, match="cannot use"):
        Flow(name="f", entry=left)

    with pytest.raises(FlowConfigError, match="accepts Job instances or Stage definitions"):
        parallel(collect)  # type: ignore[arg-type]


def test_stage_class_is_instantiated() -> None:
    class Collect(Stage[dict[str, Any]]):
        name = "collect"
        jobs = (Job(lambda ctx: None, name="collect"),)

    flow = Flow(name="f", entry=Collect)

    assert isinstance(flow.stages[0], Collect)


def test_non_callable_rejected() -> None:
    with pytest.raises(FlowConfigError):
        Flow(name="f", entry=42)  # type: ignore[arg-type]


def test_flow_name_must_be_a_string() -> None:
    with pytest.raises(FlowConfigError, match="flow name must be a non-empty string"):
        Flow(  # type: ignore[arg-type]
            name=None,
            entry=stage(name="only")(lambda ctx: None),
        )


def test_stages_run_in_declaration_order() -> None:
    order: list[str] = []

    def make(name: str) -> Any:
        return stage(name=name)(lambda ctx: None)

    stages = [
        stage(name="third")(lambda ctx: order.append("third")),
        stage(name="first")(lambda ctx: order.append("first")),
        stage(name="second")(lambda ctx: order.append("second")),
    ]
    flow = Flow(name="f", entry=link(*stages))
    engine = flow.build(store=InMemoryStateStore())
    try:
        snapshot = engine.run(run_id="ordered")
    finally:
        engine.close()
    assert snapshot.status.value == "succeeded"
    assert order == ["third", "first", "second"]
    assert list(snapshot.stages) == ["third", "first", "second"]


def test_flow_lookup_helpers() -> None:
    a = stage(name="a")(lambda ctx: None)
    b = stage(name="b")(lambda ctx: None)
    flow = Flow(name="f", entry=link(a, b))
    assert flow.name == "f"
    assert flow.stage("b").name == "b"
    assert flow.index_of("a") == 0
    assert flow.index_of("b") == 1
    with pytest.raises(FlowConfigError, match="has no stage 'ghost'"):
        flow.stage("ghost")
    with pytest.raises(FlowConfigError, match="has no stage 'ghost'"):
        flow.index_of("ghost")


def test_describe_lists_stages_and_jobs_in_order() -> None:
    def collect(ctx: Any) -> None:
        pass

    @job(name="parse_a")
    def parse_a(ctx: Any) -> None:
        pass

    @job(name="parse_b")
    def parse_b(ctx: Any) -> None:
        pass

    flow = Flow(
        name="tax",
        entry=link(
            stage(name="collect")(collect),
            Stage(name="parse", jobs=parallel(parse_a, parse_b)),
        ),
    )
    text = flow.describe()
    assert "flow 'tax' stages=(collect, parse)" in text
    assert "  collect  jobs=(collect)" in text
    assert "  parse  jobs=(parse_a, parse_b)" in text


def test_flow_exposes_compiled_plan_interface() -> None:
    from crawlflow.plan import FlowPlan

    left = _stage_type("left")()
    right = _stage_type("right")()
    left.next_stages = (right,)
    flow = Flow(name="plan", entry=left)
    assert isinstance(flow.plan, FlowPlan)
    assert flow.plan.stages == flow.stages == (left, right)
    assert flow.plan.stage("right") is right
    assert flow.plan.index_of("right") == 1
    assert flow.plan.entry_executor is flow.entry_executor
    assert flow.plan.payload()["entry"] == "left"


def test_flow_rejects_non_policy_policies() -> None:
    with pytest.raises(FlowConfigError, match="policies must be Policy instances"):
        Flow(
            name="f",
            entry=_stage_type("only"),
            policies=["nope"],  # type: ignore[list-item]
        )


def test_flow_accepts_policies_and_hooks() -> None:
    policy = Policy(key="g")
    hooks = Hooks()
    flow = Flow(name="f", entry=_stage_type("a"), policies=[policy], hooks=hooks)
    assert flow.policies == (policy,)
    assert flow.hooks is hooks


def test_flow_hooks_must_be_a_hooks_instance() -> None:
    with pytest.raises(FlowConfigError, match="hooks must be a Hooks instance"):
        Flow(name="f", entry=_stage_type("a"), hooks="bad")  # type: ignore[arg-type]


def test_stage_is_frozen_after_flow_construction() -> None:
    item = _stage_type("a")()
    Flow(name="f", entry=item)
    with pytest.raises(FlowConfigError, match="frozen"):
        item.name = "changed"


def test_parallel_group_carries_worker_limit() -> None:
    a = _stage_type("a")
    b = _stage_type("b")
    assert parallel(a, b).max_workers is None
    assert parallel(a, b, max_workers=2).max_workers == 2
    with pytest.raises(FlowConfigError, match="max_workers must be a positive integer"):
        parallel(a, b, max_workers=0)


def test_stage_validation_errors() -> None:
    with pytest.raises(FlowConfigError, match="executor must be 'thread' or 'process'"):
        Flow(
            name="f",
            entry=_stage_type("a"),
            entry_executor="greenlet",
        )
    with pytest.raises(FlowConfigError, match="policies must be a tuple of Policy"):
        Flow(name="f", entry=_stage_type("a", policies=["bad"]))
    with pytest.raises(FlowConfigError, match="hooks must be a Hooks instance"):
        Flow(name="f", entry=_stage_type("a", hooks="bad"))


def test_job_plan_validation_errors() -> None:
    good = Job(lambda ctx: None, name="j")
    with pytest.raises(FlowConfigError, match="requires at least one job"):
        Flow(name="f", entry=Stage(name="s", jobs=()))
    with pytest.raises(FlowConfigError, match="Job or JobGroup"):
        Flow(name="f", entry=Stage(name="s", jobs=(lambda ctx: None,)))
    from crawlflow.stage import JobGroup

    with pytest.raises(FlowConfigError, match="requires at least one entry"):
        JobGroup(())
    with pytest.raises(FlowConfigError, match="parallel groups must contain Job"):
        Flow(name="f", entry=Stage(name="s", jobs=(JobGroup(("bad",)),)))  # type: ignore[arg-type]
    with pytest.raises(FlowConfigError, match="job must have a non-empty name"):
        Flow(name="f", entry=Stage(name="s", jobs=(Job(lambda ctx: None, name=""),)))
    assert parallel(good).items == (good,)


def test_job_validation_errors() -> None:
    def fn(ctx: Any) -> None:
        pass

    with pytest.raises(FlowConfigError, match="duplicate job name"):
        Flow(
            name="f",
            entry=Stage(
                name="s",
                jobs=(Job(fn, name="j"), Job(fn, name="j")),
            ),
        )
    with pytest.raises(FlowConfigError, match="timeout must be positive"):
        Flow(name="f", entry=Stage(name="s", jobs=(Job(fn, name="j", timeout=0),)))
    with pytest.raises(FlowConfigError, match="retry must be a RetryPolicy"):
        Flow(
            name="f",
            entry=Stage(name="s", jobs=(Job(fn, name="j", retry="fast"),)),  # type: ignore[arg-type]
        )
    with pytest.raises(FlowConfigError, match="executor must be 'thread' or 'process'"):
        parallel(Job(fn, name="j"), executor="gpu")
    with pytest.raises(FlowConfigError, match="nested process"):
        Flow(
            name="f",
            entry=Stage(
                name="s",
                jobs=(parallel(Job(fn, name="j"), executor="process"),),
            ),
            entry_executor="process",
        )


def test_job_validates_at_definition_time() -> None:
    def fn(ctx: Any) -> None:
        pass

    with pytest.raises(FlowConfigError, match="job must have a non-empty name"):
        Job(fn, name="")
    with pytest.raises(FlowConfigError, match="timeout must be positive"):
        Job(fn, name="j", timeout=0)
    with pytest.raises(FlowConfigError, match="retry must be a RetryPolicy"):
        Job(fn, name="j", retry="fast")  # type: ignore[arg-type]
    with pytest.raises(FlowConfigError, match="hooks must be a Hooks instance"):
        Job(fn, name="j", hooks="bad")  # type: ignore[arg-type]
    with pytest.raises(FlowConfigError, match="must accept 1 argument"):
        Job(lambda ctx, extra: None, name="j")  # type: ignore[arg-type, unused-ignore]


def test_stage_validates_at_definition_time() -> None:
    def fn(ctx: Any) -> None:
        pass

    Stage(name="s", jobs=(Job(fn, name="j"),))
    with pytest.raises(FlowConfigError, match="policies must be a tuple of Policy"):
        Stage(name="s", jobs=(Job(fn, name="j"),), policies=["bad"])  # type: ignore[arg-type]
    with pytest.raises(FlowConfigError, match="hooks must be a Hooks instance"):
        Stage(name="s", jobs=(Job(fn, name="j"),), hooks="bad")  # type: ignore[arg-type]


def test_job_on_error_normalization_and_validation() -> None:
    assert Job(lambda ctx: None, name="j").on_error is OnError.ABORT
    assert (
        Job(lambda ctx: None, name="j", on_error="skip").on_error is OnError.SKIP
    )
    with pytest.raises(FlowConfigError, match="invalid on_error"):
        Job(lambda ctx: None, name="j", on_error="explode")


def test_hook_arity_and_instance_validation() -> None:
    bad_stage_hooks = Hooks()
    bad_stage_hooks.on_start(lambda ctx, extra: None)  # type: ignore[arg-type, unused-ignore]
    with pytest.raises(FlowConfigError, match="on_start hook must accept 1"):
        Flow(name="f", entry=_stage_type("a", hooks=bad_stage_hooks))

    bad_job_hooks = Hooks()
    bad_job_hooks.on_error(lambda ctx: None)  # type: ignore[arg-type, unused-ignore]

    with pytest.raises(FlowConfigError, match="on_error hook must accept 2"):
        Job(lambda ctx: None, name="bad", hooks=bad_job_hooks)

    bad_flow_hooks = Hooks()
    bad_flow_hooks.on_start(lambda ctx, extra: None)  # type: ignore[arg-type, unused-ignore]
    with pytest.raises(FlowConfigError, match="on_start hook must accept 1"):
        Flow(name="f", entry=_stage_type("a"), hooks=bad_flow_hooks)


def test_parallel_requires_entries() -> None:
    with pytest.raises(FlowConfigError, match="requires at least one entry"):
        parallel()
    with pytest.raises(FlowConfigError, match="accepts Job instances or Stage definitions"):
        parallel("nope")  # type: ignore[arg-type]


def test_as_stage_normalizes_only_stage_instances_and_classes() -> None:
    class Named(Stage[dict[str, Any]]):
        name = "named"
        jobs = (Job(lambda ctx: None, name="named"),)

    instance = Named()
    assert as_stage(instance) is instance
    assert isinstance(as_stage(Named), Named)

    def fn(ctx: Any) -> None:
        pass

    with pytest.raises(FlowConfigError, match="cannot use"):
        as_stage(fn)


def test_retry_policy_validation_errors() -> None:
    with pytest.raises(ValueError, match="max_attempts must be >= 1"):
        RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError, match="backoff must be >= 0"):
        RetryPolicy(backoff=-1.0)


def test_job_on_error_must_stay_an_onerror_enum() -> None:
    item = Stage(name="s", jobs=(Job(lambda ctx: None, name="j"),))
    item.jobs[0].on_error = "skip"  # type: ignore[assignment]
    with pytest.raises(FlowConfigError, match="on_error must be OnError"):
        Flow(name="f", entry=item)


def test_next_stages_method_is_rejected() -> None:
    class First(Stage[dict[str, Any]]):
        name = "first"
        jobs = (Job(lambda ctx: None, name="first"),)

        def next_stages(self) -> tuple[type[Stage[Any]], ...]:
            return (Second,)

    class Second(Stage[dict[str, Any]]):
        name = "second"
        jobs = (Job(lambda ctx: None, name="second"),)

    with pytest.raises(FlowConfigError, match="must be a value, not a method"):
        Flow(name="f", entry=First())


def test_next_stages_staticmethod_is_rejected() -> None:
    class First(Stage[dict[str, Any]]):
        name = "first"
        jobs = (Job(lambda ctx: None, name="first"),)
        next_stages = staticmethod(lambda: ())

    with pytest.raises(FlowConfigError, match="must be a value, not a method"):
        Flow(name="f", entry=First())


def test_next_stages_accepts_class_and_instance_attributes() -> None:
    class Tail(Stage[dict[str, Any]]):
        name = "tail"
        jobs = (Job(lambda ctx: None, name="tail"),)

    class Head(Stage[dict[str, Any]]):
        name = "head"
        jobs = (Job(lambda ctx: None, name="head"),)
        next_stages = (Tail,)

    flow = Flow(name="f", entry=Head())
    assert [item.name for item in flow.stages] == ["head", "tail"]


def test_next_stages_serial_tuple_keeps_declaration_order() -> None:
    left = _stage_type("left")()
    right = _stage_type("right")()
    entry = _stage_type("entry")()
    entry.next_stages = (left, right)
    flow = Flow(name="f", entry=entry)
    assert [item.name for item in flow.stages] == ["entry", "left", "right"]
    assert "next=(left, right)" in flow.describe()


def test_next_stages_parallel_group_is_flattened_in_order() -> None:
    left = _stage_type("left")()
    right = _stage_type("right")()
    tail = _stage_type("tail")()
    right.next_stages = (tail,)
    entry = _stage_type("entry")()
    entry.next_stages = parallel(left, right, max_workers=2)
    flow = Flow(name="f", entry=entry)
    assert [item.name for item in flow.stages] == ["entry", "left", "right", "tail"]
    assert "parallel[2](left, right)" in flow.describe()
    assert "right  jobs=(right)  next=(tail)" in flow.describe()


def test_describe_renders_unbounded_parallel_group() -> None:
    left = _stage_type("left")()
    right = _stage_type("right")()
    entry = _stage_type("entry")()
    entry.next_stages = parallel(left, right)
    flow = Flow(name="f", entry=entry)
    assert "parallel[all](left, right)" in flow.describe()


def test_next_stages_none_and_empty_plan_are_leaves() -> None:
    only = _stage_type("only")()
    only.next_stages = None
    flow = Flow(name="f", entry=only)
    assert [item.name for item in flow.stages] == ["only"]

    other = _stage_type("other")()
    other.next_stages = []
    flow = Flow(name="f", entry=other)
    assert [item.name for item in flow.stages] == ["other"]


def test_next_stages_empty_parallel_group_rejected() -> None:
    from crawlflow.stage import StageGroup

    with pytest.raises(FlowConfigError, match="requires at least one entry"):
        StageGroup(())


def test_parallel_accepts_stage_entries_and_rejects_mixing() -> None:
    from crawlflow.stage import StageGroup

    a = _stage_type("a")
    b = _stage_type("b")
    group = parallel(a, b)
    assert isinstance(group, StageGroup)
    assert group.items == (a, b)

    with pytest.raises(FlowConfigError, match="cannot mix Job and Stage"):
        parallel(Job(lambda ctx: None, name="j"), a)  # type: ignore[arg-type]


def test_stage_chain_cycle_rejected() -> None:
    a = stage(name="a")(lambda ctx: None)
    b = stage(name="b")(lambda ctx: None)
    a.next_stages = (b,)
    b.next_stages = (a,)
    with pytest.raises(FlowConfigError, match="cycle"):
        Flow(name="f", entry=a)


def test_parallel_stage_cycle_and_duplicates_rejected() -> None:
    a = stage(name="a")(lambda ctx: None)
    b = stage(name="b")(lambda ctx: None)
    a.next_stages = parallel(b)
    b.next_stages = a
    with pytest.raises(FlowConfigError, match="cycle"):
        Flow(name="f", entry=a)

    left = stage(name="same")(lambda ctx: None)
    right = stage(name="same")(lambda ctx: None)
    entry = stage(name="entry")(lambda ctx: None)
    entry.next_stages = parallel(left, right)
    with pytest.raises(FlowConfigError, match="duplicate stage name 'same'"):
        Flow(name="f", entry=entry)


def test_stage_and_job_descriptions_in_plan_payload() -> None:
    def raw_job(ctx: Any) -> None:
        """Do the raw step.

        Second paragraph stays indented.
        """
        return None

    def blank_job(ctx: Any) -> None:
        """   \n   """
        return None

    async def async_job(ctx: Any) -> None:
        """Run asynchronously."""
        return None

    class Base(Stage[dict[str, Any]]):
        """Base stage doc."""

        jobs = (
            Job(raw_job, name="raw"),
            Job(
                async_job,
                name="async",
                timeout=2.5,
                retry=RetryPolicy(max_attempts=3, backoff=0.25),
                on_error="skip",
            ),
        )

    class Child(Base):
        """Child stage doc."""

        name = "child"

    class Inherited(Base):
        name = "inherited"

    class Bare(Stage[dict[str, Any]]):
        name = "bare"
        jobs = (Job(blank_job, name="blank"),)

    direct = stage(name="direct")(raw_job)

    assert Child().description == "Child stage doc."
    assert Inherited().description == "Base stage doc."
    assert Bare().description is None
    assert direct.description is None
    assert Job(raw_job, name="raw").description == (
        "Do the raw step.\n\nSecond paragraph stays indented."
    )
    assert Job(blank_job, name="blank").description is None

    flow = Flow(name="docs", entry=link(Child, Inherited, Bare, direct))
    payload = flow.plan.payload()
    first = payload["stages"][0]
    assert first["name"] == "child"
    assert first["description"] == "Child stage doc."
    assert first["jobs"][0] == {
        "type": "job",
        "name": "raw",
        "description": "Do the raw step.\n\nSecond paragraph stays indented.",
        "timeout": None,
        "on_error": "abort",
        "is_async": False,
        "retry": {"max_attempts": 1, "backoff": 0.0},
    }
    assert first["jobs"][1] == {
        "type": "job",
        "name": "async",
        "description": "Run asynchronously.",
        "timeout": 2.5,
        "on_error": "skip",
        "is_async": True,
        "retry": {"max_attempts": 3, "backoff": 0.25},
    }
    assert payload["stages"][1]["description"] == "Base stage doc."
    assert payload["stages"][2]["description"] is None
    assert payload["stages"][2]["jobs"][0]["description"] is None
    assert payload["stages"][3]["description"] is None
    assert payload["plan"]["description"] == "Child stage doc."

    class MethodStage(Stage[dict[str, Any]]):
        """Method stage doc."""

        name = "method"

        @job(name="fetch")
        def fetch(self, ctx: Any) -> None:
            """Fetch from the network."""
            return None

        jobs = (fetch,)

    method_payload = Flow(name="methods", entry=MethodStage).plan.payload()
    assert method_payload["stages"][0]["description"] == "Method stage doc."
    assert method_payload["stages"][0]["jobs"][0]["description"] == "Fetch from the network."
