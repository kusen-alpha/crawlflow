"""Flow definition: a validated DAG assembled from forward ``next_stages`` edges."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Generic

from .context import Context, S
from .coordinator import Policy
from .errors import FlowConfigError
from .stage import (
    Hooks,
    Job,
    OnError,
    ParallelGroup,
    RetryPolicy,
    Stage,
    as_stage,
)
from .state import RunSnapshot, StateStore

if TYPE_CHECKING:
    from .engine import Engine
    from .executor import Executor
    from .subrunner import SubRunner

_UNUSED_REASON = "unused: not reachable from entry"


class Flow(Generic[S]):
    """A validated DAG of stages whose edges come from ``next_stages``.

    Each stage names the stages that may start after it. Declaration order
    carries no meaning: execution order comes from the edges only. ``entry``
    lists the stages that start a run; every other stage must be reachable
    from them. Unreachable stages are reported by :meth:`describe` as unused
    and never execute.
    """

    def __init__(
        self,
        *,
        name: str,
        entry: Sequence[str],
        stages: Sequence[Stage[S] | Callable[[Context[S]], Any]],
        policies: Sequence[Policy] = (),
        hooks: Hooks[RunSnapshot] | None = None,
    ) -> None:
        if not isinstance(name, str) or not name.strip():
            raise FlowConfigError("flow name must be a non-empty string")
        if hooks is not None and not isinstance(hooks, Hooks):
            raise FlowConfigError(f"flow {name!r} hooks must be a Hooks instance")
        normalized = [as_stage(item) for item in stages]
        if not normalized:
            raise FlowConfigError(f"flow {name!r} requires at least one stage")
        seen: set[str] = set()
        for item in normalized:
            _validate_stage(item)
            if item.name in seen:
                raise FlowConfigError(f"flow {name!r} has duplicate stage name {item.name!r}")
            seen.add(item.name)
        self._name = name
        self._stages: tuple[Stage[Any], ...] = tuple(normalized)
        self._index: dict[str, int] = {
            stage.name: index for index, stage in enumerate(self._stages)
        }
        for policy in policies:
            if not isinstance(policy, Policy):
                raise FlowConfigError(f"flow {name!r} policies must be Policy instances")
        self._policies: tuple[Policy, ...] = tuple(policies)
        self._hooks: Hooks[RunSnapshot] = hooks if hooks is not None else Hooks()
        _validate_hooks(self._hooks, f"flow {name!r}")
        self._successors, self._deps = _resolve_edges(self._stages)
        self._ancestors = {
            stage.name: self._walk_up(stage.name) for stage in self._stages
        }
        self._descendants = {
            stage.name: self._walk_down(stage.name) for stage in self._stages
        }
        self._validate_graph()
        self._entry = _validate_entry(entry, self._index, self._deps)
        self._unused = frozenset(self._index) - _reachable(self._entry, self._successors)
        self._group_policies = _build_group_policies(name, self._stages)
        self._hooks.freeze()
        for item in self._stages:
            item.freeze()

    @property
    def name(self) -> str:
        return self._name

    @property
    def stages(self) -> tuple[Stage[Any], ...]:
        return self._stages

    @property
    def policies(self) -> tuple[Policy, ...]:
        return self._policies

    @property
    def hooks(self) -> Hooks[RunSnapshot]:
        return self._hooks

    @property
    def entry(self) -> tuple[str, ...]:
        return self._entry

    @property
    def unused(self) -> frozenset[str]:
        """Stages not reachable from ``entry``; they never execute."""
        return self._unused

    def stage(self, name: str) -> Stage[Any]:
        try:
            return self._stages[self._index[name]]
        except KeyError:
            raise FlowConfigError(f"flow {self._name!r} has no stage {name!r}") from None

    def index_of(self, name: str) -> int:
        return self._index[name]

    def dependencies(self, name: str) -> tuple[str, ...]:
        return self._deps[name]

    def ancestors(self, name: str) -> frozenset[str]:
        """Every stage that must finish before ``name`` can start."""
        return self._ancestors[name]

    def descendants(self, name: str) -> frozenset[str]:
        """``name`` plus every stage that transitively depends on it."""
        return self._descendants[name]

    def group_policies(self, name: str) -> tuple[Policy, ...]:
        """Policies the flow derives from incoming ``next_limit`` fan-outs."""
        return self._group_policies.get(name, ())

    def describe(self) -> str:
        """Render the plan in topological order with entry, limits and unused."""
        lines = [f"flow {self._name!r} entry=({', '.join(map(repr, self._entry))},)"]
        for name in self._topological():
            stage = self._stages[self._index[name]]
            line = f"  {name}"
            if stage.next_stages:
                line += f" -> {', '.join(stage.next_stages)}"
                if stage.next_limit is not None:
                    line += f" (limit {stage.next_limit}/run)"
            deps = self._deps[name]
            if deps:
                line += f"  <- {', '.join(deps)}"
            if name in self._unused:
                line += "  [unused]"
            lines.append(line)
        return "\n".join(lines)

    def build(
        self,
        *,
        store: StateStore,
        executor: Executor | None = None,
        subrunner: SubRunner | None = None,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] | None = None,
        run_lease: float | None = 30.0,
    ) -> Engine[Any]:
        from .engine import Engine

        return Engine(
            flow=self,
            store=store,
            executor=executor,
            subrunner=subrunner,
            sleep=sleep,
            clock=clock,
            run_lease=run_lease,
        )

    def _walk_up(self, name: str) -> frozenset[str]:
        seen: set[str] = set()
        stack = list(self._deps[name])
        while stack:
            current = stack.pop()
            if current in seen:
                continue
            seen.add(current)
            stack.extend(self._deps[current])
        return frozenset(seen)

    def _walk_down(self, name: str) -> frozenset[str]:
        seen = {name}
        stack = [name]
        while stack:
            current = stack.pop()
            for stage in self._stages:
                if stage.name not in seen and current in self._deps[stage.name]:
                    seen.add(stage.name)
                    stack.append(stage.name)
        return frozenset(seen)

    def _topological(self) -> list[str]:
        """Kahn's order with declaration order as the tie-break."""
        indegree = {name: len(deps) for name, deps in self._deps.items()}
        ready = sorted(
            (name for name, degree in indegree.items() if degree == 0),
            key=self._index.__getitem__,
        )
        order: list[str] = []
        while ready:
            name = ready.pop(0)
            order.append(name)
            for successor in self._successors[name]:
                indegree[successor] -= 1
                if indegree[successor] == 0:
                    ready.append(successor)
            ready.sort(key=self._index.__getitem__)
        return order

    def _validate_graph(self) -> None:
        _raise_on_cycle(self._deps)


def _escape(name: str) -> str:
    return name.replace("{", "{{").replace("}", "}}")


def _resolve_edges(
    stages: Sequence[Stage[Any]],
) -> tuple[dict[str, tuple[str, ...]], dict[str, tuple[str, ...]]]:
    """Validate ``next_stages`` and invert it into a predecessor map."""
    names = {stage.name for stage in stages}
    successors: dict[str, tuple[str, ...]] = {}
    for stage in stages:
        targets = tuple(stage.next_stages)
        for target in targets:
            if target not in names:
                raise FlowConfigError(
                    f"stage {stage.name!r} names unknown next stage {target!r}"
                )
            if target == stage.name:
                raise FlowConfigError(f"stage {stage.name!r} cannot point to itself")
        successors[stage.name] = targets
    deps: dict[str, list[str]] = {name: [] for name in names}
    for source, targets in successors.items():
        for target in targets:
            deps[target].append(source)
    return successors, {name: tuple(edges) for name, edges in deps.items()}


def _validate_entry(
    entry: Sequence[str],
    index: dict[str, int],
    deps: dict[str, tuple[str, ...]],
) -> tuple[str, ...]:
    resolved = tuple(entry)
    if not resolved:
        raise FlowConfigError("flow entry must name at least one stage")
    if len(set(resolved)) != len(resolved):
        raise FlowConfigError(f"flow entry lists a stage twice: {list(resolved)}")
    for name in resolved:
        if name not in index:
            raise FlowConfigError(f"flow entry names unknown stage {name!r}")
        if deps[name]:
            raise FlowConfigError(
                f"entry stage {name!r} must not have predecessors: {list(deps[name])}"
            )
    return resolved


def _reachable(
    entry: Sequence[str], successors: dict[str, tuple[str, ...]]
) -> frozenset[str]:
    seen: set[str] = set()
    stack = list(entry)
    while stack:
        name = stack.pop()
        if name in seen:
            continue
        seen.add(name)
        stack.extend(successors[name])
    return frozenset(seen)


def _build_group_policies(
    flow_name: str, stages: Sequence[Stage[Any]]
) -> dict[str, tuple[Policy, ...]]:
    group: dict[str, list[Policy]] = {stage.name: [] for stage in stages}
    for stage in stages:
        if stage.next_limit is None:
            continue
        key = f"{_escape(flow_name)}:{_escape(stage.name)}:next:{{run_id}}"
        policy = Policy(key=key, max_concurrency=stage.next_limit)
        for target in stage.next_stages:
            group[target].append(policy)
    return {name: tuple(policies) for name, policies in group.items()}


def _raise_on_cycle(deps: dict[str, tuple[str, ...]]) -> None:
    """Kahn's algorithm: a cycle leaves stages with unresolved dependencies."""
    indegree = {name: len(edges) for name, edges in deps.items()}
    dependents: dict[str, list[str]] = {name: [] for name in deps}
    for name, edges in deps.items():
        for dep in edges:
            dependents[dep].append(name)
    queue = [name for name, degree in indegree.items() if degree == 0]
    resolved = 0
    while queue:
        name = queue.pop()
        resolved += 1
        for dependent in dependents[name]:
            indegree[dependent] -= 1
            if indegree[dependent] == 0:
                queue.append(dependent)
    if resolved != len(deps):
        stuck = sorted(name for name, degree in indegree.items() if degree > 0)
        raise FlowConfigError(f"dependency cycle among stages: {stuck}")


def _validate_stage(item: Stage[Any]) -> None:
    if not isinstance(item.name, str) or not item.name.strip():
        raise FlowConfigError(f"stage {item!r} must have a non-empty name")
    if item.timeout is not None and item.timeout <= 0:
        raise FlowConfigError(f"stage {item.name!r} timeout must be positive")
    try:
        normalized = OnError(item.on_error)
    except ValueError as error:
        raise FlowConfigError(
            f"stage {item.name!r} has invalid on_error {item.on_error!r}"
        ) from error
    if not isinstance(item.on_error, OnError):
        item.on_error = normalized
    if not isinstance(item.retry, RetryPolicy):
        raise FlowConfigError(f"stage {item.name!r} retry must be a RetryPolicy")
    if not isinstance(item.next_stages, tuple) or not all(
        isinstance(name, str) and name for name in item.next_stages
    ):
        raise FlowConfigError(
            f"stage {item.name!r} next_stages must be a tuple of non-empty strings"
        )
    if len(set(item.next_stages)) != len(item.next_stages):
        raise FlowConfigError(f"stage {item.name!r} lists a next stage twice")
    if item.next_limit is not None:
        if (
            isinstance(item.next_limit, bool)
            or not isinstance(item.next_limit, int)
            or item.next_limit < 1
        ):
            raise FlowConfigError(
                f"stage {item.name!r} next_limit must be a positive integer"
            )
        if not item.next_stages:
            raise FlowConfigError(
                f"stage {item.name!r} next_limit requires next_stages"
            )
    for label, policies in (
        ("policies", item.policies),
        ("sub_run_policies", item.sub_run_policies),
    ):
        if not isinstance(policies, tuple) or not all(
            isinstance(policy, Policy) for policy in policies
        ):
            raise FlowConfigError(
                f"stage {item.name!r} {label} must be a tuple of Policy instances"
            )
    if (
        not isinstance(item.concurrency, int)
        or isinstance(item.concurrency, bool)
        or item.concurrency < 1
    ):
        raise FlowConfigError(f"stage {item.name!r} concurrency must be a positive integer")
    if not isinstance(item.retry_unfinished, bool):
        raise FlowConfigError(f"stage {item.name!r} retry_unfinished must be a bool")
    _validate_hooks(item.hooks, f"stage {item.name!r}")
    _validate_jobs(item)


def _validate_jobs(stage: Stage[Any]) -> None:
    if not isinstance(stage.jobs, tuple) or not stage.jobs:
        raise FlowConfigError(f"stage {stage.name!r} requires at least one job")
    seen: set[str] = set()
    for step in stage.jobs:
        if isinstance(step, ParallelGroup):
            if not step.jobs:
                raise FlowConfigError(
                    f"stage {stage.name!r} has an empty parallel group"
                )
            jobs: tuple[Any, ...] = step.jobs
        elif isinstance(step, Job):
            jobs = (step,)
        else:
            raise FlowConfigError(
                f"stage {stage.name!r} jobs must contain Job or ParallelGroup entries"
            )
        for job in jobs:
            _validate_job(stage, job, seen)


def _validate_job(stage: Stage[Any], job: Any, seen: set[str]) -> None:
    if not isinstance(job, Job):
        raise FlowConfigError(
            f"stage {stage.name!r} parallel groups must contain Job instances"
        )
    if not isinstance(job.name, str) or not job.name.strip():
        raise FlowConfigError(f"stage {stage.name!r} job must have a non-empty name")
    if job.name in seen:
        raise FlowConfigError(f"stage {stage.name!r} has duplicate job name {job.name!r}")
    seen.add(job.name)
    if job.timeout is not None and job.timeout <= 0:
        raise FlowConfigError(f"stage {stage.name!r} job {job.name!r} timeout must be positive")
    if not isinstance(job.retry, RetryPolicy):
        raise FlowConfigError(
            f"stage {stage.name!r} job {job.name!r} retry must be a RetryPolicy"
        )
    if not isinstance(job.required, bool):
        raise FlowConfigError(
            f"stage {stage.name!r} job {job.name!r} required must be a bool"
        )
    _validate_callable(job._fn, 1, f"stage {stage.name!r} job {job.name!r}")
    _validate_hooks(job.hooks, f"stage {stage.name!r} job {job.name!r}")


_HOOK_ARITY = {"start": 1, "end": 1, "error": 2}


def _validate_hooks(hooks: Hooks[Any] | None, label: str) -> None:
    if not isinstance(hooks, Hooks):
        raise FlowConfigError(f"{label} hooks must be a Hooks instance")
    for kind, fn in hooks._items():
        _validate_callable(fn, _HOOK_ARITY[kind], f"{label} on_{kind} hook")


def _validate_callable(fn: Any, arity: int, label: str) -> None:
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        return
    try:
        signature.bind(*([object()] * arity))
    except TypeError as error:
        raise FlowConfigError(
            f"{label} must accept {arity} argument(s)"
        ) from error
