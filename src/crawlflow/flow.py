"""Flow definition: an entry stage plus a serial/parallel successor plan."""

from __future__ import annotations

import inspect
import pickle
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic

from .context import Context, S
from .coordinator import Policy
from .errors import FlowConfigError
from .stage import (
    Backend,
    Hooks,
    Stage,
    StageGroup,
    as_stage,
    plan_items,
)
from .state import RunSnapshot, StateStore

if TYPE_CHECKING:
    from .engine import Engine
    from .executor import Executor

StageInput = Stage[Any] | type[Stage[Any]] | Callable[[Context[Any]], Any]


@dataclass(frozen=True)
class StageNode:
    """One stage plus the successor plan that runs after it."""

    stage: Stage[Any]
    then: tuple[StagePlanNode, ...] = ()


StagePlanNode = StageNode | StageGroup


class Flow(Generic[S]):
    """An entry stage whose ``next_stages`` plan is resolved at construction.

    A ``next_stages`` sequence runs its stages serially in declaration order;
    ``parallel(...)`` groups run concurrently, capped by their own
    ``max_workers``. Each stage's own ``next_stages`` continues its
    branch, so the flow is a tree of serial and parallel stage plans. A stage
    failure stops new work and fails the run once in-flight stages finish.
    """

    def __init__(
        self,
        *,
        name: str,
        entry: StageInput,
        policies: Sequence[Policy] = (),
        hooks: Hooks[RunSnapshot] | None = None,
    ) -> None:
        if not isinstance(name, str) or not name.strip():
            raise FlowConfigError("flow name must be a non-empty string")
        if hooks is not None and not isinstance(hooks, Hooks):
            raise FlowConfigError(f"flow {name!r} hooks must be a Hooks instance")
        plan, stages = _compile_plan_tree(name, entry)
        self._name = name
        self._plan: tuple[StagePlanNode, ...] = plan
        self._stages: tuple[Stage[Any], ...] = stages
        self._index: dict[str, int] = {
            stage.name: index for index, stage in enumerate(self._stages)
        }
        self._nodes: dict[str, StageNode] = _index_nodes(plan)
        for policy in policies:
            if not isinstance(policy, Policy):
                raise FlowConfigError(f"flow {name!r} policies must be Policy instances")
        self._policies: tuple[Policy, ...] = tuple(policies)
        self._hooks: Hooks[RunSnapshot] = hooks if hooks is not None else Hooks()
        self._hooks.validate(f"flow {name!r}")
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

    def stage(self, name: str) -> Stage[Any]:
        try:
            return self._stages[self._index[name]]
        except KeyError:
            raise FlowConfigError(f"flow {self._name!r} has no stage {name!r}") from None

    def index_of(self, name: str) -> int:
        try:
            return self._index[name]
        except KeyError:
            raise FlowConfigError(f"flow {self._name!r} has no stage {name!r}") from None

    def describe(self) -> str:
        """Render the stage plan in execution order with successors."""
        lines = [
            f"flow {self._name!r} stages=({', '.join(s.name for s in self._stages)})"
        ]
        for stage in self._stages:
            node = self._nodes[stage.name]
            jobs = ", ".join(job.name for job in stage.iter_jobs())
            line = f"  {stage.name}  jobs=({jobs})"
            if node.then:
                line += f"  next=({_describe_nodes(node.then)})"
            lines.append(line)
        return "\n".join(lines)

    def build(
        self,
        *,
        store: StateStore,
        executor: Executor | None = None,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] | None = None,
        run_lease: float | None = 30.0,
        defer_retries: bool = False,
    ) -> Engine[Any]:
        from .engine import Engine

        return Engine(
            flow=self,
            store=store,
            executor=executor,
            sleep=sleep,
            clock=clock,
            run_lease=run_lease,
            defer_retries=defer_retries,
        )


def _compile_plan_tree(
    flow_name: str, entry: Any
) -> tuple[tuple[StagePlanNode, ...], tuple[Stage[Any], ...]]:
    stages: list[Stage[Any]] = []
    seen_ids: set[int] = set()
    seen_names: set[str] = set()
    root = _compile_stage(
        flow_name, entry, stages, seen_ids, seen_names
    )
    return (root,), tuple(stages)


def _compile_stage(
    flow_name: str,
    item: Any,
    stages: list[Stage[Any]],
    seen_ids: set[int],
    seen_names: set[str],
) -> StageNode:
    stage = as_stage(item)
    _validate_stage(stage)
    if id(stage) in seen_ids:
        raise FlowConfigError(
            f"flow {flow_name!r} stage chain has a cycle at stage {stage.name!r}"
        )
    if stage.name in seen_names:
        raise FlowConfigError(
            f"flow {flow_name!r} has duplicate stage name {stage.name!r}"
        )
    seen_ids.add(id(stage))
    seen_names.add(stage.name)
    stages.append(stage)
    then = _compile_plan(
        flow_name,
        stage,
        stage.next_stages,
        stages,
        seen_ids,
        seen_names,
    )
    return StageNode(stage, then)


def _compile_plan(
    flow_name: str,
    owner: Stage[Any],
    raw: Any,
    stages: list[Stage[Any]],
    seen_ids: set[int],
    seen_names: set[str],
) -> tuple[StagePlanNode, ...]:
    if inspect.ismethod(raw):
        raise FlowConfigError(
            f"stage {owner.name!r} next_stages must be a value, not a method"
        )
    declared = inspect.getattr_static(type(owner), "next_stages", None)
    if (
        inspect.isfunction(declared)
        or isinstance(declared, (staticmethod, classmethod))
    ) and "next_stages" not in vars(owner):
        raise FlowConfigError(
            f"stage {owner.name!r} next_stages must be a value, not a method"
        )
    if raw is None:
        return ()
    nodes: list[StagePlanNode] = []
    for entry in plan_items(raw):
        if isinstance(entry, StageGroup):
            nodes.append(
                StageGroup(
                    tuple(
                        _compile_stage(
                            flow_name, item, stages, seen_ids, seen_names
                        )
                        for item in entry.items
                    ),
                    entry.max_workers,
                )
            )
        else:
            nodes.append(
                _compile_stage(flow_name, entry, stages, seen_ids, seen_names)
            )
    return tuple(nodes)


def _index_nodes(nodes: tuple[StagePlanNode, ...]) -> dict[str, StageNode]:
    index: dict[str, StageNode] = {}
    for node in nodes:
        if isinstance(node, StageGroup):
            index.update(_index_nodes(node.items))
        else:
            index[node.stage.name] = node
            index.update(_index_nodes(node.then))
    return index


def _describe_nodes(nodes: tuple[StagePlanNode, ...]) -> str:
    parts: list[str] = []
    for node in nodes:
        if isinstance(node, StageGroup):
            members = ", ".join(member.stage.name for member in node.items)
            cap = "all" if node.max_workers is None else str(node.max_workers)
            parts.append(f"parallel[{cap}]({members})")
        else:
            parts.append(node.stage.name)
    return ", ".join(parts)


def _validate_stage(item: Stage[Any]) -> None:
    # Definition objects stay mutable until the flow freezes them.
    item._validate()
    if item.executor == Backend.PROCESS:
        _require_picklable(item, f"stage {item.name!r}")
        return
    for job in item.iter_jobs():
        if job.executor == Backend.PROCESS:
            _require_picklable(job, f"stage {item.name!r} job {job.name!r}")


def _require_picklable(value: Any, label: str) -> None:
    try:
        pickle.dumps(value)
    except Exception as error:  # noqa: BLE001 - any pickling failure is a config error
        raise FlowConfigError(
            f"{label} uses the process executor but is not picklable/importable: {error}"
        ) from None