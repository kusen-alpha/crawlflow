"""Compiled Flow stage plan: validation, indexing, readiness and payload."""

from __future__ import annotations

import inspect
import pickle
from collections.abc import Collection
from dataclasses import dataclass
from typing import Any, cast

from .errors import FlowConfigError
from .stage import (
    Backend,
    Job,
    JobGroup,
    JobStep,
    Stage,
    StageGroup,
    _normalize_executor,
    as_stage,
    plan_items,
)
from .state import RunSnapshot, StageStatus


@dataclass(frozen=True)
class StageNode:
    """One stage plus the successor plan that runs after it."""

    stage: Stage[Any]
    then: tuple[StagePlanNode, ...] = ()


StagePlanNode = StageNode | StageGroup


class FlowPlan:
    """Immutable compiled plan tree for one :class:`Flow`.

    Owns everything derived from the raw ``entry`` / ``next_stages``
    definition: compilation, stage lookup, description, ready-stage
    calculation and the control-plane payload.
    """

    def __init__(
        self,
        *,
        flow_name: str,
        entry: Any,
        entry_executor: Backend | str | None = None,
    ) -> None:
        normalized = (
            Backend.THREAD
            if entry_executor is None
            else _normalize_executor(entry_executor)
        )
        root, stages = _compile_plan_tree(flow_name, entry)
        self._flow_name = flow_name
        self._entry_executor = normalized
        self._root = root
        self._stages = stages
        self._index = {
            stage.name: index for index, stage in enumerate(stages)
        }
        self._nodes = _index_nodes(root)
        _validate_environments(normalized, root)
        for stage in stages:
            stage.freeze()

    @property
    def entry_executor(self) -> Backend:
        return self._entry_executor

    @property
    def stages(self) -> tuple[Stage[Any], ...]:
        return self._stages

    def stage(self, name: str) -> Stage[Any]:
        try:
            return self._stages[self._index[name]]
        except KeyError:
            raise FlowConfigError(
                f"flow {self._flow_name!r} has no stage {name!r}"
            ) from None

    def index_of(self, name: str) -> int:
        try:
            return self._index[name]
        except KeyError:
            raise FlowConfigError(
                f"flow {self._flow_name!r} has no stage {name!r}"
            ) from None

    def describe(self) -> str:
        """Render the stage plan in execution order with successors."""
        lines = [
            f"flow {self._flow_name!r} "
            f"stages=({', '.join(stage.name for stage in self._stages)})"
        ]
        for stage in self._stages:
            node = self._nodes[stage.name]
            jobs = ", ".join(job.name for job in stage.iter_jobs())
            line = f"  {stage.name}  jobs=({jobs})"
            if node.then:
                line += f"  next=({_describe_nodes(node.then)})"
            lines.append(line)
        return "\n".join(lines)

    def ready(
        self, snapshot: RunSnapshot, running: Collection[str]
    ) -> list[tuple[str, StageGroup | None]]:
        """Stages whose predecessor plan is complete and that may start now."""
        ready: list[tuple[str, StageGroup | None]] = []

        def walk_plan(
            nodes: tuple[StagePlanNode, ...],
            out: list[tuple[str, StageGroup | None]],
            group: StageGroup | None,
        ) -> bool:
            return all(walk_node(node, out, group) for node in nodes)

        def walk_node(
            node: StagePlanNode,
            out: list[tuple[str, StageGroup | None]],
            group: StageGroup | None,
        ) -> bool:
            if isinstance(node, StageGroup):
                return walk_group(node, out)
            name = node.stage.name
            record = snapshot.stages[name]
            if record.status is StageStatus.SUCCEEDED:
                return walk_plan(node.then, out, group)
            if record.status is StageStatus.PENDING and name not in running:
                out.append((name, group))
            return False

        def walk_group(
            group: StageGroup, out: list[tuple[str, StageGroup | None]]
        ) -> bool:
            candidates: list[tuple[str, StageGroup | None]] = []
            complete = True
            for member in group.items:
                if not walk_node(member, candidates, group):
                    complete = False
            if complete:
                return True
            if group.max_workers is None:
                out.extend(candidates)
                return False
            running_count = sum(
                1
                for name in group_stage_names(group)
                if snapshot.stages[name].status is StageStatus.RUNNING
                or name in running
            )
            slots = max(0, group.max_workers - running_count)
            out.extend(candidates[:slots])
            return False

        walk_plan((self._root,), ready, None)
        return ready

    def payload(self) -> dict[str, Any]:
        """JSON-compatible payload for the control-plane plan endpoint."""
        return {
            "flow": self._flow_name,
            "entry": self._stages[0].name,
            "entry_executor": self._entry_executor.value,
            "stages": [_stage_plan_payload(stage) for stage in self._stages],
            "plan": _stage_plan_node(self._root),
        }


def group_stage_names(group: StageGroup) -> list[str]:
    """Every stage name contained in a compiled stage group, in plan order."""
    names: list[str] = []

    def walk(nodes: tuple[StagePlanNode, ...]) -> None:
        for node in nodes:
            if isinstance(node, StageGroup):
                walk(node.items)
            else:
                names.append(node.stage.name)
                walk(node.then)

    walk(group.items)
    return names


def _compile_plan_tree(
    flow_name: str, entry: Any
) -> tuple[StageNode, tuple[Stage[Any], ...]]:
    stages: list[Stage[Any]] = []
    seen_ids: set[int] = set()
    seen_names: set[str] = set()
    root = _compile_stage(flow_name, entry, stages, seen_ids, seen_names)
    return root, tuple(stages)


def _compile_stage(
    flow_name: str,
    item: Any,
    stages: list[Stage[Any]],
    seen_ids: set[int],
    seen_names: set[str],
) -> StageNode:
    stage = as_stage(item)
    # Definition objects stay mutable until the plan freezes them.
    stage._validate()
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
            group = StageGroup(
                tuple(
                    _compile_stage(
                        flow_name, item, stages, seen_ids, seen_names
                    )
                    for item in entry.items
                ),
                entry.max_workers,
                entry.executor,
            )
            nodes.append(group)
        else:
            nodes.append(
                _compile_stage(flow_name, entry, stages, seen_ids, seen_names)
            )
    return tuple(nodes)


def _index_nodes(root: StageNode) -> dict[str, StageNode]:
    index: dict[str, StageNode] = {}

    def walk(nodes: tuple[StagePlanNode, ...]) -> None:
        for node in nodes:
            if isinstance(node, StageGroup):
                walk(node.items)
            else:
                index[node.stage.name] = node
                walk(node.then)

    walk((root,))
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


def _validate_environments(entry_executor: Backend, root: StageNode) -> None:
    _validate_stage_env(root.stage, entry_executor)
    _validate_plan_env(root.then, Backend.THREAD)


def _validate_plan_env(nodes: tuple[StagePlanNode, ...], env: Backend) -> None:
    for node in nodes:
        if isinstance(node, StageGroup):
            if env == Backend.PROCESS and node.executor == Backend.PROCESS:
                raise FlowConfigError(
                    "nested process parallel group is not supported"
                )
            _validate_plan_env(node.items, node.executor)
        else:
            _validate_stage_env(node.stage, env)
            _validate_plan_env(node.then, env)


def _validate_stage_env(stage: Stage[Any], env: Backend) -> None:
    if env == Backend.PROCESS:
        for step in plan_items(stage.jobs):
            if isinstance(step, JobGroup) and step.executor == Backend.PROCESS:
                raise FlowConfigError(
                    f"stage {stage.name!r} runs in a process environment; "
                    "nested process parallel group is not supported"
                )
        _require_picklable(stage, f"stage {stage.name!r}")
        return
    for step in plan_items(stage.jobs):
        if isinstance(step, JobGroup) and step.executor == Backend.PROCESS:
            for job in step.items:
                _require_picklable(job, f"stage {stage.name!r} job {job.name!r}")


def _require_picklable(value: Any, label: str) -> None:
    try:
        pickle.dumps(value)
    except Exception as error:  # noqa: BLE001 - any pickling failure is a config error
        raise FlowConfigError(
            f"{label} uses the process executor but is not picklable/importable: {error}"
        ) from None


def _stage_plan_payload(stage: Stage[Any]) -> dict[str, Any]:
    steps = cast("tuple[JobStep, ...]", stage.jobs)
    return {
        "name": stage.name,
        "description": stage.description,
        "jobs": [_job_step_payload(step) for step in steps],
    }


def _job_plan_payload(job: Job[Any]) -> dict[str, Any]:
    return {
        "type": "job",
        "name": job.name,
        "description": job.description,
        "timeout": job.timeout,
        "on_error": job.on_error.value,
        "is_async": job.is_async,
        "retry": {
            "max_attempts": job.retry.max_attempts,
            "backoff": job.retry.backoff,
        },
    }


def _job_step_payload(step: JobStep) -> dict[str, Any]:
    if isinstance(step, JobGroup):
        return {
            "type": "parallel",
            "max_workers": step.max_workers,
            "executor": step.executor.value,
            "jobs": [_job_plan_payload(job) for job in step.items],
        }
    return _job_plan_payload(step)


def _stage_plan_node(node: StagePlanNode) -> dict[str, Any]:
    if isinstance(node, StageGroup):
        return {
            "type": "parallel",
            "max_workers": node.max_workers,
            "executor": node.executor.value,
            "items": [_stage_plan_node(item) for item in node.items],
        }
    return {
        "type": "stage",
        "name": node.stage.name,
        "description": node.stage.description,
        "then": [_stage_plan_node(child) for child in node.then],
    }
