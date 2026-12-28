"""Flow definition: an entry stage plus a serial/parallel successor plan."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Generic

from .context import S
from .coordinator import Policy
from .errors import FlowConfigError
from .plan import FlowPlan
from .stage import Backend, Hooks, Stage
from .state import RunSnapshot, StateStore

if TYPE_CHECKING:
    from .engine import Engine
    from .executor import Executor
    from .resources import ResourceScope

StageInput = Stage[Any] | type[Stage[Any]]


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
        entry_executor: Backend | str | None = None,
    ) -> None:
        if not isinstance(name, str) or not name.strip():
            raise FlowConfigError("flow name must be a non-empty string")
        if hooks is not None and not isinstance(hooks, Hooks):
            raise FlowConfigError(f"flow {name!r} hooks must be a Hooks instance")
        for policy in policies:
            if not isinstance(policy, Policy):
                raise FlowConfigError(f"flow {name!r} policies must be Policy instances")
        flow_hooks: Hooks[RunSnapshot] = hooks if hooks is not None else Hooks()
        flow_hooks.validate(f"flow {name!r}")
        plan = FlowPlan(
            flow_name=name,
            entry=entry,
            entry_executor=entry_executor,
        )
        self._name = name
        self._plan = plan
        self._policies: tuple[Policy, ...] = tuple(policies)
        self._hooks = flow_hooks

    @property
    def name(self) -> str:
        return self._name

    @property
    def entry_executor(self) -> Backend:
        return self._plan.entry_executor

    @property
    def plan(self) -> FlowPlan:
        return self._plan

    @property
    def stages(self) -> tuple[Stage[Any], ...]:
        return self._plan.stages

    @property
    def policies(self) -> tuple[Policy, ...]:
        return self._policies

    @property
    def hooks(self) -> Hooks[RunSnapshot]:
        return self._hooks

    def stage(self, name: str) -> Stage[Any]:
        return self._plan.stage(name)

    def index_of(self, name: str) -> int:
        return self._plan.index_of(name)

    def describe(self) -> str:
        """Render the stage plan in execution order with successors."""
        return self._plan.describe()

    def build(
        self,
        *,
        store: StateStore,
        executor: Executor | None = None,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] | None = None,
        run_lease: float | None = 30.0,
        defer_retries: bool = False,
        app_scope: ResourceScope | None = None,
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
            app_scope=app_scope,
        )
