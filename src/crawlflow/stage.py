"""Job and Stage definitions.

A :class:`Stage` is an ordered plan of :class:`Job` steps. A plain ``Job`` runs
after the previous step; :func:`parallel` groups Jobs that may run concurrently,
capped by the group's ``max_workers``. ``Stage.next_stages`` is a successor plan
written the same way: a sequence runs serially, a ``parallel(...)`` group runs
concurrently, capped by its own ``max_workers``. ``@stage`` builds a Stage with
a single Job, so the 0.3 shape of a stage stays available for simple steps.
"""

from __future__ import annotations

import inspect
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any, Generic, TypeVar

from .context import Context, S
from .coordinator import Policy
from .errors import FlowConfigError


class OnError(str, Enum):
    ABORT = "abort"
    SKIP = "skip"


class Backend(str, Enum):
    THREAD = "thread"
    PROCESS = "process"


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 1
    backoff: float = 0.0

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.backoff < 0:
            raise ValueError("backoff must be >= 0")


JobCallable = Callable[[Context[Any]], Any]
P = TypeVar("P")
T = TypeVar("T")

_HOOK_KINDS = ("start", "end", "error")
_HOOK_ARITY = {"start": 1, "end": 1, "error": 2}


class Hooks(Generic[P]):
    """Ordered lifecycle listeners for one flow, stage or job.

    Register any number of callables per event with the decorator methods::

        hooks = Hooks()

        @hooks.on_start
        def before(ctx: Context[Any]) -> None: ...

        @hooks.on_error
        def failed(ctx: Context[Any], error: BaseException) -> None: ...

    Listeners run in registration order. Hooks stay mutable at runtime:
    ``add``/``remove``/``clear`` only affect later triggers, never a trigger
    already in flight.
    """

    def __init__(
        self,
        *,
        on_start: Callable[[P], Any] | Sequence[Callable[[P], Any]] | None = None,
        on_end: Callable[[P], Any] | Sequence[Callable[[P], Any]] | None = None,
        on_error: Callable[[P, BaseException], Any]
        | Sequence[Callable[[P, BaseException], Any]]
        | None = None,
    ) -> None:
        self._callbacks: dict[str, tuple[Callable[..., Any], ...]] = {
            kind: () for kind in _HOOK_KINDS
        }
        self._lock = threading.Lock()
        for kind, value in (
            ("start", on_start),
            ("end", on_end),
            ("error", on_error),
        ):
            for fn in _normalize_listeners(kind, value):
                self._register(kind, fn)

    def on_start(self, fn: Callable[[P], Any]) -> Callable[[P], Any]:
        self._register("start", fn)
        return fn

    def on_end(self, fn: Callable[[P], Any]) -> Callable[[P], Any]:
        self._register("end", fn)
        return fn

    def on_error(
        self, fn: Callable[[P, BaseException], Any]
    ) -> Callable[[P, BaseException], Any]:
        self._register("error", fn)
        return fn

    def remove(self, kind: str, fn: Callable[..., Any]) -> None:
        _validate_kind(kind)
        with self._lock:
            current = self._callbacks[kind]
            if fn not in current:
                return
            self._callbacks[kind] = tuple(item for item in current if item != fn)

    def clear(self, kind: str | None = None) -> None:
        kinds = _HOOK_KINDS if kind is None else (_validate_kind(kind),)
        with self._lock:
            for item in kinds:
                self._callbacks[item] = ()

    def _register(self, kind: str, fn: Callable[..., Any]) -> None:
        if not callable(fn):
            raise FlowConfigError(f"on_{kind} hook must be callable")
        with self._lock:
            current = self._callbacks[kind]
            if fn in current:
                raise FlowConfigError(f"on_{kind} hook is already registered")
            self._callbacks[kind] = (*current, fn)

    def _get(self, kind: str) -> tuple[Callable[..., Any], ...]:
        _validate_kind(kind)
        with self._lock:
            return self._callbacks[kind]

    def _replace(self, kind: str, listeners: tuple[Callable[..., Any], ...]) -> None:
        with self._lock:
            self._callbacks[kind] = listeners

    def _items(self) -> tuple[tuple[str, Callable[..., Any]], ...]:
        with self._lock:
            return tuple(
                (kind, fn)
                for kind in _HOOK_KINDS
                for fn in self._callbacks[kind]
            )

    def __getstate__(self) -> dict[str, Any]:
        with self._lock:
            return {"callbacks": dict(self._callbacks)}

    def __setstate__(self, state: dict[str, Any]) -> None:
        self._callbacks = dict(state["callbacks"])
        self._lock = threading.Lock()

    def copy(self) -> Hooks[P]:
        with self._lock:
            callbacks = dict(self._callbacks)
        clone: Hooks[P] = Hooks.__new__(Hooks)
        clone._callbacks = callbacks
        clone._lock = threading.Lock()
        return clone

    def validate(self, label: str = "") -> None:
        """Reject listeners whose signature cannot accept the hook arguments."""
        prefix = f"{label} " if label else ""
        for kind, fn in self._items():
            _validate_callable(fn, _HOOK_ARITY[kind], f"{prefix}on_{kind} hook")


def _validate_kind(kind: str) -> str:
    if kind not in _HOOK_KINDS:
        raise FlowConfigError(
            f"unknown hook kind {kind!r}; expected one of {', '.join(_HOOK_KINDS)}"
        )
    return kind


def _normalize_listeners(
    kind: str, value: Any
) -> tuple[Callable[..., Any], ...]:
    if value is None:
        return ()
    if callable(value):
        return (value,)
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        listeners = tuple(value)
        for fn in listeners:
            if not callable(fn):
                raise FlowConfigError(f"on_{kind} hook must be callable")
        return listeners
    raise FlowConfigError(f"on_{kind} hook must be callable or a sequence of callables")


def _validate_callable(fn: Any, arity: int, label: str) -> None:
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        return
    if _binds(signature, arity):
        return
    params = tuple(signature.parameters.values())
    if (
        len(params) > arity
        and params[0].name == "self"
        and _binds(signature, arity + 1)
    ):
        # Class-body methods are still unbound when the definition is built;
        # binding drops ``self`` and Flow re-validates the bound form.
        return
    raise FlowConfigError(f"{label} must accept {arity} argument(s)")


def _binds(signature: inspect.Signature, arity: int) -> bool:
    try:
        signature.bind(*([object()] * arity))
    except TypeError:
        return False
    return True


def _normalize_executor(value: Backend | str) -> Backend:
    try:
        return Backend(value)
    except ValueError as error:
        raise FlowConfigError("executor must be 'thread' or 'process'") from error


def _is_owner_method(cls: type[Any], fn: Any) -> bool:
    if not inspect.isfunction(fn):
        return False
    code = fn.__code__
    if code.co_argcount < 1 or code.co_varnames[0] != "self":
        return False
    for base in cls.__mro__:
        if base.__dict__.get(fn.__name__) is fn:
            return True
        if fn.__qualname__ == f"{base.__qualname__}.{fn.__name__}":
            return True
    return False


def _bind_callable(cls: type[Any], owner: Any, fn: Any) -> Any:
    if _is_owner_method(cls, fn):
        return fn.__get__(owner, cls)
    return fn


def _bind_hooks(cls: type[Any], owner: Any, hooks: Any) -> Any:
    if not isinstance(hooks, Hooks):
        return hooks
    rebound = hooks.copy()
    for kind in _HOOK_KINDS:
        listeners = hooks._get(kind)
        bound = tuple(
            fn.__get__(owner, cls) if _is_owner_method(cls, fn) else fn
            for fn in listeners
        )
        if bound != listeners:
            rebound._replace(kind, bound)
    return rebound


class Job(Generic[S]):
    """One leaf execution unit inside a stage.

    ``on_error="skip"`` lets a failure be recorded while the stage continues.
    Both plain and ``async def`` callables are supported.
    """

    def __init__(
        self,
        fn: Callable[[Context[S]], Any],
        *,
        name: str | None = None,
        timeout: float | None = None,
        retry: RetryPolicy | None = None,
        on_error: OnError | str = OnError.ABORT,
        hooks: Hooks[Context[S]] | None = None,
        executor: Backend | str | None = None,
    ) -> None:
        if isinstance(fn, classmethod):
            raise FlowConfigError(
                "classmethod jobs are not supported; use a plain method or a staticmethod"
            )
        self._static = isinstance(fn, staticmethod)
        if isinstance(fn, staticmethod):
            fn = fn.__func__
        self._fn = fn
        self.name = name if name is not None else getattr(fn, "__name__", "")
        self.timeout = timeout
        self.retry = retry if retry is not None else RetryPolicy()
        try:
            self.on_error = OnError(on_error)
        except ValueError as error:
            raise FlowConfigError(
                f"job {self.name!r} has invalid on_error {on_error!r}"
            ) from error
        self.hooks: Hooks[Context[S]] = hooks if hooks is not None else Hooks()
        self.executor = None if executor is None else _normalize_executor(executor)
        self._is_async = inspect.iscoroutinefunction(fn)
        self._validate()

    def _bind(self, cls: type[Any], owner: Any) -> Job[S]:
        fn = self._fn if self._static else _bind_callable(cls, owner, self._fn)
        hooks = _bind_hooks(cls, owner, self.hooks)
        rebound = Job(
            fn,
            name=self.name,
            timeout=self.timeout,
            retry=self.retry,
            on_error=self.on_error,
            hooks=hooks,
            executor=self.executor,
        )
        rebound._static = self._static
        rebound._is_async = self._is_async
        return rebound

    def _validate(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise FlowConfigError("job must have a non-empty name")
        if self.timeout is not None and self.timeout <= 0:
            raise FlowConfigError("timeout must be positive")
        if not isinstance(self.retry, RetryPolicy):
            raise FlowConfigError("retry must be a RetryPolicy")
        if not isinstance(self.on_error, OnError):
            raise FlowConfigError("on_error must be OnError")
        if self.executor is not None:
            _normalize_executor(self.executor)
        if not isinstance(self.hooks, Hooks):
            raise FlowConfigError("hooks must be a Hooks instance")
        self.hooks.validate()
        _validate_callable(self._fn, 1, "job")

    def run(self, ctx: Context[S]) -> Any:
        return self._fn(ctx)

    @property
    def is_async(self) -> bool:
        return self._is_async

    def __repr__(self) -> str:
        return f"Job({self.name!r})"


def _validate_workers(value: int | None) -> None:
    """Reject anything but ``None`` or a positive, non-``bool`` integer."""
    if value is None:
        return
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise FlowConfigError("max_workers must be a positive integer")


@dataclass(frozen=True)
class Group(Generic[T]):
    """Entries that may run concurrently, capped by ``max_workers``."""

    items: tuple[T, ...]
    max_workers: int | None = None

    def __post_init__(self) -> None:
        if not self.items:
            raise FlowConfigError("parallel group requires at least one entry")
        _validate_workers(self.max_workers)


class JobGroup(Group[Job[Any]]):
    """Jobs that may run concurrently.

    ``max_workers=None`` starts every job at once; a positive integer caps how
    many run at the same time, and ``1`` degrades the group to declaration
    order.
    """


class StageGroup(Group[Any]):
    """Successor stages that may run concurrently.

    ``max_workers`` has the same meaning as on :class:`JobGroup`. Entries are
    normalized to ``StageNode`` instances by :class:`Flow`.
    """


JobStep = Job[Any] | JobGroup
JobPlan = JobStep | Sequence[JobStep]


def plan_items(plan: Any) -> tuple[Any, ...]:
    """Normalize a single entry, a group or a sequence into a tuple."""
    if isinstance(plan, Group):
        return (plan,)
    if isinstance(plan, (list, tuple)):
        return tuple(plan)
    return (plan,)


def job(
    *,
    name: str | None = None,
    timeout: float | None = None,
    retry: RetryPolicy | None = None,
    on_error: OnError | str = OnError.ABORT,
    hooks: Hooks[Context[Any]] | None = None,
    executor: Backend | str | None = None,
) -> Callable[[JobCallable], Job[Any]]:
    """Decorator form for defining a job from a function."""

    def decorate(fn: JobCallable) -> Job[Any]:
        return Job(
            fn,
            name=name,
            timeout=timeout,
            retry=retry,
            on_error=on_error,
            hooks=hooks,
            executor=executor,
        )

    return decorate


def parallel(
    *items: Job[Any] | NextStage, max_workers: int | None = None
) -> JobGroup | StageGroup:
    """Group entries so they may execute concurrently.

    Passing only :class:`Job` instances builds a :class:`JobGroup`. Passing
    only stage definitions (instances, classes or callables) builds a
    :class:`StageGroup`. Mixing the two is rejected. ``max_workers=None``
    starts every entry at once; a positive integer caps concurrency, and ``1``
    serializes the group in declaration order.
    """
    if not items:
        raise FlowConfigError("parallel() requires at least one entry")
    _validate_workers(max_workers)
    job_items = tuple(item for item in items if isinstance(item, Job))
    if len(job_items) == len(items):
        return JobGroup(job_items, max_workers)
    if job_items:
        raise FlowConfigError("parallel() cannot mix Job and Stage entries")
    for item in items:
        is_stage = (
            isinstance(item, Stage)
            or (isinstance(item, type) and issubclass(item, Stage))
            or (callable(item) and not isinstance(item, type))
        )
        if not is_stage:
            raise FlowConfigError(
                f"parallel() accepts Job instances or stage definitions, got {item!r}"
            )
    return StageGroup(tuple(items), max_workers)


def _bind_step(cls: type[Any], owner: Any, step: Any) -> Any:
    if isinstance(step, JobGroup):
        return JobGroup(
            tuple(_bind_job(cls, owner, job) for job in step.items),
            step.max_workers,
        )
    return _bind_job(cls, owner, step)


def _bind_job(cls: type[Any], owner: Any, job: Any) -> Any:
    if not isinstance(job, Job):
        return job
    return job._bind(cls, owner)


class Stage(Generic[S]):
    """A coarse-grained business step, expressed as an ordered Job plan."""

    name: str = ""
    #: Coordination policies acquired around this stage's own execution.
    policies: tuple[Policy, ...] = ()
    #: Execution backend for the whole stage attempt.
    executor: Backend = Backend.THREAD
    #: Ordered Job plan: a Job is serial, a JobGroup may run concurrently
    #: (see :func:`parallel`). A single step may be written directly; multiple
    #: steps use a sequence.
    jobs: JobPlan = ()
    #: Lifecycle callbacks for the stage. Bind methods of the stage class in
    #: the class body, or pass a preconfigured ``Hooks`` object.
    hooks: Hooks[Context[Any]] | None = None
    #: Successor plan, written like ``jobs``: a sequence runs serially and
    #: ``parallel(...)`` runs concurrently. A single stage may be written
    #: directly; leaves leave it empty. Must be a value, not a method.
    next_stages: NextStagePlan = ()
    _frozen: bool = False

    def __init__(
        self,
        *,
        name: str | None = None,
        jobs: JobPlan | None = None,
        policies: tuple[Policy, ...] | None = None,
        hooks: Hooks[Context[Any]] | None = None,
        executor: Backend | str | None = None,
    ) -> None:
        if name is not None:
            self.name = name
        if jobs is not None:
            self.jobs = jobs
        if policies is not None:
            self.policies = policies
        if hooks is not None:
            self.hooks = hooks
        if executor is not None:
            self.executor = _normalize_executor(executor)
        configured = self.hooks if self.hooks is not None else Hooks()
        if not isinstance(configured, Hooks):
            raise FlowConfigError(f"stage {self.name!r} hooks must be a Hooks instance")
        self.jobs = tuple(
            _bind_step(type(self), self, step) for step in plan_items(self.jobs)
        )
        self.hooks = _bind_hooks(type(self), self, configured)
        self.executor = _normalize_executor(self.executor)
        self._validate()

    def __setattr__(self, name: str, value: Any) -> None:
        if getattr(self, "_frozen", False):
            raise FlowConfigError(
                f"stage {self.name!r} is frozen after Flow construction"
            )
        object.__setattr__(self, name, value)

    def freeze(self) -> None:
        """Make the stage attributes read-only after Flow construction."""
        if self._frozen:
            return
        object.__setattr__(self, "_frozen", True)

    def _validate(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise FlowConfigError(f"stage {self!r} must have a non-empty name")
        _normalize_executor(self.executor)
        if not isinstance(self.policies, tuple) or not all(
            isinstance(policy, Policy) for policy in self.policies
        ):
            raise FlowConfigError(
                f"stage {self.name!r} policies must be a tuple of Policy instances"
            )
        if not isinstance(self.hooks, Hooks):
            raise FlowConfigError(
                f"stage {self.name!r} hooks must be a Hooks instance"
            )
        self.hooks.validate(f"stage {self.name!r}")
        self._validate_jobs()

    def _validate_jobs(self) -> None:
        if not isinstance(self.jobs, tuple) or not self.jobs:
            raise FlowConfigError(f"stage {self.name!r} requires at least one job")
        seen: set[str] = set()
        for step in self.jobs:
            if isinstance(step, JobGroup):
                jobs: tuple[Any, ...] = step.items
            elif isinstance(step, Job):
                jobs = (step,)
            else:
                raise FlowConfigError(
                    f"stage {self.name!r} jobs must contain Job or JobGroup entries"
                )
            for job in jobs:
                if not isinstance(job, Job):
                    raise FlowConfigError(
                        f"stage {self.name!r} parallel groups must contain Job instances"
                    )
                if job.name in seen:
                    raise FlowConfigError(
                        f"stage {self.name!r} has duplicate job name {job.name!r}"
                    )
                seen.add(job.name)
                job._validate()
                if self.executor == Backend.PROCESS and job.executor == Backend.PROCESS:
                    raise FlowConfigError(
                        f"stage {self.name!r} already uses the process executor; "
                        f"nested process job {job.name!r} is not supported"
                    )

    def iter_jobs(self) -> tuple[Job[Any], ...]:
        """Every job of the plan in declaration order."""
        return tuple(
            job
            for step in plan_items(self.jobs)
            for job in (step.items if isinstance(step, JobGroup) else (step,))
        )


NextStage = Stage[Any] | type[Stage[Any]] | Callable[[Context[Any]], Any]
NextStagePlan = NextStage | StageGroup | Sequence[NextStage | StageGroup]


class FunctionStage(Stage[Any]):
    """Adapter that turns a single callable into a one-job stage."""

    def __init__(
        self,
        fn: JobCallable,
        *,
        name: str | None = None,
        policies: tuple[Policy, ...] = (),
        hooks: Hooks[Context[Any]] | None = None,
        executor: Backend | str = Backend.THREAD,
    ) -> None:
        resolved = name if name is not None else getattr(fn, "__name__", "")
        super().__init__(
            name=resolved,
            jobs=(Job(fn, name=resolved),),
            policies=policies,
            hooks=hooks,
            executor=executor,
        )


def stage(
    *,
    name: str | None = None,
    policies: tuple[Policy, ...] = (),
    hooks: Hooks[Context[Any]] | None = None,
    executor: Backend | str = Backend.THREAD,
) -> Callable[[JobCallable], FunctionStage]:
    """Decorator form for defining a single-job stage from a function."""

    def decorate(fn: JobCallable) -> FunctionStage:
        return FunctionStage(
            fn,
            name=name,
            policies=policies,
            hooks=hooks,
            executor=executor,
        )

    return decorate


def as_stage(item: Any) -> Stage[Any]:
    """Normalize a stage instance, stage class or plain callable into a stage."""
    if isinstance(item, Stage):
        return item
    if isinstance(item, type) and issubclass(item, Stage):
        return item()
    if callable(item):
        return FunctionStage(item)
    raise FlowConfigError(f"cannot use {item!r} as a stage")
