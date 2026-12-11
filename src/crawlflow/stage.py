"""Job and Stage definitions.

A :class:`Stage` is an ordered plan of :class:`Job` steps. A plain ``Job`` runs
after the previous step; :func:`parallel` groups Jobs that may run concurrently
(bounded by ``Stage.concurrency``). ``@stage`` builds a Stage with a single Job,
so the 0.3 shape of a stage stays available for simple steps.
"""

from __future__ import annotations

import inspect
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

_HOOK_KINDS = ("start", "end", "error")


class Hooks(Generic[P]):
    """Lifecycle callbacks for one flow, stage or job.

    Register one callable per event with the decorator methods::

        hooks = Hooks()

        @hooks.on_start
        def before(ctx: Context[Any]) -> None: ...

        @hooks.on_error
        def failed(ctx: Context[Any], error: BaseException) -> None: ...

    A :class:`Flow` freezes every reachable ``Hooks`` object when it is built:
    registering afterwards raises :class:`FlowConfigError`.
    """

    def __init__(
        self,
        *,
        on_start: Callable[[P], Any] | None = None,
        on_end: Callable[[P], Any] | None = None,
        on_error: Callable[[P, BaseException], Any] | None = None,
        strict: bool = False,
    ) -> None:
        self._callbacks: dict[str, Callable[..., Any]] = {}
        self._frozen = False
        self._strict = strict
        if on_start is not None:
            self.on_start(on_start)
        if on_end is not None:
            self.on_end(on_end)
        if on_error is not None:
            self.on_error(on_error)

    @property
    def strict(self) -> bool:
        return self._strict

    @strict.setter
    def strict(self, value: bool) -> None:
        if self._frozen:
            raise FlowConfigError("hooks are frozen after Flow construction")
        self._strict = value

    def on_start(self, fn: Callable[[P], Any]) -> Callable[[P], Any]:
        self._register("start", fn)
        return fn

    def on_end(self, fn: Callable[[P], Any]) -> Callable[[P], Any]:
        self._register("end", fn)
        return fn

    def on_error(self, fn: Callable[[P, BaseException], Any]) -> Callable[[P, BaseException], Any]:
        self._register("error", fn)
        return fn

    def _register(self, kind: str, fn: Callable[..., Any]) -> None:
        if self._frozen:
            raise FlowConfigError(f"hooks are frozen; cannot register on_{kind}")
        if not callable(fn):
            raise FlowConfigError(f"on_{kind} hook must be callable")
        if kind in self._callbacks:
            raise FlowConfigError(f"on_{kind} hook is already registered")
        self._callbacks[kind] = fn

    def _get(self, kind: str) -> Callable[..., Any] | None:
        return self._callbacks.get(kind)

    def _items(self) -> tuple[tuple[str, Callable[..., Any]], ...]:
        return tuple(self._callbacks.items())

    def copy(self) -> Hooks[P]:
        clone: Hooks[P] = Hooks(strict=self._strict)
        clone._callbacks = dict(self._callbacks)
        return clone

    def freeze(self) -> None:
        object.__setattr__(self, "_frozen", True)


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
    changed = False
    for kind in _HOOK_KINDS:
        fn = hooks._get(kind)
        if fn is None or not _is_owner_method(cls, fn):
            continue
        if not changed:
            hooks = hooks.copy()
            changed = True
        hooks._callbacks[kind] = fn.__get__(owner, cls)
    return hooks


class Job(Generic[S]):
    """One leaf execution unit inside a stage.

    ``required=False`` lets a failure be recorded while the stage continues.
    Both plain and ``async def`` callables are supported.
    """

    def __init__(
        self,
        fn: Callable[[Context[S]], Any],
        *,
        name: str | None = None,
        timeout: float | None = None,
        retry: RetryPolicy | None = None,
        required: bool = True,
        hooks: Hooks[Context[S]] | None = None,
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
        self.required = required
        self.hooks: Hooks[Context[S]] = hooks if hooks is not None else Hooks()
        self._is_async = inspect.iscoroutinefunction(fn)

    def _bind(self, cls: type[Any], owner: Any) -> Job[S]:
        fn = self._fn if self._static else _bind_callable(cls, owner, self._fn)
        hooks = _bind_hooks(cls, owner, self.hooks)
        if fn is self._fn and hooks is self.hooks:
            return self
        rebound = Job(
            fn,
            name=self.name,
            timeout=self.timeout,
            retry=self.retry,
            required=self.required,
            hooks=hooks,
        )
        rebound._static = self._static
        rebound._is_async = self._is_async
        return rebound

    def run(self, ctx: Context[S]) -> Any:
        return self._fn(ctx)

    @property
    def is_async(self) -> bool:
        return self._is_async

    def __repr__(self) -> str:
        return f"Job({self.name!r})"


@dataclass(frozen=True)
class ParallelGroup:
    """Jobs that may run concurrently, capped by ``Stage.concurrency``."""

    jobs: tuple[Job[Any], ...]


JobStep = Job[Any] | ParallelGroup
JobPlan = JobStep | Sequence[JobStep]


def _as_job_steps(plan: JobPlan) -> tuple[JobStep, ...]:
    if isinstance(plan, (Job, ParallelGroup)):
        return (plan,)
    return tuple(plan)


def job(
    *,
    name: str | None = None,
    timeout: float | None = None,
    retry: RetryPolicy | None = None,
    required: bool = True,
    hooks: Hooks[Context[Any]] | None = None,
) -> Callable[[JobCallable], Job[Any]]:
    """Decorator form for defining a job from a function."""

    def decorate(fn: JobCallable) -> Job[Any]:
        return Job(
            fn,
            name=name,
            timeout=timeout,
            retry=retry,
            required=required,
            hooks=hooks,
        )

    return decorate


def parallel(*jobs: Job[Any]) -> ParallelGroup:
    """Group jobs so they may execute concurrently (still capped by concurrency)."""
    if not jobs:
        raise FlowConfigError("parallel() requires at least one job")
    for item in jobs:
        if not isinstance(item, Job):
            raise FlowConfigError(f"parallel() accepts Job instances, got {item!r}")
    return ParallelGroup(tuple(jobs))


def _bind_step(cls: type[Any], owner: Any, step: Any) -> Any:
    if isinstance(step, ParallelGroup):
        return ParallelGroup(tuple(_bind_job(cls, owner, job) for job in step.jobs))
    return _bind_job(cls, owner, step)


def _bind_job(cls: type[Any], owner: Any, job: Any) -> Any:
    if not isinstance(job, Job):
        return job
    return job._bind(cls, owner)


class Stage(Generic[S]):
    """A coarse-grained business step, expressed as an ordered Job plan."""

    name: str = ""
    timeout: float | None = None
    on_error: OnError = OnError.ABORT
    retry: RetryPolicy = RetryPolicy()
    #: Stages that may start once this one succeeds. Declaration order carries
    #: no meaning: ordering comes from these edges only. Unreachable stages are
    #: listed by ``Flow.describe()`` as unused and never execute.
    next_stages: tuple[str, ...] = ()
    #: Cap on how many ``next_stages`` may run concurrently within one run.
    #: The flow derives a per-run coordination policy from it.
    next_limit: int | None = None
    #: Coordination policies acquired around this stage's own execution.
    policies: tuple[Policy, ...] = ()
    #: Coordination policies acquired around each sub-run this stage starts.
    sub_run_policies: tuple[Policy, ...] = ()
    #: Upper bound on concurrent jobs inside one ``parallel`` group.
    concurrency: int = 1
    #: Persist the stage working copy and skip succeeded jobs on every rerun.
    retry_unfinished: bool = True
    #: Ordered Job plan: a Job is serial, a ParallelGroup may run concurrently.
    #: A single step may be written directly; multiple steps use a sequence.
    jobs: JobPlan = ()
    #: Lifecycle callbacks for every attempt of this stage. Bind methods of the
    #: stage class in the class body, or pass a preconfigured ``Hooks`` object.
    hooks: Hooks[Context[Any]] | None = None
    _frozen: bool = False

    def __init__(
        self,
        *,
        name: str | None = None,
        jobs: JobPlan | None = None,
        timeout: float | None = None,
        on_error: OnError | str | None = None,
        retry: RetryPolicy | None = None,
        next_stages: tuple[str, ...] | None = None,
        next_limit: int | None = None,
        policies: tuple[Policy, ...] | None = None,
        sub_run_policies: tuple[Policy, ...] | None = None,
        concurrency: int | None = None,
        retry_unfinished: bool | None = None,
        hooks: Hooks[Context[Any]] | None = None,
    ) -> None:
        if name is not None:
            self.name = name
        if jobs is not None:
            self.jobs = jobs
        if timeout is not None:
            self.timeout = timeout
        if on_error is not None:
            self.on_error = OnError(on_error)
        if retry is not None:
            self.retry = retry
        if next_stages is not None:
            self.next_stages = next_stages
        if next_limit is not None:
            self.next_limit = next_limit
        if policies is not None:
            self.policies = policies
        if sub_run_policies is not None:
            self.sub_run_policies = sub_run_policies
        if concurrency is not None:
            self.concurrency = concurrency
        if retry_unfinished is not None:
            self.retry_unfinished = retry_unfinished
        if hooks is not None:
            self.hooks = hooks
        configured = self.hooks if self.hooks is not None else Hooks()
        if not isinstance(configured, Hooks):
            raise FlowConfigError(f"stage {self.name!r} hooks must be a Hooks instance")
        self.jobs = tuple(
            _bind_step(type(self), self, step) for step in _as_job_steps(self.jobs)
        )
        self.hooks = _bind_hooks(type(self), self, configured.copy())

    def __setattr__(self, name: str, value: Any) -> None:
        if getattr(self, "_frozen", False):
            raise FlowConfigError(
                f"stage {self.name!r} is frozen after Flow construction"
            )
        object.__setattr__(self, name, value)

    def freeze(self) -> None:
        """Make the stage read-only and stop accepting hook registrations."""
        if self._frozen:
            return
        if self.hooks is not None:
            self.hooks.freeze()
        for job in self.iter_jobs():
            job.hooks.freeze()
        object.__setattr__(self, "_frozen", True)

    def iter_jobs(self) -> tuple[Job[Any], ...]:
        """Every job of the plan in declaration order."""
        return tuple(
            job
            for step in _as_job_steps(self.jobs)
            for job in (step.jobs if isinstance(step, ParallelGroup) else (step,))
        )


class FunctionStage(Stage[Any]):
    """Adapter that turns a single callable into a one-job stage."""

    def __init__(
        self,
        fn: JobCallable,
        *,
        name: str | None = None,
        timeout: float | None = None,
        on_error: OnError | str = OnError.ABORT,
        retry: RetryPolicy | None = None,
        next_stages: tuple[str, ...] = (),
        next_limit: int | None = None,
        policies: tuple[Policy, ...] = (),
        sub_run_policies: tuple[Policy, ...] = (),
        hooks: Hooks[Context[Any]] | None = None,
    ) -> None:
        resolved = name if name is not None else getattr(fn, "__name__", "")
        super().__init__(
            name=resolved,
            jobs=(Job(fn, name=resolved),),
            timeout=timeout,
            on_error=on_error,
            retry=retry,
            next_stages=next_stages,
            next_limit=next_limit,
            policies=policies,
            sub_run_policies=sub_run_policies,
            hooks=hooks,
        )


def stage(
    *,
    name: str | None = None,
    timeout: float | None = None,
    on_error: OnError | str = OnError.ABORT,
    retry: RetryPolicy | None = None,
    next_stages: tuple[str, ...] = (),
    next_limit: int | None = None,
    policies: tuple[Policy, ...] = (),
    sub_run_policies: tuple[Policy, ...] = (),
    hooks: Hooks[Context[Any]] | None = None,
) -> Callable[[JobCallable], FunctionStage]:
    """Decorator form for defining a single-job stage from a function."""

    def decorate(fn: JobCallable) -> FunctionStage:
        return FunctionStage(
            fn,
            name=name,
            timeout=timeout,
            on_error=on_error,
            retry=retry,
            next_stages=next_stages,
            next_limit=next_limit,
            policies=policies,
            sub_run_policies=sub_run_policies,
            hooks=hooks,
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
