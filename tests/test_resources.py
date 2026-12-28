from __future__ import annotations

import contextlib
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from helpers import wait_until

from crawlflow import (
    App,
    Context,
    CrawlflowError,
    EventType,
    Flow,
    Hooks,
    InMemoryStateStore,
    Job,
    ResourceError,
    ResourceRef,
    ResourceScope,
    Stage,
    register_resolver,
    unregister_resolver,
)
from crawlflow.resources import (
    LeaseKeeper,
    coerce_ref,
    release_resource,
)
from crawlflow.state import StateStore


@pytest.fixture
def register_kind() -> Iterator[Callable[..., None]]:
    kinds: list[str] = []

    def register(kind: str, resolve: Callable[[ResourceRef], Any], **kwargs: Any) -> None:
        register_resolver(kind, resolve, **kwargs)
        kinds.append(kind)

    yield register
    for kind in kinds:
        with contextlib.suppress(ResourceError):
            unregister_resolver(kind)


def _run_and_wait(app_obj: App, flow: str, run_id: str, timeout: float = 5.0) -> Any:
    app_obj.start(flow=flow, run_id=run_id)
    assert wait_until(
        lambda: app_obj.store.snapshot(run_id=run_id) is not None
        and app_obj.store.snapshot(run_id=run_id).status.value == "succeeded",
        timeout=timeout,
    )
    return app_obj.store.snapshot(run_id=run_id)


# --------------------------------------------------------------- store leases


def test_resource_lease_lifecycle_on_store(store: Any) -> None:
    assert store.resource_lease(kind="browser", id="missing") is None
    assert store.claim_resource(kind="browser", id="b1", owner="o1", lease=30.0)
    lease = store.resource_lease(kind="browser", id="b1")
    assert lease is not None
    assert (lease.kind, lease.id, lease.owner) == ("browser", "b1", "o1")
    assert lease.expires_at > lease.acquired_at

    assert not store.claim_resource(kind="browser", id="b1", owner="o2", lease=30.0)
    assert store.claim_resource(kind="browser", id="b1", owner="o1", lease=30.0)
    reclaimed = store.resource_lease(kind="browser", id="b1")
    assert reclaimed is not None and reclaimed.acquired_at == lease.acquired_at

    assert not store.renew_resource(kind="browser", id="b1", owner="o2", lease=30.0)
    time.sleep(0.01)
    assert store.renew_resource(kind="browser", id="b1", owner="o1", lease=30.0)
    renewed = store.resource_lease(kind="browser", id="b1")
    assert renewed is not None and renewed.expires_at > reclaimed.expires_at

    assert store.claim_resource(kind="db", id="d1", owner="o2", lease=30.0)
    all_leases = store.resources()
    assert {item.kind for item in all_leases} == {"browser", "db"}
    assert [item.id for item in store.resources(kind="db")] == ["d1"]
    assert len(store.resources(limit=1)) == 1

    store.release_resource(kind="browser", id="b1", owner="o2")
    assert store.resource_lease(kind="browser", id="b1") is not None
    store.release_resource(kind="browser", id="b1", owner="o1")
    assert store.resource_lease(kind="browser", id="b1") is None
    assert not store.renew_resource(kind="browser", id="b1", owner="o1", lease=30.0)
    store.release_resource(kind="browser", id="b1", owner="o1")


def test_resource_lease_expires_and_can_be_taken_over(store: Any) -> None:
    assert store.claim_resource(kind="browser", id="b1", owner="o1", lease=0.02)
    time.sleep(0.05)
    assert store.claim_resource(kind="browser", id="b1", owner="o2", lease=10.0)
    lease = store.resource_lease(kind="browser", id="b1")
    assert lease is not None and lease.owner == "o2"


def test_resource_lease_rejects_bad_arguments(store: Any) -> None:
    with pytest.raises(ValueError, match="kind"):
        store.claim_resource(kind="", id="i", owner="o", lease=1.0)
    with pytest.raises(ValueError, match="id"):
        store.claim_resource(kind="k", id="", owner="o", lease=1.0)
    with pytest.raises(ValueError, match="owner"):
        store.claim_resource(kind="k", id="i", owner="", lease=1.0)
    with pytest.raises(ValueError, match="lease"):
        store.claim_resource(kind="k", id="i", owner="o", lease=0.0)
    with pytest.raises(ValueError, match="lease"):
        store.renew_resource(kind="k", id="i", owner="o", lease=-1.0)
    with pytest.raises(ValueError, match="owner"):
        store.release_resource(kind="k", id="i", owner="")
    with pytest.raises(ValueError, match="kind"):
        store.resource_lease(kind="", id="i")


# ------------------------------------------------------------------ refs


def test_resource_ref_roundtrip_and_validation() -> None:
    ref = ResourceRef(kind="browser", id="b1", meta={"port": 9600})
    assert ref.to_dict() == {"kind": "browser", "id": "b1", "meta": {"port": 9600}}
    assert ResourceRef.from_dict(ref.to_dict()) == ref
    assert ResourceRef.from_dict({"kind": "k", "id": "i"}) == ResourceRef("k", "i")

    with pytest.raises(ResourceError, match="kind"):
        ResourceRef(kind="", id="i")
    with pytest.raises(ResourceError, match="id"):
        ResourceRef(kind="k", id=1)  # type: ignore[arg-type]
    with pytest.raises(ResourceError, match="meta"):
        ResourceRef(kind="k", id="i", meta=[])  # type: ignore[arg-type]
    with pytest.raises(ResourceError, match="serializable"):
        ResourceRef(kind="k", id="i", meta={"bad": object()})
    with pytest.raises(ResourceError, match="mapping"):
        ResourceRef.from_dict(["not", "a", "mapping"])  # type: ignore[arg-type]
    with pytest.raises(ResourceError, match="unknown keys"):
        ResourceRef.from_dict({"kind": "k", "id": "i", "extra": 1})
    with pytest.raises(ResourceError, match="strings"):
        ResourceRef.from_dict({"kind": "k"})

    assert coerce_ref(ref) is ref
    assert coerce_ref({"kind": "k", "id": "i"}) == ResourceRef("k", "i")
    with pytest.raises(ResourceError, match="ResourceRef or mapping"):
        coerce_ref("nope")  # type: ignore[arg-type]


def test_resolver_registration_validation(register_kind: Callable[..., None]) -> None:
    with pytest.raises(ResourceError, match="kind"):
        register_resolver("", lambda ref: None)
    with pytest.raises(ResourceError, match="resolve"):
        register_resolver("test-bad", None)  # type: ignore[arg-type]
    with pytest.raises(ResourceError, match="verify"):
        register_resolver("test-bad", lambda ref: None, verify="x")  # type: ignore[arg-type]
    with pytest.raises(ResourceError, match="release"):
        register_resolver("test-bad", lambda ref: None, release=1)  # type: ignore[arg-type]

    register_kind("test-unique", lambda ref: ref.id)
    with pytest.raises(ResourceError, match="already registered"):
        register_resolver("test-unique", lambda ref: 1)
    unregister_resolver("test-unique")
    with pytest.raises(ResourceError, match="no resolver"):
        unregister_resolver("test-unique")
    with pytest.raises(ResourceError, match="no resolver"):
        release_resource(ResourceRef("test-missing", "i"), object())


# -------------------------------------------------------------- resource scope


def test_resource_scope_closed_edges() -> None:
    scope = ResourceScope()
    assert scope.closed is False
    with pytest.raises(TypeError, match="callable"):
        scope.on_cleanup(None)  # type: ignore[arg-type]
    assert scope.acquire("plain", object) is not None

    disposed: list[Any] = []

    def close_in_factory() -> int:
        scope.close()
        return 42

    with pytest.raises(ResourceError, match="closed while acquiring"):
        scope.acquire("late", close_in_factory, dispose=disposed.append)
    assert disposed == [42]
    with pytest.raises(ResourceError, match="scope is closed"):
        scope.acquire("after", object)

    no_dispose = ResourceScope()

    def close_second() -> str:
        no_dispose.close()
        return "value"

    with pytest.raises(ResourceError, match="closed while acquiring"):
        no_dispose.acquire("late", close_second)

    failing = ResourceScope()

    def close_third() -> str:
        failing.close()
        return "value"

    def explode(_: Any) -> None:
        raise RuntimeError("dispose failed")

    with pytest.raises(ResourceError, match="closed while acquiring"):
        failing.acquire("late", close_third, dispose=explode)


# ---------------------------------------------------------------- ctx resolve


def test_ctx_resolve_run_scope_caches_verifies_and_releases(
    register_kind: Callable[..., None],
) -> None:
    kind = "test-run-res"
    created: list[Any] = []
    verified: list[Any] = []
    released: list[Any] = []

    def resolve(ref: ResourceRef) -> Any:
        obj = object()
        created.append(obj)
        return obj

    def verify(ref: ResourceRef, value: Any) -> bool:
        verified.append(value)
        return True

    def release(ref: ResourceRef, value: Any) -> None:
        released.append(value)

    register_kind(kind, resolve, verify=verify, release=release)

    def body(ctx: Any) -> None:
        ref = {"kind": kind, "id": "r1", "meta": {"port": 9600}}
        first = ctx.resolve(ref)
        second = ctx.resolve(ResourceRef.from_dict(ref))
        ctx.state["same"] = first is second

    flow = Flow(name="res", entry=Stage(name="s", jobs=(Job(body),)))
    snapshot = flow.build(store=InMemoryStateStore()).run(run_id="r1")
    assert snapshot.status.value == "succeeded", snapshot.error
    assert snapshot.state["same"] is True
    assert len(created) == 1
    assert len(verified) == 1
    assert released == created


def test_ctx_resolve_without_verify_or_release(
    register_kind: Callable[..., None],
) -> None:
    kind = "test-plain-res"
    register_kind(kind, lambda ref: ref.id)

    def body(ctx: Any) -> None:
        ctx.state["value"] = ctx.resolve(ResourceRef(kind, "plain"))

    flow = Flow(name="res", entry=Stage(name="s", jobs=(Job(body),)))
    snapshot = flow.build(store=InMemoryStateStore()).run(run_id="r1")
    assert snapshot.status.value == "succeeded"
    assert snapshot.state["value"] == "plain"


def test_ctx_resolve_verify_rejections_release_value(
    register_kind: Callable[..., None],
) -> None:
    kind_false = "test-verify-false"
    released_false: list[Any] = []

    def reject(ref: ResourceRef, value: Any) -> bool:
        return False

    register_kind(
        kind_false,
        lambda ref: object(),
        verify=reject,
        release=lambda ref, value: released_false.append(value),
    )

    def body_false(ctx: Any) -> None:
        ctx.resolve(ResourceRef(kind_false, "x"))

    flow_false = Flow(name="vf", entry=Stage(name="s", jobs=(Job(body_false),)))
    snap_false = flow_false.build(store=InMemoryStateStore()).run(run_id="r1")
    assert snap_false.status.value == "failed"
    assert "identity verification failed" in (snap_false.error or "")
    assert len(released_false) == 1

    kind_norel = "test-verify-norel"
    register_kind(kind_norel, lambda ref: object(), verify=lambda ref, value: False)

    def body_norel(ctx: Any) -> None:
        ctx.resolve(ResourceRef(kind_norel, "x"))

    flow_norel = Flow(name="vn", entry=Stage(name="s", jobs=(Job(body_norel),)))
    snap_norel = flow_norel.build(store=InMemoryStateStore()).run(run_id="r1")
    assert snap_norel.status.value == "failed"
    assert isinstance(snap_norel.error, str)

    kind_error = "test-verify-error"

    def bad_release(ref: ResourceRef, value: Any) -> None:
        raise RuntimeError("release failed")

    def bad_verify(ref: ResourceRef, value: Any) -> bool:
        raise ValueError("cannot check identity")

    register_kind(
        kind_error,
        lambda ref: object(),
        verify=bad_verify,
        release=bad_release,
    )

    def body_error(ctx: Any) -> None:
        ctx.resolve(ResourceRef(kind_error, "x"))

    flow_error = Flow(name="ve", entry=Stage(name="s", jobs=(Job(body_error),)))
    snap_error = flow_error.build(store=InMemoryStateStore()).run(run_id="r1")
    assert snap_error.status.value == "failed"
    assert "cannot check identity" in (snap_error.error or "")


def test_ctx_resolve_cleanup_failure_reports_both_errors(
    register_kind: Callable[..., None],
) -> None:
    kind = "test-release-fail"

    def bad_release(ref: ResourceRef, value: Any) -> None:
        raise RuntimeError("value release failed")

    register_kind(kind, lambda ref: object(), release=bad_release)

    class Store(InMemoryStateStore):
        def release_resource(self, *, kind: str, id: str, owner: str) -> None:
            raise RuntimeError("store release failed")

    def body(ctx: Any) -> None:
        ctx.resolve(ResourceRef(kind, "x"), lease=30.0)

    flow = Flow(name="rf", entry=Stage(name="s", jobs=(Job(body),)))
    store = Store()
    snapshot = flow.build(store=store).run(run_id="r1")
    assert snapshot.status.value == "succeeded"
    failures = [
        event
        for event in store.events(run_id="r1")
        if event.type is EventType.CLEANUP_FAILED
    ]
    assert len(failures) == 1
    assert "store release failed" in failures[0].data["error"]
    assert "value release failed" in failures[0].data["error"]


def test_ctx_resolve_validation_and_unavailable_scope() -> None:
    ctx: Context[dict[str, Any]] = Context(
        run_id="r1", stage="s", attempt=1, state={}
    )
    with pytest.raises(CrawlflowError, match="cannot resolve resources"):
        ctx.resolve({"kind": "k", "id": "i"})
    with pytest.raises(ValueError, match="unknown resource scope"):
        ctx.resolve({"kind": "k", "id": "i"}, scope="bogus")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="unknown resource scope"):
        ctx.acquire("k", object, scope="bogus")  # type: ignore[arg-type]

    def body(ctx: Any) -> None:
        with pytest.raises(ValueError, match="lease"):
            ctx.resolve({"kind": "k", "id": "i"}, lease=0)
        with pytest.raises(ResourceError, match="no resolver"):
            ctx.resolve({"kind": "missing-kind", "id": "i"})

    flow = Flow(name="val", entry=Stage(name="s", jobs=(Job(body),)))
    snapshot = flow.build(store=InMemoryStateStore()).run(run_id="r1")
    assert snapshot.status.value == "succeeded"

def test_ctx_resolve_lease_is_not_available_in_child_engine(
    register_kind: Callable[..., None],
) -> None:
    kind = "test-child-lease"
    register_kind(kind, lambda ref: object())

    def body(ctx: Any) -> None:
        ctx.resolve(ResourceRef(kind, "x"), lease=5.0)

    flow = Flow(name="child", entry=Stage(name="s", jobs=(Job(body),)))
    engine = flow.build(store=InMemoryStateStore())
    engine._coordination_enabled = False
    try:
        snapshot = engine.run(run_id="r-child")
    finally:
        engine.close()
    assert snapshot.status.value == "failed"
    assert "process-backend child" in (snapshot.error or "")


def test_ctx_task_scope_disposes_per_job_and_reports_failures(
    register_kind: Callable[..., None],
) -> None:
    kind = "test-task-res"
    register_kind(kind, lambda ref: object())
    log: list[str] = []
    objs: list[Any] = []

    def first(ctx: Any) -> None:
        obj = ctx.acquire(
            "local", object, dispose=lambda value: log.append("first"), scope="task"
        )
        objs.append(obj)
        ctx.resolve(ResourceRef(kind, "t1"), scope="task")

    def second(ctx: Any) -> None:
        obj = ctx.acquire(
            "local", object, dispose=lambda value: log.append("second"), scope="task"
        )
        objs.append(obj)
        ctx.resolve(ResourceRef(kind, "t1"), scope="task")
        raise RuntimeError("second failed")

    def third(ctx: Any) -> None:
        def bad_dispose(value: Any) -> None:
            raise RuntimeError("task dispose failed")

        ctx.acquire("broken", object, dispose=bad_dispose, scope="task")

    hook_calls: list[str] = []

    def on_start(ctx: Any) -> None:
        hook_calls.append("start")
        with pytest.raises(ResourceError, match="task scope"):
            ctx.acquire("hook", object, scope="task")
        with pytest.raises(ResourceError, match="app scope"):
            ctx.acquire("hook", object, scope="app")

    stage_obj = Stage(
        name="s",
        jobs=(
            Job(first, name="first"),
            Job(second, name="second", on_error="skip"),
            Job(third, name="third", on_error="skip"),
        ),
        hooks=Hooks(on_start=on_start),
    )
    flow = Flow(name="tasks", entry=stage_obj)
    store = InMemoryStateStore()
    engine = flow.build(store=store)
    original_emit = engine._emit

    def emit_or_fail(**kwargs: Any) -> None:
        if kwargs.get("type") is EventType.CLEANUP_FAILED:
            raise RuntimeError("cannot emit")
        original_emit(**kwargs)

    engine._emit = emit_or_fail  # type: ignore[method-assign]
    snapshot = engine.run(run_id="r1")
    engine.close()
    assert snapshot.status.value == "succeeded", snapshot.error
    assert log == ["first", "second"]
    assert objs[0] is not objs[1]
    assert hook_calls == ["start"]


def test_ctx_task_scope_emits_cleanup_failure_event() -> None:
    def body(ctx: Any) -> None:
        def bad_dispose(value: Any) -> None:
            raise RuntimeError("boom-dispose")

        ctx.acquire("broken", object, dispose=bad_dispose, scope="task")

    flow = Flow(name="taskfail", entry=Stage(name="s", jobs=(Job(body),)))
    store = InMemoryStateStore()
    snapshot = flow.build(store=store).run(run_id="r1")
    assert snapshot.status.value == "succeeded"
    failures = [
        event
        for event in store.events(run_id="r1")
        if event.type is EventType.CLEANUP_FAILED
    ]
    assert len(failures) == 1
    assert failures[0].data["job"] == "body"
    assert "boom-dispose" in failures[0].data["error"]


def test_ctx_resolve_claims_renews_and_releases_lease(
    register_kind: Callable[..., None],
) -> None:
    kind = "test-lease-res"
    released: list[Any] = []
    store = InMemoryStateStore()
    register_kind(
        kind,
        lambda ref: object(),
        release=lambda ref, value: released.append(value),
    )
    observed: dict[str, Any] = {}

    def body(ctx: Any) -> None:
        obj = ctx.resolve(ResourceRef(kind, "b1"), lease=0.15)
        before = store.resource_lease(kind=kind, id="b1")
        assert before is not None
        observed["owner"] = before.owner
        observed["before"] = before.expires_at
        time.sleep(0.25)
        after = store.resource_lease(kind=kind, id="b1")
        observed["after"] = None if after is None else after.expires_at
        ctx.state["ok"] = obj is not None

    flow = Flow(name="lease", entry=Stage(name="s", jobs=(Job(body),)))
    snapshot = flow.build(store=store).run(run_id="r1")
    assert snapshot.status.value == "succeeded", snapshot.error
    assert observed["owner"]
    assert observed["after"] is not None and observed["after"] > observed["before"]
    assert store.resource_lease(kind=kind, id="b1") is None
    assert len(released) == 1


def test_ctx_resolve_lease_conflict_releases_value(
    register_kind: Callable[..., None],
) -> None:
    kind = "test-lease-conflict"
    released: list[Any] = []

    def bad_release(ref: ResourceRef, value: Any) -> None:
        released.append(value)
        raise RuntimeError("release failed")

    register_kind(kind, lambda ref: object(), release=bad_release)
    store = InMemoryStateStore()
    assert store.claim_resource(kind=kind, id="b1", owner="other", lease=60.0)

    def body(ctx: Any) -> None:
        ctx.resolve(ResourceRef(kind, "b1"), lease=10.0)

    flow = Flow(name="conflict", entry=Stage(name="s", jobs=(Job(body),)))
    snapshot = flow.build(store=store).run(run_id="r1")
    assert snapshot.status.value == "failed"
    assert isinstance(snapshot.error, str) and "already leased" in snapshot.error
    assert len(released) == 1
    lease = store.resource_lease(kind=kind, id="b1")
    assert lease is not None and lease.owner == "other"


def test_lease_keeper_handles_lost_and_failing_renewals() -> None:
    class LostStore(InMemoryStateStore):
        def renew_resource(self, *, kind: str, id: str, owner: str, lease: float) -> bool:
            return False

    lost = LostStore()
    keeper = LeaseKeeper(store=lost)
    assert keeper.claim(kind="browser", id="b1", owner="o1", lease=0.05)
    assert keeper.claim(kind="browser", id="b2", owner="o1", lease=0.05)
    assert wait_until(lambda: not keeper._held, timeout=2.0)
    keeper.close()

    class FailingStore(InMemoryStateStore):
        def renew_resource(self, *, kind: str, id: str, owner: str, lease: float) -> bool:
            raise RuntimeError("renew failed")

    failing = FailingStore()
    keeper = LeaseKeeper(store=failing)
    assert keeper.claim(kind="browser", id="b1", owner="o1", lease=0.05)
    time.sleep(0.12)
    assert ("browser", "b1", "o1") in keeper._held
    keeper.close()

    conflict_store = InMemoryStateStore()
    assert conflict_store.claim_resource(kind="browser", id="b1", owner="other", lease=60.0)
    keeper = LeaseKeeper(store=conflict_store)
    assert not keeper.claim(kind="browser", id="b1", owner="o1", lease=1.0)
    keeper.close()

    empty = LeaseKeeper(store=InMemoryStateStore())
    empty.close()


def test_direct_release_with_unregistered_kind_raises() -> None:
    with pytest.raises(ResourceError, match="no resolver"):
        release_resource(ResourceRef("test-direct-missing", "i"), object())


# ------------------------------------------------------- App scopes and lifecycle


def test_app_scope_shared_across_runs_and_disposed_on_close(
    register_kind: Callable[..., None],
) -> None:
    kind = "test-app-res"
    shared: list[Any] = []
    released: list[Any] = []
    register_kind(
        kind,
        lambda ref: object(),
        release=lambda ref, value: released.append(value),
    )
    disposed: list[Any] = []
    created = object()

    def body(ctx: Any) -> None:
        res = ctx.acquire(
            "db",
            lambda: created,
            dispose=lambda value: disposed.append(value),
            scope="app",
        )
        ctx.state["res_id"] = id(res)
        resolved = ctx.resolve(ResourceRef(kind, "shared"), scope="app")
        ctx.state["resolved_id"] = id(resolved)
        shared.append(resolved)

    flow = Flow(name="app-scope", entry=Stage(name="s", jobs=(Job(body),)))
    app_obj = App(
        store=InMemoryStateStore(),
        flows=[flow],
        workers=1,
        poll_interval=0.02,
    )
    app_obj.open()
    try:
        first = _run_and_wait(app_obj, "app-scope", "a1")
        second = _run_and_wait(app_obj, "app-scope", "a2")
        assert first.state["res_id"] == second.state["res_id"]
        assert first.state["resolved_id"] == second.state["resolved_id"]
        assert len(shared) == 2 and shared[0] is shared[1]
        assert disposed == []
        assert released == []
        assert app_obj.resources.acquire("db", object) is created
    finally:
        app_obj.close()
    assert disposed == [created]
    assert released == [shared[0]]


def test_app_close_cancels_active_run_then_disposes_resources() -> None:
    entered = threading.Event()
    log: list[str] = []

    def body(ctx: Any) -> None:
        ctx.acquire(
            "run-res", object, dispose=lambda value: log.append("run"), scope="run"
        )
        ctx.acquire(
            "app-res", object, dispose=lambda value: log.append("app"), scope="app"
        )
        entered.set()
        while True:
            time.sleep(0.005)
            ctx.checkpoint()

    flow = Flow(name="closing", entry=Stage(name="s", jobs=(Job(body),)))
    store = InMemoryStateStore()
    app_obj = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app_obj.open()
    try:
        app_obj.start(flow="closing", run_id="c1")
        assert entered.wait(2.0)
        app_obj.close()
        assert log == ["run", "app"]
        snapshot = store.snapshot(run_id="c1")
        assert snapshot is not None and snapshot.status.value == "cancelled"
    finally:
        if not app_obj.resources.closed:
            app_obj.close()


def test_app_close_suppresses_cancel_conflicts_and_logs_scope_failures() -> None:
    def bad_dispose(value: Any) -> None:
        raise RuntimeError("app dispose failed")

    flow = Flow(name="quick", entry=Stage(name="s", jobs=(Job(lambda ctx: None),)))
    app_obj = App(store=InMemoryStateStore(), flows=[flow], poll_interval=0.02)
    app_obj.add_maintenance("noop", lambda stop: None, interval=1.0)
    app_obj.open()
    try:
        app_obj.resources.acquire("bad", object, dispose=bad_dispose)
        with app_obj._active_lock:
            app_obj._active.add("ghost-run")
    finally:
        app_obj.close()


def test_app_close_times_out_without_disposing_and_can_retry() -> None:
    started = threading.Event()
    finish = threading.Event()
    log: list[str] = []

    def body(ctx: Any) -> None:
        ctx.acquire(
            "app-res",
            object,
            dispose=lambda value: log.append("disposed"),
            scope="app",
        )
        started.set()
        finish.wait(2.0)
        ctx.state["done"] = True

    flow = Flow(name="blocking", entry=Stage(name="s", jobs=(Job(body),)))
    app_obj = App(
        store=InMemoryStateStore(),
        flows=[flow],
        workers=1,
        poll_interval=0.02,
    )
    app_obj.open()
    try:
        app_obj.start(flow="blocking", run_id="b1")
        assert started.wait(2.0)
        with pytest.raises(RuntimeError, match="timed out"):
            app_obj.close(timeout=0.05)
        assert log == []
        assert app_obj.resources.closed is False
        finish.set()
        app_obj.close(timeout=5.0)
        assert log == ["disposed"]
    finally:
        finish.set()
        if not app_obj.resources.closed:
            app_obj.close(timeout=5.0)


def test_app_reopen_resets_stop_and_app_scope() -> None:
    log: list[str] = []
    markers: list[Any] = []

    def body(ctx: Any) -> None:
        obj = ctx.acquire(
            "shared",
            object,
            dispose=lambda value: log.append("disposed"),
            scope="app",
        )
        markers.append(obj)
        ctx.state["res_id"] = id(obj)

    flow = Flow(name="reopen", entry=Stage(name="s", jobs=(Job(body),)))
    store = InMemoryStateStore()
    app_obj = App(store=store, flows=[flow], workers=1, poll_interval=0.02)
    app_obj.open()
    try:
        first = _run_and_wait(app_obj, "reopen", "r1")
    finally:
        app_obj.close()
    assert log == ["disposed"]
    app_obj.open()
    try:
        second = _run_and_wait(app_obj, "reopen", "r2")
    finally:
        app_obj.close()
    assert len(log) == 2
    assert markers[0] is not markers[1]
    assert first.state["res_id"] != second.state["res_id"]


# ------------------------------------------------------------------ maintenance


def test_add_maintenance_validation_and_open_guard() -> None:
    flow = Flow(name="quick", entry=Stage(name="s", jobs=(Job(lambda ctx: None),)))
    app_obj = App(store=InMemoryStateStore(), flows=[flow], poll_interval=0.02)

    with pytest.raises(ValueError, match="name"):
        app_obj.add_maintenance("", lambda stop: None, interval=1.0)
    app_obj.add_maintenance("one", lambda stop: None, interval=1.0)
    with pytest.raises(ValueError, match="already registered"):
        app_obj.add_maintenance("one", lambda stop: None, interval=1.0)
    with pytest.raises(ValueError, match="callable"):
        app_obj.add_maintenance("two", None, interval=1.0)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="interval"):
        app_obj.add_maintenance("three", lambda stop: None, interval=0)
    with pytest.raises(ValueError, match="interval"):
        app_obj.add_maintenance("four", lambda stop: None, interval=True)

    app_obj.open()
    try:
        with pytest.raises(RuntimeError, match="while App is open"):
            app_obj.add_maintenance("five", lambda stop: None, interval=1.0)
    finally:
        app_obj.close()


def test_maintenance_runs_immediately_isolates_errors_and_stops() -> None:
    counts = {"ok": 0, "bad": 0}
    stop_seen: list[threading.Event] = []

    def ok(stop: threading.Event) -> None:
        stop_seen.append(stop)
        counts["ok"] += 1

    def bad(stop: threading.Event) -> None:
        counts["bad"] += 1
        raise RuntimeError("maintenance boom")

    flow = Flow(name="quick", entry=Stage(name="s", jobs=(Job(lambda ctx: None),)))
    app_obj = App(store=InMemoryStateStore(), flows=[flow], poll_interval=0.02)
    app_obj.add_maintenance("ok", ok, interval=0.02, run_immediately=True)
    app_obj.add_maintenance("bad", bad, interval=0.02)
    app_obj.open()
    try:
        assert wait_until(
            lambda: counts["ok"] >= 2 and counts["bad"] >= 1, timeout=2.0
        )
        assert isinstance(stop_seen[0], threading.Event)
    finally:
        app_obj.close()
    stopped_at = counts["ok"]
    time.sleep(0.06)
    assert counts["ok"] == stopped_at


def test_event_hooks_forwards_resource_lease_calls() -> None:
    from crawlflow.hooks import EventHooks

    raw = InMemoryStateStore()
    hooks = EventHooks(raw)
    assert hooks.claim_resource(kind="browser", id="b1", owner="o1", lease=30.0)
    assert hooks.renew_resource(kind="browser", id="b1", owner="o1", lease=30.0)
    lease = hooks.resource_lease(kind="browser", id="b1")
    assert lease is not None
    assert hooks.resources() == [lease]
    assert hooks.resources(kind="browser") == [lease]
    hooks.release_resource(kind="browser", id="b1", owner="o1")
    assert hooks.resource_lease(kind="browser", id="b1") is None


def test_resource_store_protocol_is_satisfied_by_both_stores(tmp_path: Any) -> None:
    from crawlflow import SQLiteStateStore

    assert isinstance(InMemoryStateStore(), StateStore)
    assert isinstance(SQLiteStateStore(str(tmp_path / "runs.db")), StateStore)
