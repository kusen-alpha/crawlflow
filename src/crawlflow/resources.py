"""Runtime resource scopes, serializable refs and resolver/lease bookkeeping."""

from __future__ import annotations

import json
import logging
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Literal

from .errors import ResourceError, ResourceStaleError
from .state import StateStore

logger = logging.getLogger("crawlflow.resources")

ScopeName = Literal["run", "task", "app"]
SCOPE_NAMES: tuple[ScopeName, ...] = ("run", "task", "app")


class ResourceScope:
    """Thread-safe lazy resource container with LIFO cleanup.

    A scope is created per App, per run, or per job attempt. Once closed it
    disposes its values in reverse acquisition order and rejects new
    acquisitions; registering cleanup on a closed scope runs immediately.
    """

    def __init__(self) -> None:
        self.values: dict[str, Any] = {}
        self._lock = threading.Lock()
        self._key_locks: dict[str, threading.Lock] = {}
        self._cleanups: list[tuple[str | None, Callable[[], Any]]] = []
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def acquire(
        self,
        key: str,
        factory: Callable[[], Any],
        dispose: Callable[[Any], Any] | None = None,
    ) -> Any:
        with self._lock:
            if self._closed:
                raise ResourceError(
                    f"resource scope is closed; cannot acquire {key!r}"
                )
            key_lock = self._key_locks.setdefault(key, threading.Lock())
        with key_lock:
            with self._lock:
                if key in self.values:
                    return self.values[key]
            value = factory()
            with self._lock:
                if self._closed:
                    self._cleanup_value(key, dispose, value)
                    raise ResourceError(
                        f"resource scope closed while acquiring {key!r}"
                    )
                self.values[key] = value
                if dispose is not None:
                    self._cleanups.append((key, partial(dispose, value)))
            return value

    def on_cleanup(self, fn: Callable[[], Any]) -> None:
        if not callable(fn):
            raise TypeError("cleanup callback must be callable")
        with self._lock:
            if self._closed:
                fn()
                return
            self._cleanups.append((None, fn))

    def close(self) -> list[tuple[str | None, str]]:
        with self._lock:
            if self._closed:
                return []
            self._closed = True
            cleanups = list(self._cleanups)
            self._cleanups.clear()
        failures: list[tuple[str | None, str]] = []
        for key, fn in reversed(cleanups):
            try:
                fn()
            except Exception as error:  # noqa: BLE001 - cleanup is best effort
                failures.append((key, f"{type(error).__name__}: {error}"))
                logger.exception("cleanup callback failed for key %r", key)
        with self._lock:
            self.values.clear()
        return failures

    @staticmethod
    def _cleanup_value(
        key: str, dispose: Callable[[Any], Any] | None, value: Any
    ) -> None:
        if dispose is None:
            return
        try:
            dispose(value)
        except Exception:  # noqa: BLE001 - reported to pending closer
            logger.exception("cleanup callback failed for key %r", key)


@dataclass(frozen=True)
class ResourceRef:
    """Serializable handle to an external resource.

    Store ``to_dict()`` in ``ctx.state``; resolve it with ``ctx.resolve()``
    where a resolver registered for ``kind`` rebuilds the live object.
    """

    kind: str
    id: str
    meta: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.kind, str) or not self.kind:
            raise ResourceError("resource kind must be a non-empty string")
        if not isinstance(self.id, str) or not self.id:
            raise ResourceError("resource id must be a non-empty string")
        if not isinstance(self.meta, dict):
            raise ResourceError("resource meta must be a dict")
        try:
            json.dumps(self.meta)
        except (TypeError, ValueError) as error:
            raise ResourceError(
                f"resource meta is not serializable: {error}"
            ) from error

    def to_dict(self) -> dict[str, Any]:
        return {"kind": self.kind, "id": self.id, "meta": dict(self.meta)}

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> ResourceRef:
        if not isinstance(value, Mapping):
            raise ResourceError("resource ref must be a mapping")
        extra = sorted(set(value) - {"kind", "id", "meta"})
        if extra:
            raise ResourceError(f"resource ref has unknown keys: {extra}")
        kind = value.get("kind")
        identifier = value.get("id")
        if not isinstance(kind, str) or not isinstance(identifier, str):
            raise ResourceError("resource kind and id must be strings")
        return cls(kind=kind, id=identifier, meta=value.get("meta", {}))


def coerce_ref(value: ResourceRef | Mapping[str, Any]) -> ResourceRef:
    if isinstance(value, ResourceRef):
        return value
    if isinstance(value, Mapping):
        return ResourceRef.from_dict(value)
    raise ResourceError("resource ref must be a ResourceRef or mapping")


@dataclass(frozen=True)
class _ResolverEntry:
    resolve: Callable[[ResourceRef], Any]
    verify: Callable[[ResourceRef, Any], bool] | None = None
    release: Callable[[ResourceRef, Any], Any] | None = None


_resolvers: dict[str, _ResolverEntry] = {}
_resolvers_lock = threading.RLock()


def register_resolver(
    kind: str,
    resolve: Callable[[ResourceRef], Any],
    *,
    verify: Callable[[ResourceRef, Any], bool] | None = None,
    release: Callable[[ResourceRef, Any], Any] | None = None,
) -> None:
    """Register the single resolver for ``kind``.

    One kind maps to one resolver; duplicate registration fails loudly.
    Resolvers must be importable at module level so process-backend children
    can register them too.
    """
    if not isinstance(kind, str) or not kind:
        raise ResourceError("resource kind must be a non-empty string")
    if not callable(resolve):
        raise ResourceError(f"resolve for kind {kind!r} must be callable")
    for name, fn in (("verify", verify), ("release", release)):
        if fn is not None and not callable(fn):
            raise ResourceError(f"{name} for kind {kind!r} must be callable")
    with _resolvers_lock:
        if kind in _resolvers:
            raise ResourceError(f"a resolver is already registered for kind {kind!r}")
        _resolvers[kind] = _ResolverEntry(
            resolve=resolve, verify=verify, release=release
        )


def unregister_resolver(kind: str) -> None:
    with _resolvers_lock:
        if kind not in _resolvers:
            raise ResourceError(f"no resolver is registered for kind {kind!r}")
        del _resolvers[kind]


def _entry_for(kind: str) -> _ResolverEntry:
    with _resolvers_lock:
        entry = _resolvers.get(kind)
    if entry is None:
        raise ResourceError(f"no resolver is registered for kind {kind!r}")
    return entry


def resolve_resource(ref: ResourceRef) -> Any:
    entry = _entry_for(ref.kind)
    value = entry.resolve(ref)
    if entry.verify is not None:
        try:
            accepted = entry.verify(ref, value)
        except Exception as error:
            _release_quietly(entry, ref, value)
            raise ResourceStaleError(
                f"identity verification failed for resource {ref.kind}:{ref.id}: {error}"
            ) from error
        if not accepted:
            _release_quietly(entry, ref, value)
            raise ResourceStaleError(
                f"identity verification failed for resource {ref.kind}:{ref.id}"
            )
    return value


def release_resource(ref: ResourceRef, value: Any) -> None:
    entry = _entry_for(ref.kind)
    if entry.release is not None:
        entry.release(ref, value)


def _release_quietly(entry: _ResolverEntry, ref: ResourceRef, value: Any) -> None:
    if entry.release is None:
        return
    try:
        entry.release(ref, value)
    except Exception:  # noqa: BLE001 - original verification error wins
        logger.exception("could not release stale resource %s:%s", ref.kind, ref.id)


class LeaseKeeper:
    """Renews durable resource leases held by one engine while they are active."""

    def __init__(self, *, store: StateStore) -> None:
        self._store = store
        self._lock = threading.Lock()
        self._held: dict[tuple[str, str, str], float] = {}
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    def claim(self, *, kind: str, id: str, owner: str, lease: float) -> bool:
        if not self._store.claim_resource(
            kind=kind, id=id, owner=owner, lease=lease
        ):
            return False
        with self._lock:
            self._held[(kind, id, owner)] = lease
            if self._thread is None:
                self._stop.clear()
                self._thread = threading.Thread(
                    target=self._loop,
                    name="crawlflow-resource-leases",
                    daemon=True,
                )
                self._thread.start()
        return True

    def release(self, *, kind: str, id: str, owner: str) -> None:
        with self._lock:
            self._held.pop((kind, id, owner), None)
        self._store.release_resource(kind=kind, id=id, owner=owner)

    def close(self) -> None:
        self._stop.set()
        with self._lock:
            thread = self._thread
            self._thread = None
        if thread is not None:
            thread.join(timeout=5.0)

    def _loop(self) -> None:
        while True:
            with self._lock:
                entries = list(self._held.items())
            ttl = min((item[1] for item in entries), default=1.0)
            if self._stop.wait(max(ttl / 3.0, 0.01)):
                return
            with self._lock:
                entries = list(self._held.items())
            for (kind, resource_id, owner), item_ttl in entries:
                try:
                    renewed = self._store.renew_resource(
                        kind=kind, id=resource_id, owner=owner, lease=item_ttl
                    )
                except Exception:  # noqa: BLE001 - keep trying later
                    logger.exception(
                        "could not renew resource lease %s:%s", kind, resource_id
                    )
                    continue
                if not renewed:
                    logger.warning(
                        "lost resource lease %s:%s for %s", kind, resource_id, owner
                    )
                    with self._lock:
                        self._held.pop((kind, resource_id, owner), None)
