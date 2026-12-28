# crawlflow

**Composable workflow orchestration for Python.** Define an ordered plan of `Stage`s and `Job`s, persist every transition, pause or retry a run, coordinate concurrency with rate limits, suspend on external signals, and expose the whole thing through a versioned REST control plane.

[![CI](https://github.com/kusen-alpha/crawlflow/actions/workflows/ci.yml/badge.svg)](https://github.com/kusen-alpha/crawlflow/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.10%2B-3776AB)](https://www.python.org/)

[English](README.md) | [简体中文](README.zh-CN.md)

## Why crawlflow

- **Declarative execution plans.** A `Flow` starts at an entry `Stage`; tuple-valued `next_stages` run in declaration order, while `parallel(...)` groups run concurrently in their own thread or process pools.
- **State that survives.** Snapshots, events, commands, signals, and resource leases are stored through a pluggable `StateStore`. Ship with in-memory state for scripts or SQLite for durable, resumable runs.
- **Operable by design.** Pause, resume, cancel, retry a failed stage, inject state, wait for external approval, and stream events—all through a typed Python control plane, a versioned REST API, or the built-in single-file console.
- **Isolation where you need it.** Run the entry stage or any parallel group in a `process` pool with strict timeout, cancellation, and crash semantics. Sync functions and `async def` jobs can be mixed freely.
- **Zero core dependencies.** The kernel uses only the Python standard library. FastAPI is an optional extra for the HTTP control plane and console.

## Quickstart

Requires Python 3.10+.

```bash
git clone https://github.com/kusen-alpha/crawlflow.git
cd crawlflow
pip install -e ".[fastapi]"   # optional FastAPI extra adds the REST API and console
```

```python
from crawlflow import Flow, InMemoryStateStore, Stage, job


class Collect(Stage[dict]):
    name = "collect"

    @job(name="fetch")
    def fetch(self, ctx):
        ctx.state["rows"] = [{"id": 1}, {"id": 2}]

    jobs = (fetch,)


class Publish(Stage[dict]):
    name = "publish"

    @job(name="write")
    def write(self, ctx):
        ctx.state["published"] = len(ctx.state["rows"])

    jobs = (write,)


collect, publish = Collect(), Publish()
collect.next_stages = (publish,)

flow = Flow(name="demo", entry=collect)
engine = flow.build(store=InMemoryStateStore())
try:
    snapshot = engine.run(run_id="demo-1")
finally:
    engine.close()

assert snapshot.status.value == "succeeded"
print(snapshot.state["published"])  # 2
```

`state` holds serializable values only. Live objects such as clients or sessions belong in `ctx.runtime` or a resource scope managed with `ctx.acquire(...)` and `ctx.resolve(...)`.

## Stage & Job Plans

A `Stage` is an ordered plan of `Job`s. Jobs can be plain functions or `async def` methods, with per-job timeouts, retries, lifecycle hooks, and failure policies:

```python
from crawlflow import RetryPolicy, Stage, job, parallel


class Upload(Stage[dict]):
    name = "upload"

    @job(name="primary", timeout=60, retry=RetryPolicy(max_attempts=3, backoff=2.0))
    def primary(self, ctx):
        # upload to the primary target
        ...

    @job(name="backup", timeout=60, on_error="skip")
    def backup(self, ctx):
        # a failure here is recorded without failing the stage
        ...

    jobs = parallel(primary, backup, max_workers=2)
```

Key plan semantics:

- `next_stages` accepts a tuple (serial) or `parallel(stage_a, stage_b, max_workers=..., executor="thread" | "process")`.
- Per job, `on_error="abort"` (default) stops the run after in-flight work settles; `on_error="skip"` records the failure and continues.
- `Flow(entry_executor="process")` runs the entry stage in a spawn subprocess. Process definitions must be importable top-level functions or hooks.
- Failed stages retain per-job progress in `partial_state`; retrying or resuming skips already-succeeded jobs unless `mode="all"` is requested.

## Durable Service & REST Control Plane

For long-running services, `App` assembles the store, worker pool, registry, executor, scheduler, and maintenance thread:

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from crawlflow import App, SQLiteStateStore

store = SQLiteStateStore(path="runs.db", command_lease=60.0)
service = App(store=store, flows=[flow], workers=4, poll_interval=0.2, ui=True)


@asynccontextmanager
async def lifespan(_: FastAPI):
    service.open()
    try:
        yield
    finally:
        service.close()


app = FastAPI(lifespan=lifespan)
app.include_router(service.api_router(prefix="/api/v1", ui=True))
```

The router provides:

- `GET /api/v1/health`, `/flows`, `/runs`, and `/events`
- `POST /api/v1/runs` to start a run with labels, priority, and delay
- `POST /api/v1/runs/{id}/pause|resume|cancel` and stage retry
- `PATCH /api/v1/runs/{id}/state` with `expected_version` conflict checks
- `POST /api/v1/runs/{id}/signals/{name}` for durable external signals
- Per-run and global SSE event streams
- ETag/`If-Match` concurrency control and `Idempotency-Key` support
- Optional auth dependency and a single-file console mounted at `/ui` when `ui=True`

Without FastAPI installed, the core engine remains fully usable.

## Resources & Lifecycle

- **Scopes:** `ctx.acquire(...)` and `ctx.on_cleanup(...)` manage resources in `run`, `task`, or `app` scopes with LIFO cleanup. `task` scope is released after every job attempt; `app` scope is released when `App.close()` drains executors.
- **Serializable references:** `ResourceRef` can be persisted and resolved with `ctx.resolve(ref, scope=..., lease=...)` through registered resolvers.
- **Persistent leases:** Optional leases in the same state store provide cross-run ownership and background renewal.
- **Hooks:** `Flow`, `Stage`, and `Job` each expose `on_start`, `on_end`, and `on_error` hooks with multiple listeners and runtime add/remove.
- **Signals & waits:** `ctx.wait(name, timeout=...)` parks a run in `waiting` and releases worker/admission slots until a signal arrives.
- **Observability:** `ctx.emit(...)` adds custom events; `EventHooks` subscribes in-process; `log_context` propagates `run_id/stage/job/attempt` across threads, async jobs, and subprocesses.

## Documentation

- [Documentation home](docs/index.md)
- Getting started: [install](docs/getting-started/install.md) -> [first flow](docs/getting-started/quickstart.md)
- Guides: [stages](docs/guides/stages.md), [hooks](docs/guides/hooks.md), [resources](docs/guides/resources.md), [concurrency](docs/guides/concurrency.md), [state stores](docs/guides/state-stores.md), [control plane](docs/guides/control-plane.md), [observability](docs/guides/observability.md), [deployment](docs/guides/deployment.md)
- Reference: [Python API](docs/reference/python-api.md), [errors](docs/reference/errors.md), [state machine](docs/reference/state-machine.md)
- Design: [architecture](docs/design/architecture.md), [decisions](docs/design/decisions.md)
- Examples: [examples/console_demo.py](examples/console_demo.py)

## Scope & Boundaries

crawlflow targets single-host orchestration with explicit, inspectable state. Distributed scheduling, cross-host locks, Redis storage backends, multi-version flow hot deployment, and webhook/outbox delivery are intentionally left to the host or deployment layer. In-process `Policy` coordination applies within one process; use external locks when scaling across processes. The HTTP control plane is unauthenticated by default unless you supply an `auth` dependency.

## Ecosystem

- [purser](https://github.com/kusen-alpha/purser) — general-purpose resource leasing and scheduling
- [pcrawl](https://github.com/kusen-alpha/pcrawl) — Scrapy-inspired crawling runtime with native resource leases

## License

Proprietary. See `pyproject.toml` for package metadata.
