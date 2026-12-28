# crawlflow

**Durable, embeddable workflow orchestration for Python.**

crawlflow turns business processes into explicit `Flow` -> `Stage` -> `Job` plans with persisted state, resumable runs, scoped resources, and an optional versioned REST control plane. The kernel uses only the Python standard library; FastAPI is an optional extra for the HTTP service and built-in console.

[![CI](https://github.com/kusen-alpha/crawlflow/actions/workflows/ci.yml/badge.svg)](https://github.com/kusen-alpha/crawlflow/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.10%2B-3776AB)](https://www.python.org/)
[![License: Proprietary](https://img.shields.io/badge/license-Proprietary-lightgrey)](#license)

[English](README.md) | [简体中文](README.zh-CN.md)

## Why crawlflow

- **Declarative execution plans.** A `Flow` starts at an entry `Stage`; tuple-valued `next_stages` run in declaration order, while `parallel(...)` groups run concurrently in their own thread or process pools.
- **State that survives.** Snapshots, events, commands, signals, and resource leases are stored through a pluggable `StateStore`. Use in-memory state for scripts or SQLite for durable, resumable runs.
- **Operable by design.** Pause, resume, cancel, retry a failed stage, inject state, wait for external approval, and stream events through a typed Python control plane, a versioned REST API, or the built-in single-file console.
- **Isolation where you need it.** Run the entry stage or any parallel group in a process pool with strict timeout, cancellation, and crash semantics. Sync functions and `async def` jobs mix freely.
- **Explicit resource lifecycle.** `run`, `task`, and `app` scopes manage live objects with LIFO cleanup; serializable `ResourceRef`s rebuild them after resume or in another process.
- **Zero core dependencies.** Only the standard library is required at runtime.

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

## Core Model

```text
Flow(name="etl", entry=Extract)
  Extract ──> parallel(TransformA, TransformB) ──> Load
```

| Building block | Responsibility |
| --- | --- |
| `Flow` | Entry stage plus the `next_stages` plan tree; validates names, cycles, pools, hooks, and process definitions at build time. |
| `Stage` | Ordered plan of `Job`s; serial tuples execute in order, `parallel(...)` groups execute in their own pools. |
| `Job` | The unit of work with `timeout`, `retry`, `on_error`, and lifecycle hooks; sync or `async def`. |
| `Context` | Shared serializable `state`, live `runtime`, resource scopes, checkpoints, signals, and custom events. |
| `StateStore` | Snapshots, events, commands, signals, and leases through `InMemoryStateStore` or `SQLiteStateStore`. |
| `App` | Long-running service layer: scheduling, admission, worker pool, registry, maintenance, REST router, and optional `/ui`. |

## Stage & Job Plans

Jobs can be plain functions or `async def` methods, with per-job timeouts, retries, lifecycle hooks, and failure policies:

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

Without FastAPI installed, the core engine remains fully usable. See [examples/console_demo.py](examples/console_demo.py) for a complete runnable console demo with approval and retry flows.

## Resources & Lifecycle

- **Scopes:** `ctx.acquire(...)` and `ctx.on_cleanup(...)` manage resources in `run`, `task`, or `app` scopes with LIFO cleanup. `task` scope is released after every job attempt; `app` scope is released when `App.close()` drains executors.
- **Serializable references:** `ResourceRef` can be persisted and resolved with `ctx.resolve(ref, scope=..., lease=...)` through registered resolvers.
- **Persistent leases:** Optional leases in the same state store provide cross-run ownership and background renewal.
- **Hooks:** `Flow`, `Stage`, and `Job` each expose `on_start`, `on_end`, and `on_error` hooks with multiple listeners and runtime add/remove.
- **Signals & waits:** `ctx.wait(name, timeout=...)` parks a run in `waiting` and releases worker/admission slots until a signal arrives.
- **Observability:** `ctx.emit(...)` adds custom events; `EventHooks` subscribes in-process; `log_context` propagates `run_id/stage/job/attempt` across threads, async jobs, and subprocesses.

## Documentation

| Goal | Start here |
| --- | --- |
| First run | [Install](docs/getting-started/install.md) -> [First flow](docs/getting-started/quickstart.md) |
| Model workflows | [Stages and jobs](docs/guides/stages.md), [Hooks](docs/guides/hooks.md) |
| Persist and resume | [State stores](docs/guides/state-stores.md), [State machine](docs/reference/state-machine.md) |
| Control and deploy | [Control plane](docs/guides/control-plane.md), [Deployment](docs/guides/deployment.md), [Observability](docs/guides/observability.md) |
| Coordinate concurrency | [Concurrency and waits](docs/guides/concurrency.md) |
| Manage live objects | [Resources and lifecycle](docs/guides/resources.md) |
| Read the contracts | [Python API](docs/reference/python-api.md), [Errors](docs/reference/errors.md) |
| Understand internals | [Architecture](docs/design/architecture.md), [Decisions](docs/design/decisions.md) |

## Scope & Boundaries

crawlflow targets single-host orchestration with explicit, inspectable state. Distributed scheduling, cross-host locks, Redis storage backends, multi-version flow hot deployment, and webhook/outbox delivery are intentionally left to the host or deployment layer. In-process `Policy` coordination applies within one process; use external locks when scaling across processes. The HTTP control plane is unauthenticated by default unless you supply an `auth` dependency.

## Development & Contributing

```bash
pip install -e ".[dev,docs]"

ruff check .
mypy src
pytest -q --cov=crawlflow --cov-report=term --cov-fail-under=100
mkdocs build --strict
```

See [Contributing](docs/contributing/index.md) for conventions, change-impact guidance, and the full pre-commit checklist.

## Ecosystem

- [purser](https://github.com/kusen-alpha/purser) — general-purpose resource leasing and scheduling
- [pcrawl](https://github.com/kusen-alpha/pcrawl) — Scrapy-inspired crawling runtime with native resource leases

## License

Proprietary. See [pyproject.toml](pyproject.toml) for package metadata.
