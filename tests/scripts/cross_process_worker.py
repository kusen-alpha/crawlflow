"""Cross-process check driven by tests/test_cross_process.py.

Usage: cross_process_worker.py <mode> <db_path>
Modes: run (fresh flow run), worker (execute one pending retry command).
CF_FAIL=1 makes the work stage fail.
"""

import json
import os
import sys

from crawlflow import (
    Flow,
    RetryPolicy,
    SQLiteStateStore,
    stage,
)
from crawlflow.worker import execute_pending_command


def make_client():
    return {"ok": True}


@stage(name="resource", next_stages=("work",))
def resource(ctx):
    ctx.acquire("client", make_client)


@stage(name="work", retry=RetryPolicy(max_attempts=1))
def work(ctx):
    assert ctx.acquire("client", make_client)["ok"]
    ctx.state["collected"] = True
    if os.environ.get("CF_FAIL") == "1":
        raise RuntimeError("forced failure")
    ctx.state["uploaded"] = True


def build(db_path):
    flow = Flow(name="cross", entry=("resource",), stages=[resource, work])
    store = SQLiteStateStore(db_path)
    return flow.build(store=store), store


def main():
    mode, db_path = sys.argv[1], sys.argv[2]
    engine, store = build(db_path)
    try:
        if mode == "run":
            snapshot = engine.run(run_id="x1")
            print(json.dumps({"status": snapshot.status.value, "state": snapshot.state}))
        elif mode == "worker":
            command = execute_pending_command(engine=engine, store=store, worker_id="w1")
            print(json.dumps({"claimed": None if command is None else command.id}))
            snapshot = store.snapshot(run_id="x1")
            print(json.dumps({"status": snapshot.status.value, "state": snapshot.state}))
        else:
            raise SystemExit(f"unknown mode {mode}")
    finally:
        engine.close()


if __name__ == "__main__":
    main()
