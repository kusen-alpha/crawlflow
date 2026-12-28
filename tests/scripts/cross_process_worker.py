"""Cross-process check driven by tests/test_cross_process.py.

Usage: cross_process_worker.py <mode> <db_path>
Modes: run (fresh flow run), worker (execute one pending retry command).
CF_FAIL=1 makes the work stage fail.
"""

import json
import os
import sys

from crawlflow import Flow, SQLiteStateStore, Stage, job
from crawlflow.worker import execute_pending_command


def make_client():
    return {"ok": True}


class Work(Stage[dict]):
    name = "work"

    @job(name="work")
    def work(self, ctx):
        assert ctx.acquire("client", make_client)["ok"]
        ctx.state["collected"] = True
        if os.environ.get("CF_FAIL") == "1":
            raise RuntimeError("forced failure")
        ctx.state["uploaded"] = True

    jobs = (work,)


class Resource(Stage[dict]):
    name = "resource"

    @job(name="resource")
    def resource(self, ctx):
        ctx.acquire("client", make_client)

    jobs = (resource,)
    next_stages = (Work,)


def build(db_path):
    flow = Flow(name="cross", entry=Resource)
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
