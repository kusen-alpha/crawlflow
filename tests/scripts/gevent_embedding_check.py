"""Runs sync flows inside a gevent-monkey-patched process.

Async stages are intentionally unsupported under gevent patching (a fresh
asyncio loop would fight the greenlet scheduler), so this check verifies both
that sync flows work and that an async stage fails with a clear message.
"""

import asyncio
import os
import tempfile
import time

import gevent.monkey

gevent.monkey.patch_all()

from crawlflow import Flow, SQLiteStateStore, stage  # noqa: E402


def first(ctx):
    time.sleep(0.01)
    ctx.state["first_done"] = True


def second(ctx):
    time.sleep(0.01)
    ctx.state["second_done"] = True


async def async_stage(ctx):
    await asyncio.sleep(0.01)


def main():
    db_path = os.path.join(tempfile.mkdtemp(), "runs.db")
    store = SQLiteStateStore(db_path)

    flow = Flow(
        name="gevent",
        entry=("first",),
        stages=[
            stage(name="first", next_stages=("second",))(first),
            stage(name="second")(second),
        ],
    )
    engine = flow.build(store=store)
    try:
        snapshot = engine.run(run_id="g1")
    finally:
        engine.close()

    assert snapshot.status.value == "succeeded", snapshot.status
    assert snapshot.state == {"first_done": True, "second_done": True}, snapshot.state

    async_flow = Flow(
        name="gevent_async", entry=("a",), stages=[stage(name="a")(async_stage)]
    )
    async_engine = async_flow.build(store=store)
    try:
        failed = async_engine.run(run_id="g2")
    finally:
        async_engine.close()

    assert failed.status.value == "failed", failed.status
    assert "gevent" in (failed.stages["a"].error or ""), failed.stages["a"].error
    print("GEVENT-OK")


if __name__ == "__main__":
    main()
