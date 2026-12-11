from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

from crawlflow import ControlPlane, EventType, SQLiteStateStore

SCRIPT = Path(__file__).parent / "scripts" / "cross_process_worker.py"


def run_script(mode: str, db_path: Path, *, fail: bool) -> list[dict[str, Any]]:
    env = {**os.environ, "CF_FAIL": "1" if fail else "0"}
    result = subprocess.run(
        [sys.executable, str(SCRIPT), mode, str(db_path)],
        capture_output=True,
        text=True,
        env=env,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def test_run_worker_sqlite_retry_roundtrip(tmp_path: Path) -> None:
    db_path = tmp_path / "runs.db"

    run_output = run_script("run", db_path, fail=True)[-1]
    assert run_output["status"] == "failed"
    assert run_output["state"] == {}

    store = SQLiteStateStore(db_path)
    snapshot = store.snapshot(run_id="x1")
    assert snapshot.status.value == "failed"
    assert snapshot.state == {}

    seqs = [event.seq for event in store.events(run_id="x1")]
    assert seqs == list(range(1, len(seqs) + 1))

    command = ControlPlane(store=store).retry(run_id="x1", stage="work")
    assert command["status"] == "pending"

    claimed, resumed = run_script("worker", db_path, fail=False)
    assert claimed["claimed"] == command["id"]
    assert resumed["status"] == "succeeded"
    assert resumed["state"] == {"collected": True, "uploaded": True}

    snapshot = store.snapshot(run_id="x1")
    assert snapshot.status.value == "succeeded"
    assert [stage.status.value for stage in snapshot.stages.values()] == [
        "succeeded",
        "succeeded",
    ]

    events = store.events(run_id="x1")
    seqs = [event.seq for event in events]
    assert seqs == list(range(1, len(seqs) + 1))
    assert events[-1].type is EventType.COMMAND_DONE
    assert events[-1].data["result"] == "ok"
    resource_starts = [
        event
        for event in events
        if event.type is EventType.STAGE_STARTED and event.stage == "resource"
    ]
    # the resource stage succeeded once; the resumed worker rebuilds the
    # runtime object lazily instead of replaying the stage
    assert len(resource_starts) == 1
