from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parent / "scripts" / "gevent_embedding_check.py"


@pytest.mark.skipif(sys.version_info < (3, 10), reason="package requires 3.10+")
def test_engine_runs_inside_gevent_patched_process() -> None:
    pytest.importorskip("gevent")
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    assert "GEVENT-OK" in result.stdout
