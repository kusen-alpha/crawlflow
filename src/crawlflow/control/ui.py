"""Minimal built-in control console page."""

from __future__ import annotations

import json
from pathlib import Path


def ui_html(*, api_prefix: str = "/runs") -> str:
    """Return the single-file console HTML wired to ``api_prefix``."""
    template = Path(__file__).with_name("ui.html").read_text(encoding="utf-8")
    return template.replace("__API_PREFIX_JSON__", json.dumps(api_prefix))
