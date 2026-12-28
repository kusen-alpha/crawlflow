"""Minimal built-in control console page."""

from __future__ import annotations

import json
from pathlib import Path


def ui_html(*, api_prefix: str = "/api/v1", ui_prefix: str = "/ui") -> str:
    """Return the single-file console HTML wired to the v1 API at ``api_prefix``."""
    flows_prefix = f"{api_prefix.rstrip('/')}/flows"
    template = Path(__file__).with_name("ui.html").read_text(encoding="utf-8")
    return (
        template.replace("__API_PREFIX_JSON__", json.dumps(api_prefix))
        .replace("__UI_PREFIX_JSON__", json.dumps(ui_prefix))
        .replace("__FLOWS_PREFIX_JSON__", json.dumps(flows_prefix))
    )
