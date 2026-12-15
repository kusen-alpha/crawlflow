"""Run-scoped logging context propagated across threads and processes."""

from __future__ import annotations

import contextvars
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

_CURRENT: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "crawlflow_log_context", default=None
)

_FIELDS = ("run_id", "stage", "job", "attempt")


def current_log_context() -> dict[str, Any]:
    """Return a copy of the active crawlflow logging context."""
    value = _CURRENT.get()
    return dict(value) if value is not None else {}


@contextmanager
def log_context(**fields: Any) -> Iterator[None]:
    """Bind fields for the duration of the block (merging with existing fields)."""
    merged = current_log_context()
    for key, value in fields.items():
        if value is None:
            merged.pop(key, None)
        else:
            merged[key] = value
    token = _CURRENT.set(merged)
    try:
        yield
    finally:
        _CURRENT.reset(token)


def _set_context(values: dict[str, Any]) -> contextvars.Token[dict[str, Any] | None]:
    return _CURRENT.set(dict(values))


def _reset_context(token: contextvars.Token[dict[str, Any] | None]) -> None:
    _CURRENT.reset(token)


class LogContextFilter(logging.Filter):
    """Attach active crawlflow fields to LogRecords as ``crawlflow_*``."""

    def filter(self, record: logging.LogRecord) -> bool:
        context = current_log_context()
        for field in _FIELDS:
            setattr(record, f"crawlflow_{field}", context.get(field))
        return True


def install_log_context_filter(logger: logging.Logger | None = None) -> LogContextFilter:
    """Install a LogContextFilter on all handlers of ``logger`` (root by default)."""
    target = logger if logger is not None else logging.getLogger()
    filter_ = LogContextFilter()
    for handler in target.handlers:
        if not any(isinstance(item, LogContextFilter) for item in handler.filters):
            handler.addFilter(filter_)
    return filter_
