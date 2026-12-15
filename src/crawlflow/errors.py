"""Exception hierarchy for crawlflow."""

from __future__ import annotations


class CrawlflowError(Exception):
    """Base class for every crawlflow error."""


class FlowConfigError(CrawlflowError):
    """The flow definition is invalid (empty, duplicate or missing stage names)."""


class RunExistsError(CrawlflowError):
    """A run with the same run_id already exists in the store."""


class RunNotFoundError(CrawlflowError):
    """The requested run does not exist in the store."""


class RunLockedError(CrawlflowError):
    """Another owner currently holds the run lease.

    Raised when a second process (or a second drive in the same process) tries
    to execute a run that is already being driven elsewhere.
    """


class StateSerializationError(CrawlflowError):
    """A state payload cannot be encoded by the store's codec."""


class RunInterrupted(CrawlflowError):
    """A pause or cancel was observed at a checkpoint or while waiting for a permit.

    Raised from ``ctx.checkpoint()`` so a stage can bail out cooperatively; the
    engine then returns the stage to ``pending`` instead of failing the run.
    """


class SnapshotConflictError(CrawlflowError):
    """Optimistic concurrency failure: someone else wrote the snapshot first."""


class CommandError(CrawlflowError):
    """A control command is unknown or already completed."""


class StageTimeoutError(CrawlflowError):
    """A stage or job exceeded its declared timeout."""


class ProcessExecutionError(CrawlflowError):
    """A process-backend worker crashed or exited without a result."""


class WaitTimeoutError(CrawlflowError):
    """A ctx.wait call timed out before any matching signal arrived."""


class RunSuspended(CrawlflowError):
    """Internal control flow: a stage suspended on ctx.wait."""

    def __init__(
        self, name: str, timeout: float | None = None, job: str | None = None
    ) -> None:
        super().__init__(f"waiting for signal {name!r}")
        self.name = name
        self.timeout = timeout
        self.job = job
