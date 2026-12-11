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


class ContractError(CrawlflowError):
    """A stage violated its declared state contract or branched to an unknown stage.

    Contract errors are programming errors: the engine fails the run without
    retrying and without applying ``on_error``.
    """


class CommandError(CrawlflowError):
    """A control command is unknown or already completed."""


class StageTimeoutError(CrawlflowError):
    """A stage exceeded its declared timeout."""


class SubRunError(CrawlflowError):
    """A sub-run launched by a stage did not finish successfully."""
