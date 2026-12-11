"""SQLite StateStore reference implementation (WAL, cross-process, CAS writes)."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from typing import Any

from ..errors import (
    CommandError,
    RunExistsError,
    RunNotFoundError,
    SnapshotConflictError,
    StateSerializationError,
)
from ..state import (
    Codec,
    Command,
    CommandKind,
    CommandStatus,
    JsonCodec,
    RunEvent,
    RunSnapshot,
    RunStatus,
    RunSummary,
    StageSnapshot,
    event_from_dict,
    job_to_dict,
    stage_from_dict,
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    flow_name TEXT NOT NULL,
    status TEXT NOT NULL,
    version INTEGER NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    state TEXT NOT NULL,
    error TEXT,
    parent_run_id TEXT
);
CREATE TABLE IF NOT EXISTS run_stages (
    run_id TEXT NOT NULL,
    name TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    visits INTEGER NOT NULL,
    started_at REAL,
    finished_at REAL,
    error TEXT,
    jobs TEXT NOT NULL DEFAULT '{}',
    partial_state TEXT,
    PRIMARY KEY (run_id, name)
);
CREATE TABLE IF NOT EXISTS events (
    run_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    type TEXT NOT NULL,
    at REAL NOT NULL,
    stage TEXT,
    data TEXT NOT NULL,
    PRIMARY KEY (run_id, seq)
);
CREATE TABLE IF NOT EXISTS commands (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    stage TEXT,
    status TEXT NOT NULL,
    created_at REAL NOT NULL,
    claimed_at REAL,
    claimed_by TEXT,
    done_at REAL,
    result TEXT,
    kind TEXT NOT NULL DEFAULT 'start'
);
CREATE TABLE IF NOT EXISTS run_leases (
    run_id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    expires_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_commands_status ON commands (status, created_at, id);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs (status, updated_at);
CREATE INDEX IF NOT EXISTS idx_runs_parent ON runs (parent_run_id, created_at);
"""

_COMMAND_COLUMNS = (
    "id, run_id, stage, status, created_at, claimed_at, claimed_by, done_at, result, kind"
)
_COMMAND_COLUMN_COUNT = len(_COMMAND_COLUMNS.split(","))

_STAGE_COLUMNS = (
    "name, status, attempts, visits, started_at, finished_at, error, jobs, partial_state"
)
_STAGE_PLACEHOLDERS = ", ".join("?" for _ in range(len(_STAGE_COLUMNS.split(","))))


class SQLiteStateStore:
    """Single-file store that is safe to share between processes on one host.

    The schema is created fresh; there is no migration path from 0.2 databases.
    """

    def __init__(
        self,
        path: str,
        *,
        max_events_per_run: int | None = None,
        codec: Codec | None = None,
        busy_timeout: float = 5.0,
        command_lease: float | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if max_events_per_run is not None and max_events_per_run < 1:
            raise ValueError("max_events_per_run must be >= 1")
        if command_lease is not None and command_lease <= 0:
            raise ValueError("command_lease must be > 0")
        if str(path) == ":memory:":
            raise ValueError(
                "SQLiteStateStore requires a file path; "
                "use InMemoryStateStore for process-local runs"
            )
        self._path = str(path)
        self._max_events = max_events_per_run
        self._codec: Codec = codec if codec is not None else JsonCodec()
        self._busy_timeout = busy_timeout
        self._command_lease = command_lease
        self._clock = clock if clock is not None else time.time
        self._lock = threading.RLock()
        with self._connect() as connection:
            connection.executescript(_SCHEMA)

    @property
    def command_lease(self) -> float | None:
        return self._command_lease

    def check_state(self, *, state: dict[str, Any]) -> None:
        self._dumps_state(state)

    def _dumps_state(self, state: dict[str, Any]) -> str:
        try:
            return self._codec.dumps(state)
        except (TypeError, ValueError) as error:
            raise StateSerializationError(f"state is not serializable: {error}") from error

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(
            self._path, timeout=self._busy_timeout, isolation_level=None
        )
        try:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute(f"PRAGMA busy_timeout={int(self._busy_timeout * 1000)}")
            yield connection
        finally:
            connection.close()

    @contextlib.contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            connection.execute("COMMIT")

    def create_run(self, *, snapshot: RunSnapshot) -> RunSnapshot:
        state_json = self._dumps_state(snapshot.state)
        with self._lock, self._transaction() as connection:
            try:
                connection.execute(
                    "INSERT INTO runs (run_id, flow_name, status, version, created_at, "
                    "updated_at, state, error, parent_run_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        snapshot.run_id,
                        snapshot.flow_name,
                        snapshot.status.value,
                        1,
                        snapshot.created_at,
                        snapshot.updated_at,
                        state_json,
                        snapshot.error,
                        snapshot.parent_run_id,
                    ),
                )
            except sqlite3.IntegrityError as error:
                raise RunExistsError(f"run {snapshot.run_id!r} already exists") from error
            connection.executemany(
                f"INSERT INTO run_stages (run_id, {_STAGE_COLUMNS}) "
                f"VALUES (?, {_STAGE_PLACEHOLDERS})",
                [
                    (snapshot.run_id, *self._stage_row(stage))
                    for stage in snapshot.stages.values()
                ],
            )
        stored = snapshot
        stored.version = 1
        return stored

    def snapshot(self, *, run_id: str, include_state: bool = True) -> RunSnapshot | None:
        state_column = "state" if include_state else "'{}' AS state"
        with self._connect() as connection:
            row = connection.execute(
                "SELECT run_id, flow_name, status, version, created_at, updated_at, "
                f"{state_column}, error, parent_run_id FROM runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            if row is None:
                return None
            stage_rows = connection.execute(
                f"SELECT {_STAGE_COLUMNS} FROM run_stages WHERE run_id = ?",
                (run_id,),
            ).fetchall()
        stages = {
            stage_row[0]: stage_from_dict(
                {
                    "name": stage_row[0],
                    "status": stage_row[1],
                    "attempts": stage_row[2],
                    "visits": stage_row[3],
                    "started_at": stage_row[4],
                    "finished_at": stage_row[5],
                    "error": stage_row[6],
                    "jobs": json.loads(stage_row[7]),
                    "partial_state": (
                        self._codec.loads(stage_row[8])
                        if stage_row[8] is not None
                        else None
                    ),
                }
            )
            for stage_row in stage_rows
        }
        return RunSnapshot(
            run_id=row[0],
            flow_name=row[1],
            status=RunStatus(row[2]),
            version=row[3],
            created_at=row[4],
            updated_at=row[5],
            stages=stages,
            state=self._codec.loads(row[6]) if include_state else {},
            error=row[7],
            parent_run_id=row[8],
        )

    def run_status(self, *, run_id: str) -> RunStatus | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT status FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
        return RunStatus(row[0]) if row is not None else None

    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int:
        """Write only what changed: the runs row keeps its state blob when untouched,
        and stage rows are upserted only when their content differs."""
        state_json = self._dumps_state(snapshot.state)
        with self._lock, self._transaction() as connection:
            row = connection.execute(
                "SELECT version, state FROM runs WHERE run_id = ?", (snapshot.run_id,)
            ).fetchone()
            if row is None:
                raise RunNotFoundError(f"run {snapshot.run_id!r} not found")
            if row[0] != expected_version:
                raise SnapshotConflictError(
                    f"run {snapshot.run_id!r} was modified concurrently "
                    f"(expected version {expected_version}, found {row[0]})"
                )
            columns = ["status = ?", "version = ?", "updated_at = ?", "error = ?"]
            params: list[Any] = [
                snapshot.status.value,
                expected_version + 1,
                snapshot.updated_at,
                snapshot.error,
            ]
            if row[1] != state_json:
                columns.append("state = ?")
                params.append(state_json)
            params.append(snapshot.run_id)
            connection.execute(
                f"UPDATE runs SET {', '.join(columns)} WHERE run_id = ?", params
            )
            existing = {
                stage_row[0]: stage_row
                for stage_row in connection.execute(
                    f"SELECT {_STAGE_COLUMNS} FROM run_stages WHERE run_id = ?",
                    (snapshot.run_id,),
                ).fetchall()
            }
            changed = [
                (snapshot.run_id, *self._stage_row(stage))
                for stage in snapshot.stages.values()
                if existing.get(stage.name) != self._stage_row(stage)
            ]
            if changed:
                connection.executemany(
                    f"INSERT INTO run_stages (run_id, {_STAGE_COLUMNS}) "
                    f"VALUES (?, {_STAGE_PLACEHOLDERS}) "
                    "ON CONFLICT(run_id, name) DO UPDATE SET "
                    "status = excluded.status, attempts = excluded.attempts, "
                    "visits = excluded.visits, started_at = excluded.started_at, "
                    "finished_at = excluded.finished_at, error = excluded.error, "
                    "jobs = excluded.jobs, partial_state = excluded.partial_state",
                    changed,
                )
        return expected_version + 1

    def append_event(self, *, event: RunEvent) -> RunEvent:
        with self._lock, self._transaction() as connection:
            exists = connection.execute(
                "SELECT 1 FROM runs WHERE run_id = ?", (event.run_id,)
            ).fetchone()
            if exists is None:
                raise RunNotFoundError(f"run {event.run_id!r} not found")
            row = connection.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM events WHERE run_id = ?", (event.run_id,)
            ).fetchone()
            seq = int(row[0]) + 1
            connection.execute(
                "INSERT INTO events (run_id, seq, type, at, stage, data) VALUES (?, ?, ?, ?, ?, ?)",
                (
                    event.run_id,
                    seq,
                    event.type.value,
                    event.at,
                    event.stage,
                    json.dumps(dict(event.data), ensure_ascii=False),
                ),
            )
            if self._max_events is not None:
                cutoff = seq - self._max_events
                if cutoff > 0:
                    connection.execute(
                        "DELETE FROM events WHERE run_id = ? AND seq <= ?",
                        (event.run_id, cutoff),
                    )
        return RunEvent(
            run_id=event.run_id,
            seq=seq,
            type=event.type,
            at=event.at,
            stage=event.stage,
            data=dict(event.data),
        )

    def events(
        self,
        *,
        run_id: str,
        after_seq: int | None = None,
        limit: int | None = None,
    ) -> list[RunEvent]:
        threshold = after_seq if after_seq is not None else 0
        query = (
            "SELECT run_id, seq, type, at, stage, data FROM events "
            "WHERE run_id = ? AND seq > ? ORDER BY seq"
        )
        params: list[Any] = [run_id, threshold]
        if limit is not None:
            query += " LIMIT ?"
            params.append(limit)
        with self._connect() as connection:
            rows = connection.execute(query, params).fetchall()
        return [
            event_from_dict(
                {
                    "run_id": row[0],
                    "seq": row[1],
                    "type": row[2],
                    "at": row[3],
                    "stage": row[4],
                    "data": json.loads(row[5]),
                }
            )
            for row in rows
        ]

    def runs(self, *, status: RunStatus | None = None, limit: int = 50) -> list[RunSummary]:
        query = (
            "SELECT run_id, flow_name, status, created_at, updated_at, error, parent_run_id "
            "FROM runs"
        )
        params: list[Any] = []
        if status is not None:
            query += " WHERE status = ?"
            params.append(status.value)
        query += " ORDER BY updated_at DESC LIMIT ?"
        params.append(limit)
        with self._connect() as connection:
            rows = connection.execute(query, params).fetchall()
        return [_summary_from_row(row) for row in rows]

    def children(self, *, run_id: str) -> list[RunSummary]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT run_id, flow_name, status, created_at, updated_at, error, "
                "parent_run_id FROM runs WHERE parent_run_id = ? ORDER BY created_at",
                (run_id,),
            ).fetchall()
        return [_summary_from_row(row) for row in rows]

    def enqueue_command(
        self,
        *,
        run_id: str,
        stage: str | None = None,
        kind: CommandKind = CommandKind.START,
    ) -> Command:
        with self._lock, self._transaction() as connection:
            run_exists = connection.execute(
                "SELECT 1 FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if run_exists is None:
                raise RunNotFoundError(f"run {run_id!r} not found")
            existing = connection.execute(
                "SELECT " + _COMMAND_COLUMNS + " FROM commands "
                "WHERE run_id = ? AND stage IS ? AND kind = ? "
                "AND status IN ('pending', 'claimed') "
                "ORDER BY created_at LIMIT 1",
                (run_id, stage, kind.value),
            ).fetchone()
            if existing is not None:
                return _command_from_row(existing)
            command = Command(
                id=uuid.uuid4().hex,
                run_id=run_id,
                stage=stage,
                status=CommandStatus.PENDING,
                created_at=self._clock(),
                kind=kind,
            )
            placeholders = ", ".join("?" for _ in range(_COMMAND_COLUMN_COUNT))
            connection.execute(
                f"INSERT INTO commands ({_COMMAND_COLUMNS}) VALUES ({placeholders})",
                (
                    command.id,
                    command.run_id,
                    command.stage,
                    command.status.value,
                    command.created_at,
                    command.claimed_at,
                    command.claimed_by,
                    command.done_at,
                    command.result,
                    command.kind.value,
                ),
            )
            return command

    def claim_command(self, *, worker_id: str) -> Command | None:
        with self._lock, self._transaction() as connection:
            if self._command_lease is not None:
                connection.execute(
                    "UPDATE commands SET status = 'pending', claimed_at = NULL, claimed_by = NULL "
                    "WHERE status = 'claimed' AND claimed_at IS NOT NULL AND claimed_at <= ?",
                    (self._clock() - self._command_lease,),
                )
            row = connection.execute(
                "SELECT " + _COMMAND_COLUMNS + " FROM commands "
                "WHERE status = 'pending' ORDER BY created_at, id LIMIT 1"
            ).fetchone()
            if row is None:
                return None
            command = _command_from_row(row)
            claimed_at = self._clock()
            connection.execute(
                "UPDATE commands SET status = 'claimed', claimed_at = ?, claimed_by = ? "
                "WHERE id = ? AND status = 'pending'",
                (claimed_at, worker_id, command.id),
            )
            command.status = CommandStatus.CLAIMED
            command.claimed_at = claimed_at
            command.claimed_by = worker_id
            return command

    def renew_command(self, *, command_id: str, worker_id: str) -> bool:
        with self._lock, self._transaction() as connection:
            cursor = connection.execute(
                "UPDATE commands SET claimed_at = ? "
                "WHERE id = ? AND claimed_by = ? AND status = 'claimed'",
                (self._clock(), command_id, worker_id),
            )
            return cursor.rowcount > 0

    def complete_command(self, *, command_id: str, result: str, worker_id: str) -> None:
        with self._lock, self._transaction() as connection:
            cursor = connection.execute(
                "UPDATE commands SET status = 'done', done_at = ?, result = ? "
                "WHERE id = ? AND status = 'claimed' AND claimed_by = ?",
                (self._clock(), result, command_id, worker_id),
            )
            if cursor.rowcount == 0:
                raise CommandError(
                    f"command {command_id!r} not found or not claimed by {worker_id!r}"
                )

    def claim_run(self, *, run_id: str, owner: str, lease: float) -> bool:
        if lease <= 0:
            raise ValueError("lease must be > 0")
        now = self._clock()
        with self._lock, self._transaction() as connection:
            exists = connection.execute(
                "SELECT 1 FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if exists is None:
                raise RunNotFoundError(f"run {run_id!r} not found")
            cursor = connection.execute(
                "INSERT INTO run_leases (run_id, owner, expires_at) VALUES (?, ?, ?) "
                "ON CONFLICT(run_id) DO UPDATE SET "
                "owner = excluded.owner, expires_at = excluded.expires_at "
                "WHERE run_leases.expires_at <= ? OR run_leases.owner = ?",
                (run_id, owner, now + lease, now, owner),
            )
            return cursor.rowcount > 0

    def renew_run(self, *, run_id: str, owner: str, lease: float) -> bool:
        if lease <= 0:
            raise ValueError("lease must be > 0")
        with self._lock, self._transaction() as connection:
            cursor = connection.execute(
                "UPDATE run_leases SET expires_at = ? WHERE run_id = ? AND owner = ?",
                (self._clock() + lease, run_id, owner),
            )
            return cursor.rowcount > 0

    def release_run(self, *, run_id: str, owner: str) -> None:
        with self._lock, self._transaction() as connection:
            connection.execute(
                "DELETE FROM run_leases WHERE run_id = ? AND owner = ?", (run_id, owner)
            )

    def run_owner(self, *, run_id: str) -> str | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT owner FROM run_leases WHERE run_id = ? AND expires_at > ?",
                (run_id, self._clock()),
            ).fetchone()
        return row[0] if row is not None else None

    def _stage_row(self, stage: StageSnapshot) -> tuple[Any, ...]:
        jobs = json.dumps(
            {name: job_to_dict(job) for name, job in stage.jobs.items()},
            ensure_ascii=False,
            sort_keys=True,
        )
        partial = (
            self._codec.dumps(stage.partial_state)
            if stage.partial_state is not None
            else None
        )
        return (
            stage.name,
            stage.status.value,
            stage.attempts,
            stage.visits,
            stage.started_at,
            stage.finished_at,
            stage.error,
            jobs,
            partial,
        )


def _summary_from_row(row: Any) -> RunSummary:
    return RunSummary(
        run_id=row[0],
        flow_name=row[1],
        status=RunStatus(row[2]),
        created_at=row[3],
        updated_at=row[4],
        error=row[5],
        parent_run_id=row[6],
    )


def _command_from_row(row: Any) -> Command:
    return Command(
        id=row[0],
        run_id=row[1],
        stage=row[2],
        status=CommandStatus(row[3]),
        created_at=row[4],
        claimed_at=row[5],
        claimed_by=row[6],
        done_at=row[7],
        result=row[8],
        kind=CommandKind(row[9]),
    )
