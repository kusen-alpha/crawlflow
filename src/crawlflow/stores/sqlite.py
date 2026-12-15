"""SQLite StateStore reference implementation (WAL, cross-process, CAS writes)."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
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
    SignalRecord,
    StageSnapshot,
    event_from_dict,
    job_to_dict,
    stage_from_dict,
    waits_from_list,
    waits_to_list,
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
    labels TEXT NOT NULL DEFAULT '{}',
    priority INTEGER NOT NULL DEFAULT 0,
    waits TEXT NOT NULL DEFAULT '[]'
);
CREATE TABLE IF NOT EXISTS run_stages (
    run_id TEXT NOT NULL,
    name TEXT NOT NULL,
    status TEXT NOT NULL,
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
    kind TEXT NOT NULL DEFAULT 'start',
    due_at REAL NOT NULL DEFAULT 0,
    priority INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS run_leases (
    run_id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    expires_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS run_signals (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    name TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at REAL NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    acked_at REAL
);
CREATE INDEX IF NOT EXISTS idx_commands_status ON commands (status, created_at, id);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs (status, updated_at);
CREATE INDEX IF NOT EXISTS idx_signals_run ON run_signals (run_id, name, status, created_at);
"""

_COMMAND_COLUMNS = (
    "id, run_id, stage, status, created_at, claimed_at, claimed_by, done_at, result, kind, "
    "due_at, priority"
)
_COMMAND_COLUMNS_QUALIFIED = (
    "c.id, c.run_id, c.stage, c.status, c.created_at, c.claimed_at, c.claimed_by, "
    "c.done_at, c.result, c.kind, c.due_at, c.priority"
)
_COMMAND_COLUMN_COUNT = len(_COMMAND_COLUMNS.split(","))

_STAGE_COLUMNS = (
    "name, status, visits, started_at, finished_at, error, jobs, partial_state"
)
_STAGE_PLACEHOLDERS = ", ".join("?" for _ in range(len(_STAGE_COLUMNS.split(","))))

_RUN_COLUMNS = (
    "run_id, flow_name, status, version, created_at, updated_at, error, "
    "labels, priority, waits"
)


class SQLiteStateStore:
    """Single-file store that is safe to share between processes on one host.

    The schema is created fresh; there is no migration path from older databases.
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

    def _dumps_state(self, state: Any) -> str:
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
                    "updated_at, state, error, labels, priority, waits) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        snapshot.run_id,
                        snapshot.flow_name,
                        snapshot.status.value,
                        1,
                        snapshot.created_at,
                        snapshot.updated_at,
                        state_json,
                        snapshot.error,
                        json.dumps(snapshot.labels, ensure_ascii=False),
                        snapshot.priority,
                        json.dumps(waits_to_list(snapshot.waits), ensure_ascii=False),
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
                f"{state_column}, error, labels, priority, waits "
                "FROM runs WHERE run_id = ?",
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
                    "visits": stage_row[2],
                    "started_at": stage_row[3],
                    "finished_at": stage_row[4],
                    "error": stage_row[5],
                    "jobs": json.loads(stage_row[6]),
                    "partial_state": (
                        self._codec.loads(stage_row[7])
                        if stage_row[7] is not None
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
            labels=json.loads(row[8]) if row[8] else {},
            priority=row[9],
            waits=waits_from_list(json.loads(row[10])) if row[10] else [],
        )

    def run_status(self, *, run_id: str) -> RunStatus | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT status FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
        return RunStatus(row[0]) if row is not None else None

    def save_snapshot(self, *, snapshot: RunSnapshot, expected_version: int) -> int:
        """Write only what changed, keeping the CAS version guard intact."""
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
            columns = [
                "status = ?",
                "version = ?",
                "updated_at = ?",
                "error = ?",
                "labels = ?",
                "priority = ?",
                "waits = ?",
            ]
            params: list[Any] = [
                snapshot.status.value,
                expected_version + 1,
                snapshot.updated_at,
                snapshot.error,
                json.dumps(snapshot.labels, ensure_ascii=False),
                snapshot.priority,
                json.dumps(waits_to_list(snapshot.waits), ensure_ascii=False),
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
                    "status = excluded.status, visits = excluded.visits, "
                    "started_at = excluded.started_at, "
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

    def runs(
        self,
        *,
        status: RunStatus | None = None,
        labels: Mapping[str, str] | None = None,
        limit: int = 50,
    ) -> list[RunSummary]:
        query = (
            "SELECT run_id, flow_name, status, created_at, updated_at, error, "
            "labels, priority FROM runs"
        )
        params: list[Any] = []
        if status is not None:
            query += " WHERE status = ?"
            params.append(status.value)
        query += " ORDER BY updated_at DESC"
        with self._connect() as connection:
            rows = connection.execute(query, params).fetchall()
        results: list[RunSummary] = []
        for row in rows:
            summary = _summary_from_row(row)
            if labels and any(summary.labels.get(k) != v for k, v in labels.items()):
                continue
            results.append(summary)
            if len(results) >= limit:
                break
        return results

    def enqueue_command(
        self,
        *,
        run_id: str,
        stage: str | None = None,
        kind: CommandKind = CommandKind.START,
        due_at: float | None = None,
        priority: int = 0,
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
                "AND status = 'pending' "
                "ORDER BY created_at LIMIT 1",
                (run_id, stage, kind.value),
            ).fetchone()
            if existing is not None:
                return _command_from_row(existing)
            created = self._clock()
            command = Command(
                id=uuid.uuid4().hex,
                run_id=run_id,
                stage=stage,
                status=CommandStatus.PENDING,
                created_at=created,
                kind=kind,
                due_at=created if due_at is None else due_at,
                priority=priority,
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
                    command.due_at,
                    command.priority,
                ),
            )
            return command

    def claim_command(self, *, worker_id: str, now: float | None = None) -> Command | None:
        moment = self._clock() if now is None else now
        with self._lock, self._transaction() as connection:
            if self._command_lease is not None:
                connection.execute(
                    "UPDATE commands SET status = 'pending', claimed_at = NULL, claimed_by = NULL "
                    "WHERE status = 'claimed' AND claimed_at IS NOT NULL AND claimed_at <= ?",
                    (self._clock() - self._command_lease,),
                )
            row = connection.execute(
                "SELECT " + _COMMAND_COLUMNS_QUALIFIED + " FROM commands c "
                "JOIN runs r ON r.run_id = c.run_id "
                "WHERE c.status = 'pending' AND c.due_at <= ? AND r.status = 'running' "
                "ORDER BY c.priority DESC, c.due_at, c.created_at, c.id LIMIT 1",
                (moment,),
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

    def next_pending_due(self, *, run_id: str) -> float | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT MIN(due_at) FROM commands WHERE run_id = ? AND status = 'pending'",
                (run_id,),
            ).fetchone()
        return None if row is None or row[0] is None else float(row[0])

    def has_open_command(self, *, run_id: str) -> bool:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT 1 FROM commands WHERE run_id = ? "
                "AND status IN ('pending', 'claimed') LIMIT 1",
                (run_id,),
            ).fetchone()
        return row is not None

    def try_admit_run(
        self,
        *,
        run_id: str,
        active_limit: int | None,
        label_limits: Mapping[str, int] | None,
        now: float | None = None,
    ) -> bool:
        with self._lock, self._transaction() as connection:
            target = connection.execute(
                "SELECT status, labels, version FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if target is None or target[0] != RunStatus.QUEUED.value:
                return False
            active_rows = connection.execute(
                "SELECT labels FROM runs WHERE status = ?", (RunStatus.RUNNING.value,)
            ).fetchall()
            active_labels = [json.loads(row[0]) if row[0] else {} for row in active_rows]
            if active_limit is not None and len(active_labels) >= active_limit:
                return False
            target_labels = json.loads(target[1]) if target[1] else {}
            for spec, limit in (label_limits or {}).items():
                key, sep, value = spec.partition(":")
                if not sep or target_labels.get(key) != value:
                    continue
                matching = sum(1 for labels in active_labels if labels.get(key) == value)
                if matching >= limit:
                    return False
            updated_at = self._clock() if now is None else now
            cursor = connection.execute(
                "UPDATE runs SET status = ?, version = version + 1, updated_at = ? "
                "WHERE run_id = ? AND status = ?",
                (RunStatus.RUNNING.value, updated_at, run_id, RunStatus.QUEUED.value),
            )
            return cursor.rowcount > 0

    def add_signal(self, *, run_id: str, name: str, payload: Any = None) -> SignalRecord:
        try:
            payload_json = self._codec.dumps(payload)
        except (TypeError, ValueError) as error:
            raise StateSerializationError(f"signal payload is not serializable: {error}") from error
        with self._lock, self._transaction() as connection:
            exists = connection.execute(
                "SELECT 1 FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if exists is None:
                raise RunNotFoundError(f"run {run_id!r} not found")
            created = self._clock()
            record = SignalRecord(
                id=uuid.uuid4().hex,
                run_id=run_id,
                name=name,
                payload=payload,
                created_at=created,
            )
            connection.execute(
                "INSERT INTO run_signals (id, run_id, name, payload, created_at, status, acked_at) "
                "VALUES (?, ?, ?, ?, ?, 'pending', NULL)",
                (record.id, run_id, name, payload_json, created),
            )
            return record

    def pending_signals(
        self, *, run_id: str, name: str | None = None
    ) -> list[SignalRecord]:
        query = (
            "SELECT id, run_id, name, payload, created_at, status, acked_at "
            "FROM run_signals WHERE run_id = ? AND status = 'pending'"
        )
        params: list[Any] = [run_id]
        if name is not None:
            query += " AND name = ?"
            params.append(name)
        query += " ORDER BY created_at, id"
        with self._connect() as connection:
            rows = connection.execute(query, params).fetchall()
        return [
            SignalRecord(
                id=row[0],
                run_id=row[1],
                name=row[2],
                payload=self._codec.loads(row[3]),
                created_at=row[4],
                status=row[5],
                acked_at=row[6],
            )
            for row in rows
        ]

    def ack_signals(self, *, signal_ids: Sequence[str]) -> None:
        with self._lock, self._transaction() as connection:
            for signal_id in signal_ids:
                connection.execute(
                    "UPDATE run_signals SET status = 'acked', acked_at = ? "
                    "WHERE id = ? AND status = 'pending'",
                    (self._clock(), signal_id),
                )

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
        labels=json.loads(row[6]) if row[6] else {},
        priority=row[7],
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
        due_at=row[10],
        priority=row[11],
    )
