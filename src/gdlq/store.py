"""SQLite-backed store for queued failures.

This is the part of the system that has to be right. It records what failed, how many
times, and when the sweep may try again — and it is safe for two processes to share one
database: claiming a row takes a lease, every write is fenced by that token, and a
process that dies mid-request leaves an expiring lease rather than a row nobody can
recover.

Standard library only (``sqlite3``). WAL is on, so ``gdlq stats` runs while a worker is
draining without blocking it.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from typing import Any, Self

from .errors import LeaseExpired, LeaseLost, StoreError
from .fingerprint import fingerprint as build_fingerprint
from .fingerprint import signature, token
from .graphql import GraphQLErrorInfo, Operation
from .model import (
    OPEN_STATUSES,
    Attempt,
    Entry,
    FailureKind,
    Lease,
    Stats,
    Status,
)

SCHEMA_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS entries (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    fingerprint     TEXT NOT NULL,
    operation       TEXT NOT NULL,
    operation_type  TEXT NOT NULL,
    query           TEXT NOT NULL,
    variables       TEXT NOT NULL,
    headers         TEXT NOT NULL,
    status          TEXT NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    max_attempts    INTEGER NOT NULL,
    first_seen      REAL NOT NULL,
    last_attempt    REAL,
    next_attempt    REAL NOT NULL,
    status_code     INTEGER,
    error_code      TEXT NOT NULL,
    error_text      TEXT NOT NULL,
    idempotency_key TEXT,
    tags            TEXT NOT NULL DEFAULT '',
    resolved_at     REAL
);

CREATE INDEX IF NOT EXISTS entries_due ON entries (status, next_attempt);
CREATE INDEX IF NOT EXISTS entries_fingerprint ON entries (fingerprint);
CREATE UNIQUE INDEX IF NOT EXISTS entries_idempotency
    ON entries (idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS attempts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    entry_id    INTEGER NOT NULL REFERENCES entries (id) ON DELETE CASCADE,
    number      INTEGER NOT NULL,
    at          REAL NOT NULL,
    kind        TEXT NOT NULL,
    http_status INTEGER,
    retryable   INTEGER NOT NULL,
    duration_ms REAL NOT NULL,
    message     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS leases (
    token   TEXT PRIMARY KEY,
    entry   INTEGER NOT NULL UNIQUE,
    expires REAL NOT NULL
);
"""


class Store:
    """Durable queue state, transaction-safe across threads."""

    def __init__(self, path: str = ":memory:", *, clock: Callable[[], float] = time.time) -> None:
        self.path = path
        self._clock = clock
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            path, timeout=30.0, isolation_level=None, check_same_thread=False
        )
        self._conn.row_factory = sqlite3.Row
        self._migrate()

    # ------------------------------------------------------------------ plumbing

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    def _configure(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA foreign_keys = ON")
            self._conn.execute("PRAGMA busy_timeout = 30000")
            if self.path != ":memory:":
                self._conn.execute("PRAGMA journal_mode = WAL")
                self._conn.execute("PRAGMA synchronous = NORMAL")

    def _migrate(self) -> None:
        with self._lock:
            version = int(self._conn.execute("PRAGMA user_version").fetchone()[0])
            if version > SCHEMA_VERSION:
                raise StoreError(
                    f"database schema {version} is newer than this library ({SCHEMA_VERSION})"
                )
            self._configure()
            self._conn.executescript(_SCHEMA)
            self._conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """One write transaction; the lock makes the read-check-write atomic."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    def _rows(self, sql: str, params: Sequence[object] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(sql, tuple(params)).fetchall()

    def _row(self, sql: str, params: Sequence[object] = ()) -> sqlite3.Row | None:
        rows = self._rows(sql, params)
        return rows[0] if rows else None

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # --------------------------------------------------------------------- reads

    def get(self, entry_id: int) -> Entry:
        row = self._rows("SELECT * FROM entries WHERE id = ?", (int(entry_id),))
        if not row:
            raise StoreError(f"no queue entry with id {entry_id}")
        return _entry(row[0])

    def find(self, entry_id: int) -> Entry | None:
        rows = self._rows("SELECT * FROM entries WHERE id = ?", (entry_id,))
        return _entry(rows[0]) if rows else None

    def find_by_key(self, idempotency_key: str) -> Entry | None:
        rows = self._rows("SELECT * FROM entries WHERE idempotency_key = ?", (idempotency_key,))
        return _entry(rows[0]) if rows else None

    def list_entries(
        self,
        *,
        status: str | Status | None = None,
        fingerprint: str | None = None,
        limit: int = 50,
    ) -> list[Entry]:
        sql = "SELECT * FROM entries"
        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(str(Status.parse(status)))
        if fingerprint:
            clauses.append("fingerprint = ?")
            params.append(fingerprint)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += (
            " ORDER BY CASE status WHEN 'dead' THEN 0 WHEN 'retrying' THEN 1"
            " WHEN 'pending' THEN 2 ELSE 3 END, next_attempt ASC, id ASC LIMIT ?"
        )
        params.append(max(1, int(limit)))
        return [_entry(row) for row in self._rows(sql, params)]

    def attempts(self, entry_id: int) -> list[Attempt]:
        rows = self._rows(
            "SELECT number, at, kind, http_status, retryable, duration_ms, message "
            "FROM attempts WHERE entry_id = ? ORDER BY number",
            (entry_id,),
        )
        return [
            Attempt(
                number=int(row["number"]),
                at=float(row["at"]),
                kind=FailureKind(row["kind"]),
                status_code=int(row["http_status"]) if row["http_status"] is not None else None,
                retryable=bool(row["retryable"]),
                duration_ms=float(row["duration_ms"]),
                error=str(row["message"]),
            )
            for row in rows
        ]

    def failures(self) -> list[dict[str, Any]]:
        """Fingerprint roll-up: the queue grouped by underlying cause."""
        rows = self._rows(
            """
            SELECT fingerprint,
                   MAX(operation) AS operation,
                   COUNT(*) AS occurrences,
                   SUM(attempts) AS attempts,
                   MIN(first_seen) AS first_seen,
                   MAX(COALESCE(resolved_at, next_attempt)) AS last_seen,
                   SUM(CASE WHEN status = 'resolved' THEN 1 ELSE 0 END) AS resolved,
                   SUM(CASE WHEN status = 'dead' THEN 1 ELSE 0 END) AS dead
              FROM entries
             GROUP BY fingerprint
             ORDER BY occurrences DESC, last_seen DESC
            """
        )
        return [
            {
                "fingerprint": row["fingerprint"],
                "operation": row["operation"],
                "occurrences": int(row["occurrences"]),
                "attempts": int(row["attempts"] or 0),
                "resolved": int(row["resolved"] or 0),
                "dead": int(row["dead"] or 0),
                "firstSeen": round(float(row["first_seen"]), 3),
                "lastSeen": round(float(row["last_seen"]), 3),
            }
            for row in rows
        ]

    def stats(self, *, now: float | None = None) -> Stats:
        now = self._clock() if now is None else now
        counts = dict.fromkeys(Status, 0)
        for row in self._rows("SELECT status, COUNT(*) AS n FROM entries GROUP BY status"):
            counts[Status(row["status"])] = int(row["n"])
        due = self._row(
            "SELECT COUNT(*) AS n FROM entries WHERE status IN (?, ?) AND next_attempt <= ?",
            (*OPEN_STATUSES, now),
        )
        attempts = self._row("SELECT COUNT(*) AS n FROM attempts")
        self._row("SELECT COUNT(*) AS n FROM entries")
        return Stats(
            total=sum(counts.values()),
            pending=counts[Status.PENDING],
            retrying=counts[Status.RETRYING],
            dead=counts[Status.DEAD],
            resolved=counts[Status.RESOLVED],
            due=int(due["n"]) if due else 0,
            attempts=int(attempts["n"]) if attempts else 0,
            fingerprints=len(self.failures()),
        )

    # -------------------------------------------------------------------- writes

    def enqueue(
        self,
        operation: Operation,
        errors: Sequence[GraphQLErrorInfo],
        *,
        attempts: Sequence[Attempt],
        max_attempts: int,
        next_attempt: float,
        status: Status = Status.PENDING,
        idempotency_key: str | None = None,
        tags: Sequence[str] = (),
    ) -> Entry:
        """File a failed operation, keeping every attempt that produced it.

        The same ``idempotency_key`` twice returns the entry already on file instead of
        filing a duplicate — which is what makes submit safe to repeat after a timeout.
        """
        if not attempts:
            raise StoreError("an entry needs at least one attempt")
        errors = tuple(errors) or (
            GraphQLErrorInfo(code="UNKNOWN", message="operation failed", retryable=False),
        )
        fingerprint = build_fingerprint(
            operation.name, [signature(error.code, error.message, error.path) for error in errors]
        )
        first, last = attempts[0], attempts[-1]
        with self.transaction() as conn:
            if idempotency_key:
                existing = conn.execute(
                    "SELECT id FROM entries WHERE idempotency_key = ?", (idempotency_key,)
                ).fetchone()
                if existing is not None:
                    return self.get(int(existing["id"]))
            cursor = conn.execute(
                """
                INSERT INTO entries
                    (fingerprint, operation, operation_type, query, variables, headers,
                     status, attempts, max_attempts, first_seen, last_attempt, next_attempt,
                     status_code, error_code, error_text, idempotency_key, tags)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    fingerprint,
                    operation.name,
                    operation.operation_type,
                    operation.query,
                    _dump(operation.variables),
                    _dump(operation.headers),
                    str(status),
                    last.number,
                    int(max_attempts),
                    first.at,
                    last.at,
                    float(next_attempt),
                    last.status_code,
                    errors[0].code,
                    last.error,
                    idempotency_key,
                    ",".join(dict.fromkeys(tags)),
                ),
            )
            entry_id = int(cursor.lastrowid or 0)
            for attempt in attempts:
                self._insert_attempt(conn, entry_id, attempt)
        return self.get(entry_id)

    def claim(self, now: float, *, lease_seconds: float = 60.0, limit: int = 1) -> list[Lease]:
        """Take up to ``limit`` due entries; skip anything another worker holds."""
        leased: list[Lease] = []
        with self.transaction() as conn:
            conn.execute("DELETE FROM leases WHERE expires <= ?", (now,))
            while len(leased) < max(1, limit):
                row = conn.execute(
                    """
                    SELECT id FROM entries
                     WHERE status IN (?, ?) AND next_attempt <= ?
                       AND id NOT IN (SELECT entry FROM leases)
                     ORDER BY next_attempt ASC, id ASC
                     LIMIT 1
                    """,
                    (*OPEN_STATUSES, now),
                ).fetchone()
                if row is None:
                    break
                entry_id = int(row["id"])
                lease = Lease(entry_id=entry_id, token=token(), expires=now + lease_seconds)
                conn.execute(
                    "INSERT INTO leases (token, entry, expires) VALUES (?, ?, ?)",
                    (lease.token, lease.entry_id, lease.expires),
                )
                leased.append(lease)
        return leased

    def record(self, lease: Lease, attempt: Attempt, *, next_attempt: float) -> Entry:
        """Append a failed attempt and say when the sweep may try again."""
        return self._complete(lease, attempt, status=Status.RETRYING, next_attempt=next_attempt)

    def _complete(
        self,
        lease: Lease,
        attempt: Attempt,
        *,
        status: Status,
        next_attempt: float | None,
    ) -> Entry:
        with self.transaction() as conn:
            self._assert_lease(conn, lease)
            self._insert_attempt(conn, lease.entry_id, attempt)
            resolved_at = attempt.at if status is Status.RESOLVED else None
            conn.execute(
                """
                UPDATE entries
                   SET attempts = ?, last_attempt = ?, status = ?, status_code = ?,
                       error_code = ?, error_text = ?, next_attempt = ?,
                       resolved_at = COALESCE(?, resolved_at)
                 WHERE id = ?
                """,
                (
                    attempt.number,
                    attempt.at,
                    str(status),
                    attempt.status_code,
                    _error_code(attempt) or "OK",
                    attempt.error,
                    attempt.at if next_attempt is None else next_attempt,
                    resolved_at,
                    lease.entry_id,
                ),
            )
            conn.execute("DELETE FROM leases WHERE token = ?", (lease.token,))
        return self.get(lease.entry_id)

    def resolve(self, lease: Lease, attempt: Attempt | None = None) -> Entry:
        """Close an entry after a successful attempt."""
        if attempt is None:
            entry = self.get(lease.entry_id)
            attempt = Attempt(
                number=entry.attempts,
                at=self._clock(),
                kind=FailureKind.GRAPHQL,
                status_code=200,
                retryable=False,
                duration_ms=0.0,
                error="resolved without a recorded attempt",
            )
        return self._complete(lease, attempt, status=Status.RESOLVED, next_attempt=None)

    def give_up(self, lease: Lease, attempt: Attempt | None = None) -> Entry:
        """Park an entry as dead: the sweep will not touch it again."""
        if attempt is None:
            entry = self.get(lease.entry_id)
            attempt = Attempt(
                number=entry.attempts,
                at=self._clock(),
                kind=FailureKind.GRAPHQL,
                status_code=None,
                retryable=False,
                duration_ms=0.0,
                error=entry.error_text,
            )
        return self._complete(lease, attempt, status=Status.DEAD, next_attempt=None)

    def reopen(self, entry_id: int, *, reset_attempts: bool = True, delay: float = 0.0) -> Entry:
        """Revive a dead letter (or re-arm a resolved one) for another run."""
        with self.transaction() as conn:
            row = conn.execute("SELECT attempts FROM entries WHERE id = ?", (entry_id,)).fetchone()
            if row is None:
                raise StoreError(f"no queue entry with id {entry_id}")
            conn.execute(
                """
                UPDATE entries
                   SET status = ?, attempts = ?, next_attempt = ?, resolved_at = NULL
                 WHERE id = ?
                """,
                (
                    str(Status.PENDING),
                    0 if reset_attempts else int(row["attempts"]),
                    self._clock() + max(0.0, delay),
                    entry_id,
                ),
            )
        return self.get(entry_id)

    def purge(
        self, *, status: str | Status | None = None, older_than_days: float | None = None
    ) -> int:
        """Delete entries by state and/or age. Returns the number removed."""
        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(str(Status.parse(status)))
        if older_than_days is not None:
            clauses.append("COALESCE(resolved_at, next_attempt) < ?")
            params.append(self._clock() - max(0.0, older_than_days) * 86400.0)
        if not clauses:
            raise StoreError("purge needs a status or an age; refusing to delete everything")
        with self.transaction() as conn:
            cursor = conn.execute(
                "DELETE FROM entries WHERE " + " AND ".join(clauses), tuple(params)
            )
            return int(cursor.rowcount or 0)

    # ------------------------------------------------------------------- helpers

    def _assert_lease(self, conn: sqlite3.Connection, lease: Lease) -> None:
        row = conn.execute(
            "SELECT expires FROM leases WHERE token = ? AND entry = ?",
            (lease.token, lease.entry_id),
        ).fetchone()
        if row is None:
            raise LeaseLost(f"lease for entry {lease.entry_id} is no longer held")
        if float(row["expires"]) <= self._clock():
            conn.execute("DELETE FROM leases WHERE token = ?", (lease.token,))
            raise LeaseExpired(f"lease for entry {lease.entry_id} expired before it finished")

    @staticmethod
    def _insert_attempt(conn: sqlite3.Connection, entry_id: int, attempt: Attempt) -> None:
        conn.execute(
            """
            INSERT INTO attempts (entry_id, number, at, kind, http_status, retryable, duration_ms, message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                entry_id,
                attempt.number,
                attempt.at,
                str(attempt.kind),
                attempt.status_code,
                1 if attempt.retryable else 0,
                attempt.duration_ms,
                attempt.error,
            ),
        )


def _dump(value: Any) -> str:
    import json

    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _error_code(attempt: Attempt) -> str:
    """The code carried by the failure, when the message was recorded as ``CODE: text``."""
    text = (attempt.error or "").strip()
    head, sep, _ = text.partition(":")
    if not sep:
        return ""
    candidate = head.strip().split(" ")[0] if head.strip() else ""
    if not candidate or not candidate.replace("_", "").isalnum():
        return ""
    return candidate if candidate.upper() == candidate else ""


def _entry(row: sqlite3.Row) -> Entry:
    return Entry(
        id=int(row["id"]),
        fingerprint=str(row["fingerprint"]),
        operation=Operation(
            query=str(row["query"]),
            variables=_load(row["variables"]),
            name=str(row["operation"]),
            operation_type=str(row["operation_type"]),
            headers=_load(row["headers"]),
        ),
        status=Status(row["status"]),
        attempts=int(row["attempts"]),
        max_attempts=int(row["max_attempts"]),
        first_seen=float(row["first_seen"]),
        last_attempt=float(row["last_attempt"]) if row["last_attempt"] is not None else None,
        next_attempt=float(row["next_attempt"]),
        status_code=int(row["status_code"]) if row["status_code"] is not None else None,
        error_code=str(row["error_code"]),
        error_text=str(row["error_text"]),
        idempotency_key=row["idempotency_key"],
        tags=tuple(filter(None, str(row["tags"]).split(","))),
        resolved_at=float(row["resolved_at"]) if row["resolved_at"] is not None else None,
    )


def _load(value: Any) -> Any:
    import json

    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return {}
