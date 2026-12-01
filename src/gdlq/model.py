"""The records the queue stores and hands back."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

from .graphql import GraphQLErrorInfo, Operation


class Status(str, Enum):
    PENDING = "pending"
    RETRYING = "retrying"
    DEAD = "dead"
    RESOLVED = "resolved"

    def __str__(self) -> str:
        return self.value

    @classmethod
    def parse(cls, value: str | Status) -> Status:
        if isinstance(value, Status):
            return value
        try:
            return cls(str(value).lower())
        except ValueError as exc:
            raise ValueError(f"unknown status {value!r}") from exc


OPEN_STATUSES = (Status.PENDING.value, Status.RETRYING.value)


class FailureKind(str, Enum):
    """Where a failure came from, which is what makes the audit trail readable."""

    TRANSPORT = "transport"
    TIMEOUT = "timeout"
    HTTP = "http"
    GRAPHQL = "graphql"
    MALFORMED = "malformed"

    def __str__(self) -> str:
        return self.value

    @property
    def retryable_by_default(self) -> bool:
        return self is not FailureKind.MALFORMED


@dataclass(frozen=True)
class Attempt:
    """One recorded try: when, how long, and what came back."""

    number: int
    at: float
    kind: FailureKind
    status_code: int | None
    retryable: bool
    duration_ms: float
    error: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "number": self.number,
            "at": round(self.at, 3),
            "kind": str(self.kind),
            "statusCode": self.status_code,
            "retryable": self.retryable,
            "durationMs": round(self.duration_ms, 3),
            "error": self.error,
        }


@dataclass(frozen=True)
class Entry:
    """A failed operation parked in the queue."""

    id: int
    fingerprint: str
    operation: Operation
    status: Status
    attempts: int
    max_attempts: int
    first_seen: float
    last_attempt: float | None
    next_attempt: float
    status_code: int | None
    error_code: str
    error_text: str
    idempotency_key: str | None
    tags: tuple[str, ...] = ()
    resolved_at: float | None = None

    @property
    def open(self) -> bool:
        return self.status in (Status.PENDING, Status.RETRYING)

    def wait_seconds(self, now: float) -> float:
        return max(0.0, self.next_attempt - now)

    def as_dict(self, *, include_operation: bool = True) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "id": self.id,
            "fingerprint": self.fingerprint,
            "status": str(self.status),
            "operation": self.operation.name,
            "operationType": self.operation.operation_type,
            "attempts": self.attempts,
            "maxAttempts": self.max_attempts,
            "firstSeen": round(self.first_seen, 3),
            "lastAttempt": round(self.last_attempt, 3) if self.last_attempt else None,
            "nextAttempt": round(self.next_attempt, 3) if self.open else None,
            "statusCode": self.status_code,
            "error": {"code": self.error_code, "message": self.error_text},
            "idempotencyKey": self.idempotency_key,
            "tags": list(self.tags),
        }
        if self.resolved_at:
            payload["resolvedAt"] = round(self.resolved_at, 3)
        if include_operation:
            payload["query"] = self.operation.query
            payload["variables"] = dict(self.operation.variables)
        return payload


@dataclass(frozen=True)
class Stats:
    """Queue depth by state, plus the age of the oldest open entry."""

    total: int
    pending: int
    retrying: int
    dead: int
    resolved: int
    due: int
    attempts: int
    fingerprints: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "total": self.total,
            "pending": self.pending,
            "retrying": self.retrying,
            "dead": self.dead,
            "resolved": self.resolved,
            "due": self.due,
            "attempts": self.attempts,
            "fingerprints": self.fingerprints,
        }


@dataclass(frozen=True)
class Lease:
    """Permission, held by one worker, to attempt one entry."""

    entry_id: int
    token: str
    expires: float

    def expired(self, now: float) -> bool:
        return now >= self.expires


@dataclass(frozen=True)
class Report:
    """What one drain pass did."""

    claimed: int = 0
    resolved: int = 0
    rescheduled: int = 0
    dead: int = 0
    errors: int = 0

    def as_dict(self) -> dict[str, int]:
        return {
            "claimed": self.claimed,
            "resolved": self.resolved,
            "rescheduled": self.rescheduled,
            "dead": self.dead,
            "errors": self.errors,
        }

    def __add__(self, other: Report) -> Report:
        return Report(
            claimed=self.claimed + other.claimed,
            resolved=self.resolved + other.resolved,
            rescheduled=self.rescheduled + other.rescheduled,
            dead=self.dead + other.dead,
            errors=self.errors + other.errors,
        )


@dataclass(frozen=True)
class Outcome:
    """What one submitted operation did, inline or by being parked."""

    ok: bool
    operation: str
    attempts: int
    data: Any = None
    errors: tuple[GraphQLErrorInfo, ...] = ()
    entry: Entry | None = None
    duration_ms: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "ok": self.ok,
            "operation": self.operation,
            "attempts": self.attempts,
            "durationMs": round(self.duration_ms, 3),
        }
        if self.data is not None:
            payload["data"] = self.data
        if self.errors:
            payload["errors"] = [error.as_dict() for error in self.errors]
        if self.entry is not None:
            payload["entry"] = self.entry.as_dict(include_operation=False)
        return payload
