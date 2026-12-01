"""The store: what it remembers, and what it refuses to let two workers do."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

from gdlq.errors import LeaseExpired, LeaseLost, StoreError
from gdlq.graphql import GraphQLErrorInfo, Operation
from gdlq.model import Attempt, Entry, FailureKind, Status
from gdlq.store import Store

OP = Operation(query="query GetUser($id: ID!) { user(id: $id) { id } }", variables={"id": "1"})
ERRORS = (GraphQLErrorInfo(code="TIMEOUT", message="upstream timed out", retryable=True),)


def attempt(
    number: int = 1, *, at: float = 1000.0, error: str = "TIMEOUT: upstream timed out"
) -> Attempt:
    return Attempt(
        number=number,
        at=at,
        kind=FailureKind.TIMEOUT,
        status_code=503,
        retryable=True,
        duration_ms=12.5,
        error=error,
    )


@pytest.fixture
def store() -> Store:
    store = Store(":memory:", clock=lambda: 1000.0)
    try:
        yield store
    finally:
        store.close()


def test_enqueue_records_the_operation_and_its_attempts(store: Store) -> None:
    entry = store.enqueue(
        OP,
        ERRORS,
        attempts=[attempt(1, at=1000.0), attempt(2, at=1001.0)],
        max_attempts=5,
        next_attempt=1002.0,
    )
    assert entry.id == 1
    assert entry.operation.name == "GetUser"
    assert entry.operation.variables == {"id": "1"}
    assert entry.status is Status.PENDING
    assert entry.attempts == 2
    assert entry.max_attempts == 5
    assert entry.first_seen == 1000.0
    assert entry.next_attempt == 1002.0
    assert entry.error_code == "TIMEOUT"
    assert entry.tags == ()
    assert [item.number for item in store.attempts(entry.id)] == [1, 2]


def test_entry_round_trips_through_json_output(store: Store) -> None:
    entry = store.enqueue(
        OP,
        ERRORS,
        attempts=[attempt()],
        max_attempts=3,
        next_attempt=1000.0,
        tags=("billing", "billing"),
    )
    payload = entry.as_dict()
    assert payload["tags"] == ["billing"]
    assert payload["status"] == "pending"
    assert payload["error"] == {"code": "TIMEOUT", "message": "TIMEOUT: upstream timed out"}
    assert payload["variables"] == {"id": "1"}
    assert "query" in payload


def test_same_idempotency_key_files_one_entry(store: Store) -> None:
    first = store.enqueue(
        OP,
        ERRORS,
        attempts=[attempt()],
        max_attempts=5,
        next_attempt=1000.0,
        idempotency_key="key-1",
    )
    second = store.enqueue(
        OP,
        ERRORS,
        attempts=[attempt()],
        max_attempts=5,
        next_attempt=1000.0,
        idempotency_key="key-1",
    )
    assert first.id == second.id
    assert store.stats().total == 1
    assert store.find_by_key("key-1") is not None


def test_enqueue_requires_an_attempt(store: Store) -> None:
    with pytest.raises(StoreError, match="at least one attempt"):
        store.enqueue(OP, ERRORS, attempts=[], max_attempts=3, next_attempt=0.0)


def test_claim_hands_each_entry_to_one_worker(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=5, next_attempt=1000.0)
    first = store.claim(1001.0, lease_seconds=60.0, limit=10)
    second = store.claim(1001.0, lease_seconds=60.0, limit=10)
    assert [lease.entry_id for lease in first] == [1]
    assert second == []
    assert first[0].expires == 1061.0


def test_claim_skips_entries_that_are_not_due(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=5, next_attempt=5000.0)
    assert store.claim(1000.0, lease_seconds=10.0) == []
    assert len(store.claim(5001.0, lease_seconds=10.0)) == 1


def test_claim_honours_the_limit_and_the_queue_order(store: Store) -> None:
    for next_attempt in (30.0, 10.0, 20.0):
        store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=5, next_attempt=next_attempt)
    leases = store.claim(100.0, lease_seconds=10.0, limit=2)
    assert [store.get(lease.entry_id).next_attempt for lease in leases] == [10.0, 20.0]


def test_record_marks_the_entry_retrying_and_moves_it_forward(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=5, next_attempt=1000.0)
    lease = store.claim(1000.0, lease_seconds=30.0)[0]
    updated = store.record(lease, attempt(2, at=1000.0), next_attempt=1010.0)
    assert updated.status is Status.RETRYING
    assert updated.attempts == 2
    assert updated.next_attempt == 1010.0
    assert store.claim(1005.0, lease_seconds=30.0) == []


def test_resolve_closes_the_entry(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=5, next_attempt=1000.0)
    lease = store.claim(1000.0, lease_seconds=30.0)[0]
    resolved = store.resolve(lease, attempt(2, at=1000.0, error="OK"))
    assert resolved.status is Status.RESOLVED
    assert resolved.resolved_at == 1000.0
    assert resolved.as_dict()["nextAttempt"] is None


def test_give_up_marks_the_entry_dead_and_never_due(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=1, next_attempt=1000.0)
    lease = store.claim(1000.0, lease_seconds=30.0)[0]
    dead = store.give_up(lease, attempt(2, at=1000.0))
    assert dead.status is Status.DEAD
    assert store.claim(1e9, lease_seconds=30.0) == []


def test_a_lease_cannot_be_used_twice(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=5, next_attempt=1000.0)
    lease = store.claim(1000.0, lease_seconds=30.0)[0]
    store.record(lease, attempt(2), next_attempt=2000.0)
    with pytest.raises(LeaseLost):
        store.record(lease, attempt(3), next_attempt=3000.0)


def test_an_expired_lease_is_refused(tmp_path: Path) -> None:
    store = Store(str(tmp_path / "lease.db"))
    try:
        store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=5, next_attempt=1000.0)
        lease = store.claim(1000.0, lease_seconds=1.0)[0]
        time.sleep(1.05)
        with pytest.raises(LeaseExpired):
            store.record(lease, attempt(2), next_attempt=2000.0)
    finally:
        store.close()


def test_reopen_revives_a_dead_entry(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=1, next_attempt=1000.0)
    lease = store.claim(1000.0, lease_seconds=30.0)[0]
    store.give_up(lease, attempt(2, at=1000.0))
    revived = store.reopen(1)
    assert revived.status is Status.PENDING
    assert revived.attempts == 0
    assert revived.resolved_at is None
    assert len(store.claim(revived.next_attempt + 1, lease_seconds=30.0)) == 1


def test_reopen_can_keep_the_attempt_history(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=9, next_attempt=1000.0)
    lease = store.claim(1000.0, lease_seconds=30.0)[0]
    store.record(lease, attempt(2, at=1000.0), next_attempt=1000.0)
    assert store.reopen(1, reset_attempts=False).attempts == 2


def test_reopen_rejects_unknown_ids(store: Store) -> None:
    with pytest.raises(StoreError, match="no queue entry"):
        store.reopen(404)


def test_list_filters_by_status_and_orders_dead_first(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=1, next_attempt=1000.0)
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=9, next_attempt=1000.0)
    lease = store.claim(1000.0, lease_seconds=30.0)[0]
    store.give_up(lease, attempt(2, at=1000.0))
    everything = store.list_entries(limit=10)
    assert [entry.status for entry in everything] == [Status.DEAD, Status.PENDING]
    assert [entry.status for entry in store.list_entries(status="pending")] == [Status.PENDING]
    assert store.list_entries(status=Status.RESOLVED) == []
    with pytest.raises(ValueError, match="unknown status"):
        store.list_entries(status="limbo")


def test_stats_counts_every_state(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=9, next_attempt=10.0)
    stats = store.stats(now=100.0)
    assert stats.total == 1
    assert stats.pending == 1
    assert stats.due == 1
    assert stats.attempts == 1
    assert stats.fingerprints == 1
    assert stats.as_dict()["resolved"] == 0


def test_failures_group_identical_shapes(store: Store) -> None:
    for at in (10.0, 20.0, 30.0):
        store.enqueue(OP, ERRORS, attempts=[attempt(at=at)], max_attempts=5, next_attempt=at + 1)
    other = store.enqueue(
        OP,
        (GraphQLErrorInfo(code="VALIDATION_ERROR", message="bad input"),),
        attempts=[attempt(at=40.0, error="VALIDATION_ERROR: bad input")],
        max_attempts=5,
        next_attempt=41.0,
    )
    rows = store.failures()
    assert len(rows) == 2
    assert rows[0]["occurrences"] == 3, "the most common shape is first"
    assert rows[0]["firstSeen"] == 10.0
    assert rows[0]["lastSeen"] == 31.0
    assert store.get(other.id).fingerprint != rows[0]["fingerprint"]


def test_purge_needs_a_filter_and_then_deletes(store: Store) -> None:
    store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=9, next_attempt=1000.0)
    with pytest.raises(StoreError, match="refusing to delete everything"):
        store.purge()
    assert store.purge(status="pending") == 1
    assert store.stats().total == 0


def test_get_reports_a_missing_entry(store: Store) -> None:
    with pytest.raises(StoreError, match="no queue entry"):
        store.get(99)


def test_a_file_store_survives_reopening(tmp_path: Path) -> None:
    path = tmp_path / "durable.db"
    with Store(str(path)) as store:
        store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=5, next_attempt=1000.0)
    with Store(str(path)) as reopened:
        entry = reopened.get(1)
        assert isinstance(entry, Entry)
        assert entry.operation.query == OP.query


def test_a_newer_schema_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "future.db"
    with Store(str(path)) as store:
        store.enqueue(OP, ERRORS, attempts=[attempt()], max_attempts=5, next_attempt=0.0)
    import sqlite3

    conn = sqlite3.connect(path)
    conn.execute("PRAGMA user_version = 99")
    conn.commit()
    conn.close()
    with pytest.raises(StoreError, match="newer than this library"):
        Store(str(path))
