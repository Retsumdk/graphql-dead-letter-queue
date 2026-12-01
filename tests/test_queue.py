"""The queue: retry in the request path, park what will not go through, drain it later."""

from __future__ import annotations

import pytest

from gdlq.graphql import Operation
from gdlq.model import FailureKind, Status
from gdlq.queue import DeadLetterQueue
from gdlq.retry import RetryPolicy
from gdlq.store import Store
from gdlq.transport import Response, StubTransport

URL = "https://api.test/graphql"
QUERY = "mutation Send($id: ID!) { send(id: $id) { ok } }"


class Clock:
    def __init__(self, now: float = 1_000.0) -> None:
        self.now = now
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


def ok(payload: dict | None = None) -> Response:
    return Response.json_response({"data": payload or {"send": {"ok": True}}})


def unavailable() -> Response:
    return Response(status=503, body=b'{"message":"busy"}', headers={})


def invalid() -> Response:
    return Response.json_response(
        {
            "errors": [
                {
                    "message": "title must not be blank",
                    "path": ["input", "title"],
                    "extensions": {"code": "VALIDATION_ERROR"},
                }
            ]
        }
    )


def make_queue(
    script: list, *, policy: RetryPolicy | None = None, inline_attempts: int = 2, hook=None
):
    clock = Clock()
    transport = StubTransport(script)
    store = Store(":memory:", clock=clock)
    queue = DeadLetterQueue(
        store,
        endpoint=URL,
        transport=transport,
        policy=policy or RetryPolicy(max_attempts=3, base_delay=1.0, jitter=0.0),
        inline_attempts=inline_attempts,
        sleep=clock.sleep,
        clock=clock,
        on_event=hook,
    )
    return queue, store, transport, clock


def op() -> Operation:
    return Operation(query=QUERY, variables={"id": "7"})


def test_a_delivered_operation_is_not_queued() -> None:
    queue, store, _transport, _clock = make_queue([ok()])
    outcome = queue.submit(op())
    assert outcome.ok
    assert outcome.attempts == 1
    assert outcome.entry is None
    assert store.stats().total == 0
    queue.close()


def test_inline_retries_until_the_operation_goes_through() -> None:
    queue, store, transport, clock = make_queue(
        [unavailable(), unavailable(), ok()], inline_attempts=3
    )
    outcome = queue.submit(op())
    assert outcome.ok
    assert outcome.attempts == 3
    assert store.stats().total == 0
    assert len(transport.calls) == 3
    assert clock.slept == [1.0, 2.0], "exponential backoff, no jitter"
    queue.close()


def test_a_fatal_error_is_filed_dead_without_retrying() -> None:
    queue, store, transport, _clock = make_queue([invalid()])
    outcome = queue.submit(op())
    assert not outcome.ok
    assert outcome.attempts == 1
    assert outcome.entry is not None
    assert outcome.entry.status is Status.DEAD
    assert outcome.entry.error_code == "VALIDATION_ERROR"
    assert len(transport.calls) == 1
    assert store.stats().dead == 1
    queue.close()


def test_an_exhausted_inline_budget_parks_the_operation() -> None:
    queue, store, _transport, clock = make_queue([unavailable(), unavailable()], inline_attempts=2)
    outcome = queue.submit(op())
    entry = outcome.entry
    assert entry is not None
    assert entry.status is Status.PENDING
    assert entry.attempts == 2
    assert entry.max_attempts == 3
    assert entry.next_attempt > clock.now - 1
    assert store.stats().pending == 1
    queue.close()


def test_retry_false_means_one_attempt() -> None:
    queue, _store, transport, _clock = make_queue([unavailable(), ok()])
    outcome = queue.submit(op(), retry=False)
    assert outcome.attempts == 1
    assert outcome.entry is not None
    assert len(transport.calls) == 1
    queue.close()


def test_a_repeated_idempotency_key_reuses_the_entry() -> None:
    queue, store, _transport, _clock = make_queue([unavailable(), unavailable()], inline_attempts=1)
    first = queue.submit(op(), idempotency_key="send-7")
    second = queue.submit(op(), idempotency_key="send-7")
    assert first.entry is not None and second.entry is not None
    assert first.entry.id == second.entry.id
    assert store.stats().total == 1
    queue.close()


def test_transport_failures_are_filed_not_raised() -> None:
    queue, _store, _transport, _clock = make_queue(
        [ConnectionResetError("peer reset"), ConnectionResetError("peer reset")]
    )
    outcome = queue.submit(op(), retry=False)
    assert not outcome.ok
    assert outcome.errors[0].code == "TRANSPORT_ERROR"
    assert outcome.entry is not None
    assert outcome.entry.error_code == "TRANSPORT_ERROR"
    queue.close()


def test_drain_resolves_a_letter_once_the_endpoint_recovers() -> None:
    queue, store, _transport, clock = make_queue(
        [unavailable(), unavailable(), ok()], inline_attempts=2
    )
    queue.submit(op())
    assert store.stats().pending == 1
    clock.now += 60
    report = queue.drain(now=clock.now)
    assert report.as_dict() == {
        "claimed": 1,
        "resolved": 1,
        "rescheduled": 0,
        "dead": 0,
        "errors": 0,
    }
    assert store.get(1).status is Status.RESOLVED
    queue.close()


def test_drain_reschedules_with_backoff_when_still_failing() -> None:
    policy = RetryPolicy(max_attempts=5, base_delay=4.0, jitter=0.0)
    queue, store, _transport, clock = make_queue(
        [unavailable(), unavailable(), unavailable()], policy=policy, inline_attempts=2
    )
    queue.submit(op())
    clock.now += 100
    report = queue.drain(now=clock.now)
    entry = store.get(1)
    assert report.rescheduled == 1
    assert entry.status is Status.RETRYING
    assert entry.attempts == 3
    assert entry.next_attempt == clock.now + 16.0, "attempt 3 waits 4s * 2^2"
    queue.close()


def test_drain_gives_up_when_the_budget_is_spent() -> None:
    policy = RetryPolicy(max_attempts=3, base_delay=1.0, jitter=0.0)
    queue, store, _t, clock = make_queue([unavailable()] * 6, policy=policy, inline_attempts=2)
    queue.submit(op())
    clock.now += 10
    report = queue.drain(now=clock.now)
    entry = store.get(1)
    assert report.dead == 1
    assert entry.status is Status.DEAD
    assert entry.attempts == 3
    queue.close()


def test_drain_ignores_letters_that_are_not_due() -> None:
    queue, _store, _transport, clock = make_queue([unavailable(), unavailable()], inline_attempts=2)
    queue.submit(op())
    assert queue.drain(now=clock.now).claimed == 0
    queue.close()


def test_drain_honours_the_limit() -> None:
    queue, store, _transport, clock = make_queue([unavailable()] * 4, inline_attempts=1)
    for key in ("a", "b", "c"):
        queue.submit(op(), idempotency_key=key)
    clock.now += 100
    report = queue.drain(limit=2, now=clock.now)
    assert report.claimed == 2
    assert store.stats().pending == 1
    queue.close()


def test_revive_rearms_a_dead_letter() -> None:
    queue, store, transport, clock = make_queue([invalid(), ok()])
    outcome = queue.submit(op())
    assert outcome.entry is not None and outcome.entry.status is Status.DEAD
    revived = queue.revive(outcome.entry.id)
    assert revived.status is Status.PENDING
    assert revived.attempts == 0
    report = queue.drain(now=clock.now)
    assert report.resolved == 1
    assert store.get(outcome.entry.id).status is Status.RESOLVED
    assert len(transport.calls) == 2
    queue.close()


def test_retry_after_sets_the_floor_for_backoff() -> None:
    policy = RetryPolicy(max_attempts=5, base_delay=1.0, jitter=0.0)
    queue, store, _t, clock = make_queue(
        [Response(status=429, body=b"{}", headers={"retry-after": "30"})],
        policy=policy,
        inline_attempts=1,
    )
    queue.submit(op())
    assert store.get(1).next_attempt == clock.now + 30.0
    queue.close()


def test_events_describe_the_lifecycle() -> None:
    seen: list[tuple[str, dict]] = []
    queue, _store, _t, clock = make_queue(
        [unavailable(), unavailable()],
        inline_attempts=2,
        hook=lambda name, payload: seen.append((name, payload)),
    )
    queue.submit(op())
    clock.now += 100
    queue.drain(now=clock.now)
    names = [name for name, _payload in seen]
    assert names[:2] == ["attempt", "attempt"]
    assert "filed" in names
    assert "drain" in names
    assert seen[-1][1]["claimed"] == 1
    queue.close()


def test_a_broken_hook_cannot_break_a_delivery() -> None:
    def explode(name: str, payload: dict) -> None:
        raise RuntimeError("hook bug")

    queue, _store, _t, _clock = make_queue([ok()], hook=explode)
    assert queue.submit(op()).ok
    queue.close()


def test_run_forever_stops_after_the_requested_passes() -> None:
    queue, _store, _t, _clock = make_queue([], inline_attempts=1)
    assert queue.run_forever(interval=0.0, max_passes=3) == 3
    queue.close()


def test_describe_reports_the_wire_settings() -> None:
    queue, _store, _t, _clock = make_queue([])
    described = queue.describe()
    assert described["endpoint"] == URL
    assert described["policy"]["maxAttempts"] == 3
    assert described["inlineAttempts"] == 2
    queue.close()


def test_close_closes_the_transport() -> None:
    queue, _store, transport, _clock = make_queue([])
    queue.close()
    assert transport.closed


def test_failure_kind_is_recorded_per_attempt() -> None:
    queue, store, _t, _clock = make_queue([unavailable()], inline_attempts=1)
    queue.submit(op())
    attempt = store.attempts(1)[0]
    assert attempt.kind is FailureKind.HTTP
    assert attempt.status_code == 503
    assert attempt.retryable is True
    queue.close()


def test_inline_attempts_are_capped_by_the_policy() -> None:
    queue, _store, _t, _clock = make_queue(
        [], policy=RetryPolicy(max_attempts=2), inline_attempts=9
    )
    assert queue.inline_attempts == 2
    queue.close()


def test_a_zero_inline_budget_is_refused() -> None:
    with pytest.raises(Exception, match="inline_attempts"):
        make_queue([], inline_attempts=0)
