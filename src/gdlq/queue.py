"""The queue: run work now, and keep it if running it isn't enough.

Two entry points, two budgets, one durable record.

``submit`` is the request path.  It makes up to ``inline_attempts`` tries so a single
blip costs a caller 600 ms instead of a round trip to the queue, then files the operation.
``drain`` is the background path: it leases due entries and gives each one more attempt,
counting against the entry's own ``max_attempts`` so a restart never resets a budget and
two workers never run the same letter twice.

Failures are never raised out of ``submit`` — that is the point of the pattern.  A caller
that needs the exception back can read ``outcome.errors``.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from .errors import DLQError, LeaseExpired, LeaseLost, TransportError, TransportTimeout
from .graphql import CallResult, GraphQLErrorInfo, Operation, execute
from .model import Attempt, Entry, FailureKind, Lease, Outcome, Report, Stats, Status
from .retry import RetryPolicy
from .store import Store
from .transport import Transport, UrllibTransport

__all__ = ["DeadLetterQueue"]

logger = logging.getLogger("gdlq")

EventHook = Callable[[str, Mapping[str, Any]], None]


def _classify(result: CallResult) -> FailureKind:
    """Where the failure came from, taken from the origin the call itself recorded."""
    return {
        "transport": FailureKind.TRANSPORT,
        "timeout": FailureKind.TIMEOUT,
        "http": FailureKind.HTTP,
        "malformed": FailureKind.MALFORMED,
        "graphql": FailureKind.GRAPHQL,
    }[result.origin]


class DeadLetterQueue:
    """A GraphQL client whose failures become durable work instead of exceptions."""

    def __init__(
        self,
        store: Store,
        *,
        endpoint: str,
        transport: Transport | None = None,
        policy: RetryPolicy | None = None,
        timeout: float = 30.0,
        inline_attempts: int = 2,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
        rng: random.Random | None = None,
        on_event: EventHook | None = None,
    ) -> None:
        if timeout <= 0:
            raise DLQError("timeout must be positive")
        if inline_attempts < 1:
            raise DLQError("inline_attempts must be at least 1")
        self.store = store
        self.endpoint = endpoint
        self.transport: Transport = transport or UrllibTransport()
        self.policy = policy or RetryPolicy()
        self.timeout = timeout
        self.inline_attempts = min(inline_attempts, self.policy.max_attempts)
        self._sleep = sleep
        self._clock = clock
        self._rng = rng or random.Random()
        self._on_event = on_event
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ internals

    def _emit(self, event: str, **payload: Any) -> None:
        if self._on_event is None:
            return
        try:
            self._on_event(event, dict(payload))
        except Exception:
            logger.exception("event hook raised for %s", event)

    def call(self, operation: Operation) -> CallResult:
        """One round trip; a transport failure becomes a result so it can be recorded."""
        try:
            return execute(
                self.transport,
                self.endpoint,
                operation,
                policy=self.policy,
                timeout=self.timeout,
            )
        except TransportTimeout as exc:
            return CallResult(
                status=0,
                errors=(GraphQLErrorInfo(code="TIMEOUT", message=str(exc), retryable=True),),
                origin="timeout",
            )
        except TransportError as exc:
            return CallResult(
                status=0,
                errors=(
                    GraphQLErrorInfo(
                        code="TRANSPORT_ERROR", message=str(exc), retryable=exc.retryable
                    ),
                ),
                origin="transport",
            )
        except OSError as exc:
            return CallResult(
                status=0,
                errors=(
                    GraphQLErrorInfo(
                        code="TRANSPORT_ERROR",
                        message=f"{type(exc).__name__}: {exc}",
                        retryable=True,
                    ),
                ),
                origin="transport",
            )

    def _attempt(self, number: int, result: CallResult, *, at: float | None = None) -> Attempt:
        return Attempt(
            number=number,
            at=self._clock() if at is None else at,
            kind=_classify(result),
            status_code=result.status or None,
            retryable=result.retryable,
            duration_ms=result.duration_ms,
            error=result.message,
        )

    def _delay(self, attempt: int, result: CallResult) -> float:
        planned = self.policy.delay_for(attempt, self._rng)
        if result.retry_after is not None:
            return max(planned, result.retry_after)
        return planned

    # --------------------------------------------------------------- request path

    def submit(
        self,
        operation: Operation,
        *,
        idempotency_key: str | None = None,
        tags: Sequence[str] = (),
        retry: bool = True,
    ) -> Outcome:
        """Attempt now; file the operation when it will not go through. Never raises."""
        budget = self.inline_attempts if retry else 1
        attempts: list[Attempt] = []
        result = CallResult(status=0)
        started = time.perf_counter()

        while len(attempts) < budget:
            result = self.call(operation)
            attempt = self._attempt(len(attempts) + 1, result)
            attempts.append(attempt)
            self._emit(
                "attempt",
                operation=operation.name,
                attempt=attempt.number,
                ok=result.ok,
                codes=result.codes,
            )
            if result.ok:
                return Outcome(
                    ok=True,
                    operation=operation.name,
                    attempts=len(attempts),
                    data=result.data,
                    duration_ms=(time.perf_counter() - started) * 1000.0,
                )
            if not result.retryable or len(attempts) >= budget:
                break
            delay = self._delay(attempt.number, result)
            logger.warning(
                "%s failed (%s); retrying in %.2fs [attempt %d/%d]",
                operation.name,
                ",".join(result.codes) or result.status,
                delay,
                attempt.number,
                budget,
            )
            self._sleep(delay)

        terminal = not result.retryable or len(attempts) >= self.policy.max_attempts
        entry = self.store.enqueue(
            operation,
            result.errors,
            attempts=attempts,
            max_attempts=self.policy.max_attempts,
            next_attempt=self._clock() + (0.0 if terminal else self._delay(len(attempts), result)),
            status=Status.DEAD if terminal else Status.PENDING,
            idempotency_key=idempotency_key,
            tags=tags,
        )
        self._emit(
            "filed",
            operation=operation.name,
            entry=entry.id,
            status=str(entry.status),
            codes=result.codes,
        )
        return Outcome(
            ok=False,
            operation=operation.name,
            attempts=len(attempts),
            data=result.data,
            errors=result.errors,
            entry=entry,
            duration_ms=(time.perf_counter() - started) * 1000.0,
        )

    # ------------------------------------------------------------- background path

    def drain(
        self,
        limit: int = 50,
        *,
        now: float | None = None,
        lease_seconds: float = 120.0,
    ) -> Report:
        """Give every due entry one more attempt, and record what happened."""
        at = self._clock() if now is None else now
        leases: list[Lease] = self.store.claim(at, lease_seconds=lease_seconds, limit=limit)
        resolved = rescheduled = dead = problems = 0

        for lease in leases:
            try:
                entry = self.store.get(lease.entry_id)
                result = self.call(entry.operation)
                attempt = self._attempt(entry.attempts + 1, result, at=at)
                if result.ok:
                    self.store.resolve(lease, attempt)
                    resolved += 1
                    self._emit("resolved", entry=entry.id, attempts=attempt.number)
                    continue
                if result.retryable and attempt.number < entry.max_attempts:
                    delay = self._delay(attempt.number, result)
                    self.store.record(lease, attempt, next_attempt=at + delay)
                    rescheduled += 1
                    self._emit("rescheduled", entry=entry.id, attempt=attempt.number, delay=delay)
                else:
                    self.store.give_up(lease, attempt)
                    dead += 1
                    self._emit("dead", entry=entry.id, codes=result.codes)
            except (LeaseExpired, LeaseLost):
                problems += 1
                logger.warning(
                    "lease on entry %d was reclaimed mid-attempt; result discarded", lease.entry_id
                )

        report = Report(
            claimed=len(leases),
            resolved=resolved,
            rescheduled=rescheduled,
            dead=dead,
            errors=problems,
        )
        self._emit("drain", **report.as_dict())
        return report

    def run_forever(
        self,
        *,
        interval: float = 5.0,
        limit: int = 50,
        stop: threading.Event | None = None,
        max_passes: int | None = None,
    ) -> int:
        """Drain until ``stop`` is set (or ``max_passes`` is reached); returns the passes."""
        signal = stop or threading.Event()
        passes = 0
        while not signal.is_set():
            report = self.drain(limit)
            passes += 1
            if max_passes is not None and passes >= max_passes:
                break
            if report.claimed == 0:
                signal.wait(interval)
        return passes

    # ------------------------------------------------------------------- controls

    def revive(self, entry_id: int, *, reset_attempts: bool = True, delay: float = 0.0) -> Entry:
        """Put a dead letter back in the queue, optionally with a fresh attempt budget."""
        return self.store.reopen(entry_id, reset_attempts=reset_attempts, delay=delay)

    def purge(
        self, *, status: str | Status | None = None, older_than_days: float | None = None
    ) -> int:
        return self.store.purge(status=status, older_than_days=older_than_days)

    def stats(self) -> Stats:
        return self.store.stats(now=self._clock())

    def entries(self, *, status: str | Status | None = None, limit: int = 50) -> list[Entry]:
        return self.store.list_entries(status=status, limit=limit)

    def describe(self) -> Mapping[str, Any]:
        return {
            "endpoint": self.endpoint,
            "timeout": self.timeout,
            "inlineAttempts": self.inline_attempts,
            "policy": {
                "maxAttempts": self.policy.max_attempts,
                "baseDelay": self.policy.base_delay,
                "factor": self.policy.factor,
                "maxDelay": self.policy.max_delay,
                "jitter": self.policy.jitter,
            },
        }

    def close(self) -> None:
        closer = getattr(self.transport, "close", None)
        if callable(closer):
            closer()
        self.store.close()
