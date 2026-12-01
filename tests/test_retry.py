"""Retry policy: what to repeat, how long to wait, and what it refuses to accept."""

from __future__ import annotations

import random

import pytest

from gdlq.errors import ConfigError
from gdlq.retry import RetryPolicy


def test_backoff_doubles_and_stops_at_the_cap() -> None:
    policy = RetryPolicy(base_delay=1.0, factor=2.0, max_delay=10.0, jitter=0.0)
    assert [policy.delay_for(n) for n in (1, 2, 3, 4, 5)] == [1.0, 2.0, 4.0, 8.0, 10.0]


def test_jitter_never_extends_a_delay() -> None:
    policy = RetryPolicy(base_delay=2.0, factor=2.0, max_delay=100.0, jitter=0.5)
    rng = random.Random(7)
    delays = [policy.delay_for(3, rng) for _ in range(20)]
    assert all(4.0 <= delay <= 8.0 for delay in delays)
    assert len(set(delays)) > 1


def test_zero_jitter_is_deterministic() -> None:
    policy = RetryPolicy(base_delay=0.5, jitter=0.0)
    assert policy.delay_for(2) == policy.delay_for(2) == 1.0


def test_attempts_are_one_based() -> None:
    with pytest.raises(ValueError, match="1-based"):
        RetryPolicy().delay_for(0)


def test_status_and_code_decisions() -> None:
    policy = RetryPolicy()
    assert policy.should_retry_status(503)
    assert policy.should_retry_status(429)
    assert not policy.should_retry_status(400)
    assert policy.should_retry_codes(["TIMEOUT"])
    assert not policy.should_retry_codes(["GRAPHQL_VALIDATION_FAILED"])
    assert not policy.should_retry_codes(["TIMEOUT", "GRAPHQL_VALIDATION_FAILED"]), "fatal wins"
    assert not policy.should_retry_codes([])


def test_retry_budget_counts_attempts_after_the_first() -> None:
    assert RetryPolicy(max_attempts=4).retry_budget == 3


def test_invalid_policies_are_refused() -> None:
    for kwargs, message in (
        ({"max_attempts": 0}, "max_attempts"),
        ({"base_delay": -1.0}, "base_delay"),
        ({"factor": 0.5}, "factor"),
        ({"base_delay": 5.0, "max_delay": 1.0}, "max_delay"),
        ({"jitter": 2.0}, "jitter"),
    ):
        with pytest.raises(ConfigError, match=message):
            RetryPolicy(**kwargs)


def test_from_mapping_converts_and_validates() -> None:
    policy = RetryPolicy.from_mapping(
        {"max_attempts": "3", "base_delay": "2", "retry_codes": ["timeout", "unavailable"]}
    )
    assert policy.max_attempts == 3
    assert policy.base_delay == 2.0
    assert policy.retry_codes == frozenset({"TIMEOUT", "UNAVAILABLE"})
    with pytest.raises(ConfigError, match="unknown retry option"):
        RetryPolicy.from_mapping({"max_attempt": 2})
