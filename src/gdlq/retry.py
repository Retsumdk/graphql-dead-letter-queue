"""Retry policy: what to repeat, how long to wait, and when to stop.

The default is deliberately conservative — five attempts, exponential backoff capped at
a minute, and full jitter so a fleet of workers that fails at the same instant does not
come back at the same instant.  Retry decisions are made from status codes and GraphQL
error codes, never from message text, because text is what upstreams change.
"""

from __future__ import annotations

import random
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from .errors import ConfigError

DEFAULT_RETRY_STATUSES = frozenset({408, 425, 429, 500, 502, 503, 504})
DEFAULT_RETRY_CODES = frozenset(
    {
        "RATE_LIMITED",
        "RATE_LIMIT_EXCEEDED",
        "TIMEOUT",
        "UNAVAILABLE",
        "SERVICE_UNAVAILABLE",
        "INTERNAL_SERVER_ERROR",
        "INTERNAL",
        "BAD_GATEWAY",
        "GATEWAY_TIMEOUT",
        "TRANSPORT_ERROR",
        "NETWORK_ERROR",
        "TOO_MANY_REQUESTS",
        "DEADLOCK_DETECTED",
        "THROTTLED",
    }
)
DEFAULT_FATAL_CODES = frozenset(
    {
        "BAD_REQUEST",
        "BAD_USER_INPUT",
        "UNAUTHORIZED",
        "FORBIDDEN",
        "NOT_FOUND",
        "GRAPHQL_VALIDATION_FAILED",
        "GRAPHQL_PARSE_FAILED",
        "VALIDATION_ERROR",
        "UNAUTHENTICATED",
        "PERMISSION_DENIED",
        "UNKNOWN_FIELD",
    }
)


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 5
    base_delay: float = 0.5
    factor: float = 2.0
    max_delay: float = 60.0
    jitter: float = 0.25
    retry_statuses: frozenset[int] = DEFAULT_RETRY_STATUSES
    retry_codes: frozenset[str] = DEFAULT_RETRY_CODES
    fatal_codes: frozenset[str] = DEFAULT_FATAL_CODES

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ConfigError("max_attempts must be at least 1")
        if self.base_delay < 0:
            raise ConfigError("base_delay cannot be negative")
        if self.factor < 1:
            raise ConfigError("factor must be at least 1")
        if self.max_delay < self.base_delay:
            raise ConfigError("max_delay cannot be smaller than base_delay")
        if not 0.0 <= self.jitter <= 1.0:
            raise ConfigError("jitter must be between 0 and 1")

    @classmethod
    def from_mapping(cls, values: Mapping[str, Any]) -> RetryPolicy:
        known = {field for field in cls.__dataclass_fields__}
        unknown = set(values) - known
        if unknown:
            raise ConfigError(f"unknown retry option(s): {', '.join(sorted(unknown))}")
        converted: dict[str, Any] = {}
        for key, value in values.items():
            if key in {"retry_statuses", "retry_codes", "fatal_codes"}:
                converted[key] = frozenset(
                    item.upper() if isinstance(item, str) else int(item) for item in value
                )
            elif key == "max_attempts":
                converted[key] = int(value)
            else:
                converted[key] = float(value)
        return cls(**converted)

    def should_retry_status(self, status: int) -> bool:
        return status in self.retry_statuses

    def should_retry_codes(self, codes: Iterable[str]) -> bool:
        seen = [str(code).upper() for code in codes]
        if any(code in self.fatal_codes for code in seen):
            return False
        return any(code in self.retry_codes for code in seen)

    def delay_for(self, attempt: int, rng: random.Random | None = None) -> float:
        """Seconds to wait *before* ``attempt`` (1-based), with full jitter."""
        if attempt < 1:
            raise ValueError("attempt is 1-based")
        raw = min(self.max_delay, self.base_delay * (self.factor ** (attempt - 1)))
        if self.jitter == 0.0:
            return raw
        share = (rng or random).random() * self.jitter
        return raw * (1.0 - share)

    @property
    def retry_budget(self) -> int:
        """How many attempts remain after the first one."""
        return self.max_attempts - 1
