"""Exception taxonomy.

Everything the library raises descends from :class:`DLQError`, and the only distinction
callers normally need is :attr:`TransportError.retryable` — whether waiting could help.
"""

from __future__ import annotations


class DLQError(Exception):
    """Base class for every error raised by this package."""


class ConfigError(DLQError):
    """The configuration file or environment is unusable."""


class InvalidOperation(DLQError):
    """A GraphQL operation is missing its query or selection set."""


class TransportError(DLQError):
    """No usable response was received.

    ``retryable`` defaults to True because most transport failures are transient; DNS
    failures and malformed bodies are marked permanent at the point they are noticed.
    """

    def __init__(self, message: str, *, retryable: bool = True) -> None:
        super().__init__(message)
        self.retryable = retryable


class TransportTimeout(TransportError):
    """The request exceeded its deadline."""

    def __init__(self, message: str) -> None:
        super().__init__(message, retryable=True)


class StoreError(DLQError):
    """The letter store refused or lost a write."""


class LeaseExpired(StoreError):
    """Another worker owns the letter; this attempt must not record its result."""


class LeaseLost(StoreError):
    """The lease row is gone: the sweep reclaimed the entry before this attempt wrote."""
