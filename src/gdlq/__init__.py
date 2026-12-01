"""graphql-dead-letter-queue: durable retries for GraphQL operations.

    from gdlq import DeadLetterQueue, Operation, Store

    queue = DeadLetterQueue(Store("queue.db"), endpoint="https://api.example.com/graphql")
    outcome = queue.submit(Operation(query="mutation Send($id: ID!) { send(id: $id) { ok } }",
                                     variables={"id": "42"}))
    if not outcome.ok:
        print(outcome.entry.id, outcome.entry.error_text, outcome.entry.next_attempt)

The library is dependency-free (standard library only), typed, and safe to share
between processes: queue state lives in SQLite, and every claim is a lease.
"""

from __future__ import annotations

from .errors import (
    ConfigError,
    DLQError,
    InvalidOperation,
    LeaseExpired,
    LeaseLost,
    StoreError,
    TransportError,
    TransportTimeout,
)
from .fingerprint import fingerprint, normalise_message, signature
from .graphql import CallResult, GraphQLErrorInfo, Operation, execute, probe
from .model import Attempt, Entry, FailureKind, Lease, Outcome, Report, Stats, Status
from .queue import DeadLetterQueue
from .retry import RetryPolicy
from .store import Store
from .transport import Response, StubTransport, Transport, UrllibTransport

__version__ = "1.0.0"

__all__ = [
    "Attempt",
    "CallResult",
    "ConfigError",
    "DLQError",
    "DeadLetterQueue",
    "Entry",
    "FailureKind",
    "GraphQLErrorInfo",
    "InvalidOperation",
    "Lease",
    "LeaseExpired",
    "LeaseLost",
    "Operation",
    "Outcome",
    "Report",
    "Response",
    "RetryPolicy",
    "Stats",
    "Status",
    "Store",
    "StoreError",
    "StubTransport",
    "Transport",
    "TransportError",
    "TransportTimeout",
    "UrllibTransport",
    "__version__",
    "execute",
    "fingerprint",
    "normalise_message",
    "probe",
    "signature",
]
