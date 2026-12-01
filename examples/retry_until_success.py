"""Retry an operation that fails twice and lands on the third attempt.

Run: python examples/retry_until_success.py

The transport is scripted, so the outcome is the same on every run: two 503s from the
gateway, then a good answer. Because the failure is transient, nothing is filed — the
request path absorbs it. If the third attempt had failed too, the operation would have
been written to the queue instead of raising.

Expected output:

    delivered on attempt 3: {'profile': {'handle': 'ada', 'id': '42'}}
    nothing queued
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from gdlq import DeadLetterQueue, Operation, RetryPolicy, Store, StubTransport
from gdlq.transport import Response

busy = Response(status=503, body=b'{"message":"upstream busy"}')
good = Response.json_response({"data": {"profile": {"id": "42", "handle": "ada"}}})

queue = DeadLetterQueue(
    Store(":memory:"),
    endpoint="https://example.invalid/graphql",
    transport=StubTransport([busy, busy, good]),
    policy=RetryPolicy(max_attempts=5, base_delay=0.0, jitter=0.0),
    inline_attempts=3,
    sleep=lambda _seconds: None,
)

outcome = queue.submit(
    Operation(
        query="query GetProfile($id: ID!) { profile(id: $id) { id handle } }",
        variables={"id": "42"},
    )
)

print(f"delivered on attempt {outcome.attempts}: {outcome.data}")
print("nothing queued" if outcome.entry is None else f"queued entry {outcome.entry.id}")
queue.close()
