"""Park a permanently failing mutation, inspect it, fix the payload, and replay it.

Run: python examples/permanent_failure_to_dlq.py

A validation error is not a blip: retrying an invalid document only burns budget, so the
queue files it as dead on the first attempt — with the error, the field path, and a
fingerprint that groups every future instance of the same mistake. When the payload is
fixed the letter is revived and drained, and the entry closes as resolved.

Expected output:

    filed entry 1: dead (VALIDATION_ERROR) attempts=1/5
    fingerprint: ce8dcf367b10c217
    attempts: 1
      #1  graphql  VALIDATION_ERROR: title must not be blank (at input.title)
    revived entry 1: pending
    drained: resolved=1 dead=0
    final status: resolved
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from gdlq import (
    DeadLetterQueue,
    Operation,
    RetryPolicy,
    Status,
    Store,
    StubTransport,
)
from gdlq.transport import Response

INVALID = Response.json_response(
    {
        "data": None,
        "errors": [
            {
                "message": "title must not be blank",
                "path": ["input", "title"],
                "extensions": {"code": "VALIDATION_ERROR"},
            }
        ],
    }
)
ACCEPTED = Response.json_response({"data": {"publish": {"id": "post_9"}}})

queue = DeadLetterQueue(
    Store(":memory:"),
    endpoint="https://example.invalid/graphql",
    transport=StubTransport([INVALID]),
    policy=RetryPolicy(max_attempts=5, base_delay=0.0, jitter=0.0),
    inline_attempts=2,
    sleep=lambda _seconds: None,
)

operation = Operation(
    query="mutation Publish($input: PostInput!) { publish(input: $input) { id } }",
    variables={"input": {"title": ""}},
)
outcome = queue.submit(operation)
entry = outcome.entry
assert entry is not None
print(
    f"filed entry {entry.id}: {entry.status} ({entry.error_code}) attempts={entry.attempts}/{entry.max_attempts}"
)
print(f"fingerprint: {entry.fingerprint}")
print(f"attempts: {len(queue.store.attempts(entry.id))}")
for attempt in queue.store.attempts(entry.id):
    print(f"  #{attempt.number}  {attempt.kind}  {attempt.error}")

queue.transport = StubTransport([ACCEPTED])
revived = queue.revive(entry.id)
print(f"revived entry {revived.id}: {revived.status}")

report = queue.drain()
print(f"drained: resolved={report.resolved} dead={report.dead}")
settled = queue.store.get(entry.id)
assert settled.status is Status.RESOLVED
print(f"final status: {settled.status}")
queue.close()
