"""A deterministic demonstration: no network, no clock, no sleeping.

The demo is the README's claim made executable. It drives the real queue against a
scripted transport and a fake clock, prints what happened at each step, and checks those
claims as it goes — so ``gdlq demo`` fails loudly if the library stops matching its own
documentation. ``bin/verify.sh`` diffs the transcript against ``bin/demo-output.txt``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from .graphql import Operation
from .model import Status
from .queue import DeadLetterQueue
from .retry import RetryPolicy
from .store import Store
from .transport import Response

START = 1_700_000_000.0

PROFILE = "query GetProfile($id: ID!) { profile(id: $id) { id handle } }"
PUBLISH = "mutation PublishPost($input: PostInput!) { publish(input: $input) { id } }"
COMMENT = "mutation PublishComment($input: CommentInput!) { comment(input: $input) { id } }"
SYNC = "mutation SyncOrders { syncOrders { queued } }"


class Clock:
    """A clock the demo moves by hand, so every printed number is reproducible."""

    def __init__(self, start: float = START) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += max(0.0, seconds)


class Router:
    """Answer by operation name, repeating the last scripted reply for that name."""

    def __init__(self, routes: Mapping[str, list[Response]]) -> None:
        self.routes = {name: list(items) for name, items in routes.items()}
        self.calls: list[dict[str, Any]] = []

    def post(self, url: str, body: bytes, headers: Mapping[str, str], timeout: float) -> Response:
        payload = json.loads(body.decode("utf-8"))
        name = str(payload.get("operationName") or "")
        self.calls.append({"url": url, "body": payload, "headers": dict(headers)})
        script = self.routes.get(name)
        if not script:
            raise AssertionError(f"no scripted reply for operation {name!r}")
        return script.pop(0) if len(script) > 1 else script[0]


def _ok(data: Any) -> Response:
    return Response.json_response({"data": data})


def _graphql_error(code: str, message: str, path: list[str] | None = None) -> Response:
    return Response.json_response(
        {
            "data": None,
            "errors": [{"message": message, "path": path or [], "extensions": {"code": code}}],
        }
    )


def _unavailable() -> Response:
    return Response(status=503, body=b'{"message":"upstream busy"}')


def run_demo(*, json_output: bool = False) -> tuple[str, bool]:
    """Run the scripted scenario; return ``(transcript, every expectation held)``."""
    clock = Clock()
    transport = Router(
        {
            "GetProfile": [
                _unavailable(),
                _unavailable(),
                _ok({"profile": {"id": "42", "handle": "ada"}}),
            ],
            "PublishPost": [
                _graphql_error("VALIDATION_ERROR", "title must not be blank", ["input", "title"]),
                _ok({"publish": {"id": "post_9"}}),
            ],
            "PublishComment": [
                _graphql_error("VALIDATION_ERROR", "body must not be blank", ["input", "body"]),
            ],
            "SyncOrders": [_unavailable()],
        }
    )
    store = Store(":memory:", clock=clock)
    policy = RetryPolicy(max_attempts=5, base_delay=0.5, factor=2.0, jitter=0.0)
    queue = DeadLetterQueue(
        store,
        endpoint="https://demo.invalid/graphql",
        transport=transport,
        policy=policy,
        inline_attempts=3,
        sleep=clock.sleep,
        clock=clock,
        timeout=5.0,
    )

    checked: list[tuple[str, bool, str]] = []
    lines: list[str] = []
    say = lines.append

    def check(name: str, held: bool, detail: str = "") -> None:
        checked.append((name, held, detail))

    say("graphql-dead-letter-queue — offline demonstration")
    say("scripted transport, fake clock, in-memory SQLite; nothing leaves this process")
    say("")

    say("1. GetProfile — two 503s, then a good answer")
    first = queue.submit(Operation(query=PROFILE, variables={"id": "42"}))
    say(f"   outcome: ok={first.ok} attempts={first.attempts} filed={first.entry is not None}")
    check("GetProfile succeeds on the third attempt", first.ok and first.attempts == 3)
    check("a delivered operation is not filed", first.entry is None)
    say("")

    say("2. PublishPost — a validation error is a bug, not a blip, so it is not retried")
    second = queue.submit(Operation(query=PUBLISH, variables={"input": {"title": ""}}))
    fatal = second.entry
    say(f"   outcome: ok={second.ok} attempts={second.attempts}")
    if fatal is not None:
        say(f"   entry {fatal.id}: {fatal.status}  fingerprint={fatal.fingerprint}")
        say(f"   error: {fatal.error_text}")
    check("a validation failure is attempted once", second.attempts == 1)
    check(
        "a validation failure is filed as dead",
        fatal is not None and fatal.status is Status.DEAD,
        f"status={fatal.status if fatal else 'unfiled'}",
    )
    say("")

    say("3. Idempotency — the same key twice is one entry, not two")
    keyed_a = queue.submit(
        Operation(query=COMMENT, variables={"input": {"body": ""}}), idempotency_key="draft-1"
    )
    keyed_b = queue.submit(
        Operation(query=COMMENT, variables={"input": {"body": ""}}), idempotency_key="draft-1"
    )
    ids = sorted({item.id for item in (keyed_a.entry, keyed_b.entry) if item is not None})
    say(f"   entry ids returned for the key: {ids}")
    check("a repeated idempotency key reuses its entry", len(ids) == 1, f"ids={ids}")
    say("")

    say("4. SyncOrders — a retryable failure that outlives its budget is filed as dead")
    tight = DeadLetterQueue(
        store,
        endpoint="https://demo.invalid/graphql",
        transport=transport,
        policy=RetryPolicy(max_attempts=2, base_delay=0.5, factor=2.0, jitter=0.0),
        inline_attempts=2,
        sleep=clock.sleep,
        clock=clock,
        timeout=5.0,
    )
    stubborn = tight.submit(Operation(query=SYNC))
    if stubborn.entry is not None:
        say(
            f"   entry {stubborn.entry.id}: {stubborn.entry.status}"
            f"  attempts={stubborn.entry.attempts}/{stubborn.entry.max_attempts}"
        )
        say(f"   error: {stubborn.entry.error_text}")
    check("an exhausted retryable failure is filed", stubborn.entry is not None)
    check(
        "no budget left means dead, not pending",
        stubborn.entry is not None and stubborn.entry.status is Status.DEAD,
    )
    say("")
    say("   draining now finds nothing due: a dead letter is not retried by accident")
    idle = queue.drain(now=clock.now)
    say(f"   drain: {json.dumps(idle.as_dict(), sort_keys=True)}")
    check("drain ignores dead letters", idle.claimed == 0)
    say("")

    say("5. Revive — a dead letter is not a lost one")
    if fatal is not None:
        revived = queue.revive(fatal.id)
        say(f"   entry {revived.id} is {revived.status} with {revived.attempts} attempt(s)")
        report = queue.drain(now=clock.now + 1.0)
        settled = store.find(fatal.id)
        say(f"   drain: {json.dumps(report.as_dict(), sort_keys=True)}")
        check(
            "a revived entry resolves on its next attempt",
            settled is not None and settled.status is Status.RESOLVED,
            f"status={settled.status if settled else 'missing'}",
        )
    say("")

    stats = store.stats()
    say("6. The queue afterwards")
    say(
        f"   {stats.total} entries: {stats.pending} pending, {stats.retrying} retrying, "
        f"{stats.dead} dead, {stats.resolved} resolved"
    )
    say(f"   {stats.attempts} attempts recorded across {stats.fingerprints} failure shape(s)")
    for row in store.failures():
        say(
            f"   {row['fingerprint']}  {row['operation']:<15}"
            f"  occurrences={row['occurrences']}  dead={row['dead']}"
        )
    say("")

    failed = [name for name, held, _detail in checked if not held]
    say(f"checks: {len(checked) - len(failed)}/{len(checked)} held")
    for name, held, detail in checked:
        if not held:
            say(f"   FAILED: {name}" + (f" ({detail})" if detail else ""))
    say("RESULT: PASS" if not failed else "RESULT: FAIL")

    transcript = "\n".join(lines)
    if json_output:
        transcript = json.dumps(
            {
                "checks": [
                    {"name": name, "held": held, "detail": detail} for name, held, detail in checked
                ],
                "stats": stats.as_dict(),
                "result": "PASS" if not failed else "FAIL",
            },
            indent=2,
            sort_keys=True,
        )
    queue.close()
    return transcript, not failed


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``python -m gdlq.demo``."""
    import argparse

    parser = argparse.ArgumentParser(prog="gdlq-demo", description=__doc__)
    parser.add_argument("--json", action="store_true", help="print the checks as JSON")
    args = parser.parse_args(argv)
    transcript, ok = run_demo(json_output=args.json)
    print(transcript)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
