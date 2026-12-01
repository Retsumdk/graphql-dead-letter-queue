# graphql-dead-letter-queue

A durable dead letter queue for GraphQL operations: retry with backoff, park what still fails, and replay it later — with every attempt on the record.

```bash
pip install git+https://github.com/Retsumdk/graphql-dead-letter-queue
gdlq run --endpoint https://api.example.com/graphql --file send.graphql
gdlq stats
```

No runtime dependencies. Python 3.11+, standard library only, SQLite for state.

## The problem

A GraphQL endpoint almost never says "500". It answers **200 OK** with an `errors` array, or 200 with `data: null`, or 429 with a `Retry-After` header, or it hangs until the socket dies. Anything that retries on HTTP status alone retries the wrong things: it hammers a validation error that will never pass and gives up on the one blip that would have cleared in 400 ms.

And when retries are exhausted, most clients raise. The operation is now lost — no record of what it was, what the server said, or how many times it was tried. In an agent pipeline the caller is usually a scheduler that died with it.

## What this does about it

- **Classifies by code, not message text.** Every error is normalised to `(code, message, path)`; the code — `RATE_LIMITED`, `GRAPHQL_VALIDATION_FAILED`, `SERVICE_UNAVAILABLE` — drives the retry decision. Message text is what upstreams change; codes are what they keep.
- **Two budgets, not one.** `submit()` retries inline (`inline_attempts`, default 2) so a blip never reaches the disk. What survives that is filed, and `drain()` spends the entry's remaining budget (`max_attempts`, default 5) on a backoff schedule. A restart never resets a budget, because the count lives in the row.
- **Fails closed, loudly.** A fatal error (validation, auth, bad input) is filed `dead` on the first attempt instead of burning the budget on a bug.
- **Two workers, one database.** Claiming an entry takes a lease with a random token; every write is fenced by that token. A worker that dies mid-attempt leaves a lease that expires, not a row stuck forever.
- **Groups failures instead of logging them.** A fingerprint over the operation name and the *shape* of the failure (codes, field paths, message with volatile parts normalised away) turns 10,000 timeouts into one row with `occurrences=10000`.

## Quick start

```bash
git clone https://github.com/Retsumdk/graphql-dead-letter-queue
cd graphql-dead-letter-queue
python3 -m venv .venv && source .venv/bin/activate
pip install -e .            # or: pip install -r requirements-dev.txt and use PYTHONPATH=src
pytest -q                   # 95 tests
bash bin/verify.sh          # lint, types, coverage floor, demo diff, examples, CLI
```

Point it at any GraphQL endpoint:

```bash
gdlq --endpoint https://api.example.com/graphql \
     run --query 'mutation Send($id: ID!) { send(id: $id) { ok } }' --var id=42
```

Expected output on success:

```
ok  Send  1 attempt(s)  6ms
{
  "send": {
    "ok": true
  }
}
```

When the endpoint is down, the exit code is `1` and the operation is on disk:

```
filed  Send as entry 1 (SERVICE_UNAVAILABLE) — retrying in 0.5s
```

```bash
gdlq --endpoint https://api.example.com/graphql drain
# drained 1 pass(es): 1 resolved, 0 rescheduled, 0 dead, 0 error(s)
gdlq stats
# 1 entries: 0 pending, 0 retrying, 0 dead, 1 resolved
```

## Using it as a library

```python
from gdlq import DeadLetterQueue, Operation, RetryPolicy, Store

queue = DeadLetterQueue(
    Store("queue.db"),
    endpoint="https://api.example.com/graphql",
    policy=RetryPolicy(max_attempts=5, base_delay=0.5, factor=2.0, max_delay=60, jitter=0.25),
    timeout=30,
)

outcome = queue.submit(
    Operation(
        query="mutation Send($id: ID!) { send(id: $id) { ok } }",
        variables={"id": "42"},
        headers={"authorization": "Bearer …"},
    ),
    idempotency_key="send-42",   # the same key twice is one entry, not two
)

if not outcome.ok:
    print(outcome.entry.id, outcome.entry.status, outcome.entry.error_text)
    # 1 dead VALIDATION_ERROR: title must not be blank (at input.title)

queue.drain()          # spend one attempt on every due entry
queue.revive(1)        # put a dead letter back in the queue with a fresh budget
queue.stats()          # depth by state, due now, distinct failure shapes
queue.close()
```

`submit()` never raises for a failed operation — the failure is the return value. Transport errors, HTTP errors and GraphQL errors all arrive as a normalised result.

## How it works

```
submit(op)                          drain()
   │                                   │
   ├─ POST ──► ok? return             ├─ claim due entries (lease, 120 s)
   │           no, retryable?         ├─ one attempt each, same classification
   │           sleep(delay(attempt))  ├─ ok        → resolved
   │           up to inline_attempts  ├─ retryable → retrying, next_attempt = now + delay
   │                                  └─ else      → dead
   └─ file entry: query, variables, headers, every attempt,
      fingerprint, status, attempt count, next attempt time
```

**Backoff.** `delay = min(max_delay, base_delay × factor^(n-1))`, reduced by up to `jitter` (full-jitter style) so a fleet failing at the same instant does not return at the same instant. A `Retry-After` header wins over the computed delay when it is longer.

**Classification.**

| Observed | Code | Kind | Retried |
| --- | --- | --- | --- |
| No response (DNS, reset, timeout) | `TRANSPORT_ERROR` / `TIMEOUT` | transport | yes, unless the transport says otherwise |
| 429, 500, 502, 503, 504, 408 | `RATE_LIMITED`, `SERVICE_UNAVAILABLE`, … | http | yes |
| 400, 401, 403, 404, 422 | `BAD_REQUEST`, `UNAUTHORIZED`, … | http | no |
| `errors[].extensions.code` in the retry set | `INTERNAL`, `TIMEOUT`, `THROTTLED`, … | graphql | yes |
| `GRAPHQL_VALIDATION_FAILED`, `BAD_USER_INPUT`, … | as sent | graphql | no |
| 200 with a body that is not an object | `MALFORMED_RESPONSE` | malformed | yes |

**Storage.** One SQLite file, WAL mode, three tables: `entries`, `attempts`, `leases`. Every failed attempt is a row, so `gdlq show 1` prints the whole history — time, kind, status code, duration, message — not just the last error.

## CLI

| Command | What it does |
| --- | --- |
| `gdlq run -q QUERY [-V k=v] [-f file] [--stdin]` | Execute now; file it on failure. Exit `0` delivered, `1` filed |
| `gdlq drain [--limit N] [--watch SECONDS] [--max-passes N]` | Spend one attempt on every due entry |
| `gdlq list [--status dead] [--fingerprint HASH]` | Entries, dead first |
| `gdlq show ID` | One entry with its attempt history |
| `gdlq retry ID [--now]` | Re-arm a dead or resolved entry |
| `gdlq purge --status dead --older-than 7` | Delete by state and/or age (refuses to delete everything) |
| `gdlq stats` | Depth by state, due now, grouped causes |
| `gdlq export --status dead` | JSON for another tool |
| `gdlq config` | Effective endpoint, timeout and policy |
| `gdlq demo` | Offline, deterministic demonstration (9 checks, no network) |

Global flags: `--db PATH` (default `queue.db`), `--endpoint URL`, `--timeout`, `--max-attempts`, `--base-delay`, `--factor`, `--max-delay`, `--jitter`, `--json`. Every command prints text or the same payload as JSON under `--json`; exit codes are stable (`0` ok, `1` filed, `2` usage/config, `3` empty, `130` interrupted).

## Configuration

`GDLQ_ENDPOINT`, `GDLQ_TIMEOUT`, `GDLQ_MAX_ATTEMPTS` are read when the flag is absent. The retry policy is a frozen dataclass, so it can also be built in code:

```python
RetryPolicy(max_attempts=8, base_delay=0.25, factor=1.5, max_delay=30, jitter=0.5,
            retry_statuses=frozenset({429, 500, 502, 503, 504}),
            retry_codes=frozenset({"RATE_LIMITED", "INTERNAL"}),
            fatal_codes=frozenset({"GRAPHQL_VALIDATION_FAILED"}))
```

Bad values raise `ConfigError` at construction, not halfway through a retry loop.

## The demonstration

`gdlq demo` runs the real queue against a scripted transport and a fake clock, prints what happened, and checks its own output — so the README's claims fail loudly if the code drifts:

```
1. GetProfile — two 503s, then a good answer
   outcome: ok=True attempts=3 queued=False

2. PublishPost — a validation error is a bug, not a blip, so it is not retried
   entry 1: dead  fingerprint=305e11ba7495e170

3. Idempotency — the same key twice is one entry, not two

4. SyncOrders — a transport failure that outlives its budget is filed as dead

5. Revive — a dead letter is not a lost one

checks: 9/9 held
RESULT: PASS
```

The exact transcript is pinned in `bin/demo-output.txt` and diffed by `bin/verify.sh`.

## Tests

```bash
pytest -q                          # 95 tests
pytest -q --cov=gdlq --cov-report=term-missing
bash bin/verify.sh                 # 9 checks, RESULT: PASS
```

The suite covers the store (idempotency keys, leases, lease theft, purge safety, reopen), the retry policy (jitter bounds, fatal-vs-retryable), error normalisation (status vs payload vs malformed), fingerprint stability, the queue end to end (inline retries, parking, drain, give-up, revive, limit), the CLI (every command, JSON shapes, exit codes) — plus a real socket server in `tests/conftest.py` so the transport is exercised over HTTP, not just against a stub.

## Limits, stated plainly

- One GraphQL document per entry. Batched/aliased multi-operation documents are supported as they are sent, but the queue retries them as a unit.
- Subscriptions are out of scope: this is request/response.
- `store.submit()` retries inline, so a hung endpoint costs up to `timeout × inline_attempts` on the caller's thread. Set `retry=False` to file immediately.
- The fingerprint uses the message shape as a secondary signal; a server that randomises error text per request will split one cause into several rows.
- SQLite is the store. One file, shared safely between processes on one host — not a distributed queue.

## License

MIT © Retsumdk — see [LICENSE](LICENSE).
