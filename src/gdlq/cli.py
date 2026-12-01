"""Command line: `gdlq <command>`.

Every command answers either text a person can read or the same thing as JSON under
``--json``, and every one of them closes with a stable exit code so a shell script can
branch without parsing prose.  Exit codes: ``0`` success, ``1`` the operation failed and
was queued, ``2`` bad usage or configuration, ``3`` the queue is empty in a command that
required work, ``130`` interrupted.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from . import __version__
from .errors import ConfigError, DLQError, StoreError, TransportError
from .graphql import Operation
from .model import Entry, Status
from .queue import DeadLetterQueue
from .retry import RetryPolicy
from .store import Store
from .transport import UrllibTransport

EXIT_OK = 0
EXIT_QUEUED = 1
EXIT_USAGE = 2
EXIT_EMPTY = 3

DEFAULT_DB = "queue.db"


class Context:
    """Everything a subcommand needs, built once from the global options."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.json = bool(args.json)
        self.endpoint = args.endpoint or os.environ.get("GDLQ_ENDPOINT", "")
        self.path = args.db or os.environ.get("GDLQ_DB", DEFAULT_DB)
        self.timeout = float(args.timeout)
        policy = RetryPolicy(
            max_attempts=int(args.max_attempts),
            base_delay=float(args.base_delay),
            factor=float(args.factor),
            max_delay=float(args.max_delay),
            jitter=float(args.jitter),
        )
        self.policy = policy
        self._store: Store | None = None
        self._queue: DeadLetterQueue | None = None

    @property
    def store(self) -> Store:
        if self._store is None:
            self._store = Store(self.path)
        return self._store

    @property
    def queue(self) -> DeadLetterQueue:
        if self._queue is None:
            if not self.endpoint:
                raise ConfigError(
                    "no endpoint: pass --endpoint or set GDLQ_ENDPOINT "
                    "(for example https://api.example.com/graphql)"
                )
            self._queue = DeadLetterQueue(
                self.store,
                endpoint=self.endpoint,
                transport=UrllibTransport(),
                policy=self.policy,
                timeout=self.timeout,
            )
        return self._queue

    def emit(self, payload: dict[str, Any], human: str) -> None:
        print(json.dumps(payload, indent=2, sort_keys=False) if self.json else human)

    def close(self) -> None:
        if self._store is not None:
            self._store.close()
            self._store = None


def _coerce(text: str) -> Any:
    """Read a CLI value as JSON when it looks like JSON, else keep the string."""
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return text


def parse_variables(pairs: Sequence[str]) -> dict[str, Any]:
    """``--var id=42 --var tags='["a"]'`` and ``--var-json '{"id":42}'`` both work."""
    variables: dict[str, Any] = {}
    for pair in pairs:
        if "=" not in pair:
            raise ConfigError(f"--var expects key=value, got {pair!r}")
        key, _, raw = pair.partition("=")
        key = key.strip()
        if not key:
            raise ConfigError(f"--var has no key: {pair!r}")
        variables[key] = _coerce(raw)
    return variables


def parse_headers(pairs: Sequence[str]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for pair in pairs:
        name, _, value = pair.partition(":")
        if not value or not name.strip():
            raise ConfigError(f"--header expects 'Name: value', got {pair!r}")
        headers[name.strip()] = value.strip()
    return headers


def _read_query(args: argparse.Namespace) -> str:
    if args.file:
        text = Path(args.file).read_text(encoding="utf-8")
    elif args.stdin:
        data = json.load(sys.stdin)
        if not isinstance(data, dict):
            raise ConfigError("--stdin expects a JSON object with a 'query' key")
        if args.query is None:
            args.query = str(data.get("query") or "")
        args.var_json = [json.dumps(data.get("variables") or {})]
        if data.get("idempotencyKey") and not args.idempotency_key:
            args.idempotency_key = str(data["idempotencyKey"])
        text = args.query or ""
    else:
        text = args.query or ""
    if not text.strip():
        raise ConfigError("no query: pass --query, --file or --stdin")
    return text


def _entry_line(entry: Entry) -> str:
    when = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(entry.first_seen))
    nxt = time.strftime("%H:%M:%S", time.localtime(entry.next_attempt)) if entry.open else "-"
    return (
        f"{entry.id:>4}  {entry.status!s:<8}  {entry.operation:<22}"
        f"  tries={entry.attempts}/{entry.max_attempts}  code={entry.error_code:<20}"
        f"  first={when}  next={nxt}"
    )


def cmd_run(ctx: Context) -> int:
    query = _read_query(ctx.args)
    variables: dict[str, Any] = {}
    for blob in ctx.args.var_json:
        payload = json.loads(blob)
        if not isinstance(payload, dict):
            raise ConfigError("--var-json expects a JSON object")
        variables.update(payload)
    variables.update(parse_variables(ctx.args.var))
    operation = Operation(
        query=query,
        variables=variables,
        name=ctx.args.name or "",
        headers=parse_headers(ctx.args.header),
    )
    outcome = ctx.queue.submit(
        operation,
        idempotency_key=ctx.args.idempotency_key,
        tags=ctx.args.tag,
        retry=not ctx.args.no_retry,
    )
    payload = outcome.as_dict()
    payload["endpoint"] = ctx.endpoint
    if ctx.json:
        print(json.dumps(payload, indent=2))
    elif outcome.ok:
        print(
            f"ok  {outcome.operation}  {outcome.attempts} attempt(s)  {outcome.duration_ms:.0f}ms"
        )
        print(json.dumps(outcome.data, indent=2))
    else:
        entry = outcome.entry
        print(f"failed  {outcome.operation}  {outcome.attempts} attempt(s)")
        for error in outcome.errors:
            print(f"  {error}")
        if entry is not None:
            print(f"queued as entry {entry.id}; run `gdlq drain` to retry it")
    return EXIT_OK if outcome.ok else EXIT_QUEUED


def cmd_drain(ctx: Context) -> int:
    args = ctx.args
    started = time.time()
    passes = 0
    total = {"claimed": 0, "resolved": 0, "rescheduled": 0, "dead": 0, "errors": 0}
    try:
        while True:
            report = ctx.queue.drain(limit=args.limit, lease_seconds=args.lease_seconds)
            passes += 1
            for key, value in report.as_dict().items():
                total[key] = total.get(key, 0) + value
            if not args.watch:
                break
            if report.claimed == 0:
                time.sleep(args.watch)
            if args.max_passes and passes >= args.max_passes:
                break
    except KeyboardInterrupt:
        return 130
    payload = {
        "passes": passes,
        "seconds": round(time.time() - started, 3),
        **total,
        "stats": ctx.store.stats().as_dict(),
    }
    human = (
        f"drained {passes} pass(es): {total['resolved']} resolved, "
        f"{total['rescheduled']} rescheduled, {total['dead']} dead, "
        f"{total['errors']} error(s)"
    )
    ctx.emit(payload, human)
    return EXIT_OK


def cmd_list(ctx: Context) -> int:
    entries = ctx.store.list_entries(
        status=ctx.args.status, fingerprint=ctx.args.fingerprint, limit=ctx.args.limit
    )
    payload = {"entries": [entry.as_dict(include_operation=False) for entry in entries]}
    if ctx.json:
        print(json.dumps(payload, indent=2))
    elif not entries:
        print("queue is empty")
    else:
        for entry in entries:
            print(_entry_line(entry))
    return EXIT_OK


def cmd_show(ctx: Context) -> int:
    entry = ctx.store.find(ctx.args.id)
    if entry is None:
        print(f"no entry with id {ctx.args.id}", file=sys.stderr)
        return EXIT_EMPTY
    attempts = [attempt.as_dict() for attempt in ctx.store.attempts(entry.id)]
    payload = {**entry.as_dict(), "attemptsLog": attempts}
    if ctx.json:
        print(json.dumps(payload, indent=2))
        return EXIT_OK
    print(_entry_line(entry))
    print(f"fingerprint: {entry.fingerprint}")
    print(f"error:       {entry.error_text}")
    print(f"query:\n{entry.operation.query}")
    if entry.operation.variables:
        print(f"variables:   {json.dumps(dict(entry.operation.variables))}")
    print("attempts:")
    for attempt in attempts:
        stamp = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(float(attempt["at"])))
        print(
            f"  {attempt['number']:>2}  {stamp}  {attempt['kind']:<8}"
            f"  retryable={attempt['retryable']}  {attempt['error']}"
        )
    return EXIT_OK


def cmd_retry(ctx: Context) -> int:
    entry = ctx.store.find(ctx.args.id)
    if entry is None:
        print(f"no entry with id {ctx.args.id}", file=sys.stderr)
        return EXIT_EMPTY
    reopened = ctx.store.reopen(
        entry.id, reset_attempts=not ctx.args.keep_attempts, delay=ctx.args.delay
    )
    ctx.emit(
        {"entry": reopened.as_dict(include_operation=False)},
        f"entry {reopened.id} is {reopened.status}, {reopened.attempts} attempt(s) on record",
    )
    if ctx.args.now:
        return cmd_drain(
            Context(
                argparse.Namespace(
                    **{**vars(ctx.args), "watch": 0, "limit": 1, "lease_seconds": 60.0}
                )
            )
        )
    return EXIT_OK


def cmd_purge(ctx: Context) -> int:
    removed = ctx.store.purge(status=ctx.args.status, older_than_days=ctx.args.older_than)
    ctx.emit({"removed": removed}, f"removed {removed} entry(ies)")
    return EXIT_OK


def cmd_stats(ctx: Context) -> int:
    stats = ctx.store.stats()
    grouped = ctx.store.failures()
    payload = {**stats.as_dict(), "causes": grouped}
    if ctx.json:
        print(json.dumps(payload, indent=2))
        return EXIT_OK
    print(
        f"{stats.total} entries: {stats.pending} pending, {stats.retrying} retrying, "
        f"{stats.dead} dead, {stats.resolved} resolved"
    )
    print(
        f"{stats.due} due now, {stats.attempts} attempts recorded, "
        f"{stats.fingerprints} distinct failure shape(s)"
    )
    if grouped:
        print("\ncause                                      occurrences  attempts  dead  operation")
        for row in grouped[:10]:
            print(
                f"{row['fingerprint']:<10}  {row['operation']:<28}"
                f"  {row['occurrences']:>4}  {row['attempts']:>5}  {row['dead']:>4}"
            )
    return EXIT_OK


def cmd_export(ctx: Context) -> int:
    entries = ctx.store.list_entries(status=ctx.args.status, limit=ctx.args.limit)
    payload = [entry.as_dict() for entry in entries]
    print(json.dumps(payload, indent=2))
    return EXIT_OK


def cmd_config(ctx: Context) -> int:
    payload = {
        "version": __version__,
        "db": ctx.path,
        "endpoint": ctx.endpoint or None,
        "timeout": ctx.timeout,
        "policy": {
            "maxAttempts": ctx.policy.max_attempts,
            "baseDelay": ctx.policy.base_delay,
            "factor": ctx.policy.factor,
            "maxDelay": ctx.policy.max_delay,
            "jitter": ctx.policy.jitter,
        },
        "runtime": sys.version.split()[0],
    }
    ctx.emit(payload, json.dumps(payload, indent=2))
    return EXIT_OK


def cmd_demo(ctx: Context) -> int:
    from .demo import run_demo

    transcript, ok = run_demo(json_output=ctx.json)
    print(transcript)
    return EXIT_OK if ok else EXIT_QUEUED


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gdlq",
        description="Durable retries and a dead letter queue for GraphQL operations.",
    )
    parser.add_argument("--version", action="version", version=f"gdlq {__version__}")
    parser.add_argument("--db", help="SQLite file for queue state (default: queue.db)")
    parser.add_argument("--endpoint", help="GraphQL HTTP endpoint (or GDLQ_ENDPOINT)")
    parser.add_argument(
        "--timeout", type=float, default=float(os.environ.get("GDLQ_TIMEOUT", "30"))
    )
    parser.add_argument(
        "--max-attempts", type=int, default=int(os.environ.get("GDLQ_MAX_ATTEMPTS", "5"))
    )
    parser.add_argument("--base-delay", type=float, default=0.5)
    parser.add_argument("--factor", type=float, default=2.0)
    parser.add_argument("--max-delay", type=float, default=60.0)
    parser.add_argument("--jitter", type=float, default=0.25)
    parser.add_argument("--json", action="store_true", help="machine-readable output")

    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="execute an operation now, queueing it on failure")
    run.add_argument("--query", "-q", help="GraphQL document")
    run.add_argument("--file", "-f", help="read the document from a file")
    run.add_argument("--stdin", action="store_true", help="read {query, variables} as JSON")
    run.add_argument("--var", "-V", action="append", default=[], help="key=value (repeatable)")
    run.add_argument("--var-json", action="append", default=[], help="variables as a JSON object")
    run.add_argument("--header", "-H", action="append", default=[], help="'Name: value'")
    run.add_argument("--name", help="operation name when the document has none")
    run.add_argument("--tag", action="append", default=[], help="tag the entry (repeatable)")
    run.add_argument("--idempotency-key", help="repeating this key reuses the entry on file")
    run.add_argument("--no-retry", action="store_true", help="one attempt only")
    run.set_defaults(func=cmd_run)

    drain = sub.add_parser("drain", help="retry everything that is due")
    drain.add_argument("--limit", type=int, default=50)
    drain.add_argument("--lease-seconds", type=float, default=120.0)
    drain.add_argument("--watch", type=float, default=0.0, help="keep draining every N seconds")
    drain.add_argument("--max-passes", type=int, default=0)
    drain.set_defaults(func=cmd_drain)

    listing = sub.add_parser("list", help="show queue entries")
    listing.add_argument("--status", choices=[str(s) for s in Status])
    listing.add_argument("--fingerprint")
    listing.add_argument("--limit", type=int, default=50)
    listing.set_defaults(func=cmd_list)

    show = sub.add_parser("show", help="one entry, with its attempt history")
    show.add_argument("id", type=int)
    show.set_defaults(func=cmd_show)

    retry = sub.add_parser("retry", help="re-arm a dead or resolved entry")
    retry.add_argument("id", type=int)
    retry.add_argument("--keep-attempts", action="store_true")
    retry.add_argument("--delay", type=float, default=0.0)
    retry.add_argument("--now", action="store_true", help="drain it immediately")
    retry.set_defaults(func=cmd_retry)

    purge = sub.add_parser("purge", help="delete entries by state or age")
    purge.add_argument("--status", choices=[str(s) for s in Status])
    purge.add_argument("--older-than", type=float, help="days")
    purge.set_defaults(func=cmd_purge)

    stats = sub.add_parser("stats", help="depth by state, plus the grouped causes")
    stats.set_defaults(func=cmd_stats)

    export = sub.add_parser("export", help="dump entries as JSON for another tool")
    export.add_argument("--status", choices=[str(s) for s in Status])
    export.add_argument("--limit", type=int, default=1000)
    export.set_defaults(func=cmd_export)

    config = sub.add_parser("config", help="print the effective configuration")
    config.set_defaults(func=cmd_config)

    demo = sub.add_parser("demo", help="run the offline, deterministic demonstration")
    demo.set_defaults(func=cmd_demo)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        signal.signal(signal.SIGINT, signal.default_int_handler)
    except (ValueError, OSError):
        pass
    ctx = Context(args)
    try:
        return int(args.func(ctx))
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except TransportError as exc:
        print(f"transport error: {exc}", file=sys.stderr)
        return EXIT_QUEUED
    except StoreError as exc:
        print(f"store error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except DLQError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_QUEUED
    except KeyboardInterrupt:
        return 130
    except BrokenPipeError:
        return EXIT_OK
    finally:
        ctx.close()


if __name__ == "__main__":
    raise SystemExit(main())
