"""Fixtures shared by the test suite: a real HTTP endpoint and a temporary database."""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest


class GraphQLStubHandler(BaseHTTPRequestHandler):
    """A tiny GraphQL endpoint that replays a script and records what it was sent."""

    protocol_version = "HTTP/1.1"
    script: list[dict[str, Any]] = []
    requests: list[dict[str, Any]] = []
    delay: float = 0.0

    def do_POST(self) -> None:
        length = int(self.headers.get("content-length") or 0)
        payload = json.loads(self.rfile.read(length) or b"{}")
        type(self).requests.append(
            {"body": payload, "headers": dict(self.headers), "path": self.path}
        )
        if self.delay:
            import time

            time.sleep(self.delay)
        item = type(self).script.pop(0) if type(self).script else {"data": {"ok": True}}
        body = json.dumps(item["body"]).encode("utf-8")
        self.send_response(int(item.get("status", 200)))
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        for key, value in (item.get("headers") or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: Any) -> None:
        pass


@pytest.fixture
def graphql_server() -> Iterator[Any]:
    """Start a stub endpoint on a random port; queue replies with ``.script``."""
    handler = type("Handler", (GraphQLStubHandler,), {"script": [], "requests": []})
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[:2]
    handler.url = f"http://{host}:{port}/graphql"  # type: ignore[attr-defined]
    try:
        yield handler
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "queue.db"
