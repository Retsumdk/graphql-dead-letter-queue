"""HTTP transport.

Standard library only: ``urllib.request`` behind a two-method protocol so tests and the
demo can script exact responses without a network, and so a caller with an opinion about
connection pooling (``requests``, ``httpx``) can bring their own.
"""

from __future__ import annotations

import json
import socket
import threading
import urllib.error
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from .errors import TransportError, TransportTimeout

__all__ = ["Response", "StubTransport", "Transport", "UrllibTransport"]


@dataclass(frozen=True)
class Response:
    status: int
    body: bytes
    headers: Mapping[str, str] = field(default_factory=dict)

    def header(self, name: str) -> str | None:
        wanted = name.lower()
        for key, value in self.headers.items():
            if key.lower() == wanted:
                return value
        return None

    def json(self) -> Any:
        try:
            return json.loads(self.body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise TransportError(f"response is not JSON: {exc}", retryable=False) from exc

    @classmethod
    def json_response(cls, payload: Any, status: int = 200) -> Response:
        return cls(
            status=status,
            body=json.dumps(payload).encode("utf-8"),
            headers={"content-type": "application/json"},
        )


@runtime_checkable
class Transport(Protocol):
    def post(
        self,
        url: str,
        body: bytes,
        headers: Mapping[str, str],
        timeout: float,
    ) -> Response:
        """Send a POST and return the response, including 4xx and 5xx responses."""
        ...


def check_endpoint(endpoint: str) -> str:
    if not endpoint.startswith(("http://", "https://")):
        raise TransportError(f"endpoint must be http(s), got {endpoint!r}", retryable=False)
    if len(endpoint) < len("https://") + 1:
        raise TransportError("endpoint has no host", retryable=False)
    return endpoint


class UrllibTransport:
    """Real HTTP with a hard deadline and typed failures."""

    def __init__(self, user_agent: str = "graphql-dead-letter-queue/1.0") -> None:
        self.user_agent = user_agent

    def post(
        self,
        url: str,
        body: bytes,
        headers: Mapping[str, str],
        timeout: float,
    ) -> Response:
        check_endpoint(url)
        request = urllib.request.Request(url, data=body, method="POST")
        request.add_header("content-type", "application/json")
        request.add_header("accept", "application/json")
        request.add_header("user-agent", self.user_agent)
        for key, value in headers.items():
            request.add_header(key, value)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as handle:
                return Response(
                    status=handle.status,
                    body=handle.read(),
                    headers=dict(handle.headers.items()),
                )
        except urllib.error.HTTPError as exc:
            return Response(
                status=exc.code,
                body=exc.read() or b"",
                headers=dict(exc.headers.items()) if exc.headers else {},
            )
        except TimeoutError as exc:
            raise TransportTimeout(f"no response within {timeout:g}s") from exc
        except urllib.error.URLError as exc:
            reason = exc.reason
            if isinstance(reason, (socket.timeout, TimeoutError)):
                raise TransportTimeout(f"no response within {timeout:g}s") from exc
            raise TransportError(f"connection failed: {reason}") from exc
        except OSError as exc:
            raise TransportError(f"connection failed: {exc}") from exc


class StubTransport:
    """Replay a script of responses; every call is recorded for assertions."""

    def __init__(self, script: list[Response | Exception] | None = None) -> None:
        self._script = list(script or [])
        self.calls: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self.closed = False

    def push(self, *items: Response | Exception) -> StubTransport:
        with self._lock:
            self._script.extend(items)
        return self

    @property
    def remaining(self) -> int:
        with self._lock:
            return len(self._script)

    def post(
        self,
        url: str,
        body: bytes,
        headers: Mapping[str, str],
        timeout: float,
    ) -> Response:
        check_endpoint(url)
        with self._lock:
            self.calls.append(
                {
                    "url": url,
                    "body": json.loads(body.decode("utf-8")),
                    "headers": dict(headers),
                    "timeout": timeout,
                }
            )
            if not self._script:
                raise TransportError("stub has no scripted response left", retryable=False)
            item = self._script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def close(self) -> None:
        self.closed = True
