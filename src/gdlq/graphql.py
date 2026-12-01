"""GraphQL operations, error normalisation, and a single call.

A GraphQL endpoint answers 200 with an ``errors`` array for most failures, so HTTP status
alone cannot drive a retry decision.  Every error is normalised to ``(code, message,
path)`` and the code — not the message — is what the retry policy consults.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from .errors import InvalidOperation, TransportError
from .retry import RetryPolicy
from .transport import Response, Transport

__all__ = ["CallResult", "GraphQLErrorInfo", "Operation", "execute"]

_NAMED = re.compile(
    r"^\s*(?:(?:query|mutation|subscription)\s+([A-Za-z_][A-Za-z0-9_]*))", re.IGNORECASE
)
_FIELD = re.compile(
    r"^\s*(?:query|mutation|subscription)?\s*\{?\s*([A-Za-z_][A-Za-z0-9_]*)", re.IGNORECASE
)
_STATUS_CODES = {
    400: "BAD_REQUEST",
    401: "UNAUTHORIZED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    413: "PAYLOAD_TOO_LARGE",
    415: "UNSUPPORTED_MEDIA_TYPE",
    422: "VALIDATION_ERROR",
    429: "RATE_LIMITED",
    500: "INTERNAL_SERVER_ERROR",
    501: "NOT_IMPLEMENTED",
    502: "BAD_GATEWAY",
    503: "SERVICE_UNAVAILABLE",
    504: "GATEWAY_TIMEOUT",
}


@dataclass(frozen=True)
class Operation:
    """A GraphQL document plus the variables and headers to send with it."""

    query: str
    variables: Mapping[str, Any] = field(default_factory=dict)
    name: str = ""
    operation_type: str = "query"
    headers: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.query or not self.query.strip():
            raise InvalidOperation("query is empty")
        if "{" not in self.query:
            raise InvalidOperation("query has no selection set")
        object.__setattr__(self, "variables", dict(self.variables))
        object.__setattr__(self, "headers", dict(self.headers))
        if not self.name:
            named = _NAMED.match(self.query)
            if named:
                object.__setattr__(self, "name", named.group(1))
            else:
                field_name = _FIELD.match(self.query.strip())
                object.__setattr__(self, "name", field_name.group(1) if field_name else "anonymous")
        if not self.operation_type or self.operation_type not in {
            "query",
            "mutation",
            "subscription",
        }:
            raise InvalidOperation(f"unknown operation type {self.operation_type!r}")

    @property
    def payload(self) -> dict[str, Any]:
        body: dict[str, Any] = {"query": self.query}
        if self.variables:
            body["variables"] = dict(self.variables)
        if self.name and self.name != "anonymous":
            body["operationName"] = self.name
        return body

    @property
    def body(self) -> bytes:
        return json.dumps(self.payload).encode("utf-8")

    @property
    def digest(self) -> str:
        payload = json.dumps(self.payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "type": self.operation_type,
            "digest": self.digest,
            "variables": dict(self.variables),
            "query": self.query,
        }


@dataclass(frozen=True)
class GraphQLErrorInfo:
    """One entry from a GraphQL ``errors`` array."""

    code: str
    message: str
    path: tuple[str, ...] = ()
    retryable: bool = False

    def __str__(self) -> str:
        where = ".".join(self.path)
        return f"{self.code}: {self.message}" + (f" (at {where})" if where else "")

    def as_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "path": list(self.path),
            "retryable": self.retryable,
        }

    @classmethod
    def from_payload(
        cls, entry: Mapping[str, Any], *, policy: RetryPolicy | None = None
    ) -> GraphQLErrorInfo:
        policy = policy or RetryPolicy()
        extensions = entry.get("extensions") or {}
        if not isinstance(extensions, Mapping):
            extensions = {}
        code = str(
            extensions.get("code") or extensions.get("type") or entry.get("code") or "GRAPHQL_ERROR"
        ).upper()
        path = entry.get("path") or ()
        if isinstance(path, (str, int)):
            path = (path,)
        retryable = policy.should_retry_codes([code])
        if code not in policy.retry_codes and code not in policy.fatal_codes:
            retryable = bool(extensions.get("retryable"))
        return cls(
            code=code,
            message=str(entry.get("message") or "").strip() or "no message",
            path=tuple(str(part) for part in path if isinstance(part, (str, int))),
            retryable=retryable,
        )


@dataclass(frozen=True)
class CallResult:
    """The outcome of one round trip, including the failures."""

    status: int = 0
    data: Any = None
    errors: tuple[GraphQLErrorInfo, ...] = ()
    duration_ms: float = 0.0
    retry_after: float | None = None
    origin: str = "graphql"

    @property
    def ok(self) -> bool:
        """True when the response carried data and no GraphQL errors."""
        return self.status != 0 and not self.errors and self.status < 400

    @property
    def retryable(self) -> bool:
        """True only when every error in the response is worth repeating."""
        return bool(self.errors) and all(error.retryable for error in self.errors)

    @property
    def codes(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(error.code for error in self.errors))

    @property
    def message(self) -> str:
        return "; ".join(str(error) for error in self.errors) or "operation failed"

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "status": self.status,
            "durationMs": round(self.duration_ms, 3),
            "data": self.data,
            "errors": [error.as_dict() for error in self.errors],
            "retryAfter": self.retry_after,
        }


def _retry_after(headers: Mapping[str, str]) -> float | None:
    for key, value in headers.items():
        if key.lower() == "retry-after":
            try:
                return max(0.0, float(value))
            except (TypeError, ValueError):
                return None
    return None


def _from_http(status: int, payload: Mapping[str, Any]) -> CallResult:
    code = _STATUS_CODES.get(status, f"HTTP_{status}")
    message = str(payload.get("message") or payload.get("detail") or f"HTTP {status}")
    error = GraphQLErrorInfo(
        code=code,
        message=message,
        retryable=RetryPolicy().should_retry_status(status),
    )
    return CallResult(status=status, errors=(error,), origin="http")


def execute(
    transport: Transport,
    endpoint: str,
    operation: Operation,
    *,
    policy: RetryPolicy | None = None,
    timeout: float = 30.0,
) -> CallResult:
    """POST one operation and normalise whatever comes back.

    Transport failures raise :class:`~gdlq.errors.TransportError`; HTTP and GraphQL
    failures are returned as a :class:`CallResult` so the caller can decide.
    """
    policy = policy or RetryPolicy()
    started = time.perf_counter()
    body = json.dumps(operation.payload).encode("utf-8")
    headers = {"accept": "application/json", **dict(operation.headers)}
    response: Response = transport.post(endpoint, body, headers, timeout)
    duration_ms = (time.perf_counter() - started) * 1000.0
    retry_after = _retry_after(response.headers)

    try:
        payload = response.json()
    except TransportError as exc:
        code = _STATUS_CODES.get(response.status, f"HTTP_{response.status}")
        return CallResult(
            status=response.status,
            errors=(GraphQLErrorInfo(code=code, message=str(exc), retryable=True),),
            duration_ms=duration_ms,
            retry_after=retry_after,
            origin="http",
        )

    if not isinstance(payload, Mapping):
        return CallResult(
            status=response.status,
            errors=(
                GraphQLErrorInfo(
                    code="MALFORMED_RESPONSE",
                    message=f"expected an object, got {type(payload).__name__}",
                    retryable=True,
                ),
            ),
            duration_ms=duration_ms,
            origin="malformed",
        )

    if response.status >= 400 and not payload.get("errors"):
        result = _from_http(response.status, payload)
        return CallResult(
            status=result.status,
            errors=result.errors,
            duration_ms=duration_ms,
            retry_after=retry_after,
            origin="http",
        )

    raw_errors = payload.get("errors") or ()
    if isinstance(raw_errors, Mapping):
        raw_errors = (raw_errors,)
    errors: list[GraphQLErrorInfo] = []
    for entry in raw_errors:
        if isinstance(entry, Mapping):
            errors.append(GraphQLErrorInfo.from_payload(entry, policy=policy))
        elif entry:
            errors.append(
                GraphQLErrorInfo(code="GRAPHQL_ERROR", message=str(entry), retryable=False)
            )

    if not errors and response.status >= 400:
        result = _from_http(response.status, payload)
        errors.extend(result.errors)

    return CallResult(
        status=response.status,
        data=payload.get("data"),
        errors=tuple(errors),
        duration_ms=duration_ms,
        retry_after=retry_after,
    )


def operation_from_document(text: str, variables: Mapping[str, Any] | None = None) -> Operation:
    """Build an operation from a query document, inferring its name."""
    return Operation(query=text, variables=variables or {})


def probe(transport: Transport, endpoint: str, *, timeout: float = 5.0) -> CallResult:
    """Ask an endpoint for its schema fields; a cheap liveness check."""
    return execute(transport, endpoint, Operation(query="{ __typename }"), timeout=timeout)


def as_errors(
    items: Sequence[Mapping[str, Any]], policy: RetryPolicy | None = None
) -> tuple[GraphQLErrorInfo, ...]:
    return tuple(GraphQLErrorInfo.from_payload(item, policy=policy) for item in items)
