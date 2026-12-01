"""Transport: real HTTP deadlines and the scripted stand-in."""

from __future__ import annotations

import json
import socket
import threading

import pytest

from gdlq.errors import TransportError, TransportTimeout
from gdlq.transport import Response, StubTransport, UrllibTransport, check_endpoint


def test_response_helpers() -> None:
    response = Response(status=200, body=b'{"a":1}', headers={"Content-Type": "application/json"})
    assert response.json() == {"a": 1}
    assert response.header("content-type") == "application/json"
    assert response.header("missing") is None
    assert Response.json_response({"b": 2}).json() == {"b": 2}


def test_non_json_body_is_a_permanent_transport_error() -> None:
    with pytest.raises(TransportError) as caught:
        Response(status=200, body=b"<html>").json()
    assert caught.value.retryable is False


def test_endpoints_must_be_http() -> None:
    for bad in ("ftp://x", "api.test/graphql", "https://"):
        with pytest.raises(TransportError, match="endpoint"):
            check_endpoint(bad)
    assert check_endpoint("https://api.test/graphql") == "https://api.test/graphql"


def test_stub_records_calls_and_replays_errors() -> None:
    stub = StubTransport([TransportTimeout("late")])
    with pytest.raises(TransportTimeout):
        stub.post("https://api.test/graphql", b'{"query":"{a}"}', {}, 5.0)
    assert stub.calls[0]["body"] == {"query": "{a}"}
    assert stub.remaining == 0
    stub.push(Response.json_response({}))
    assert stub.remaining == 1
    stub.close()
    assert stub.closed


def test_stub_without_script_refuses_to_invent_a_response() -> None:
    with pytest.raises(TransportError, match="no scripted response"):
        StubTransport().post("https://api.test/graphql", b"{}", {}, 1.0)


def read_request(conn: socket.socket) -> bytes:
    """Read one HTTP request completely: headers first, then Content-Length bytes."""
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = conn.recv(65536)
        if not chunk:
            return data
        data += chunk
    head, _, body = data.partition(b"\r\n\r\n")
    length = 0
    for line in head.split(b"\r\n"):
        if line.lower().startswith(b"content-length:"):
            length = int(line.split(b":", 1)[1])
    while len(body) < length:
        chunk = conn.recv(65536)
        if not chunk:
            break
        body += chunk
    return head + b"\r\n\r\n" + body


def test_real_http_round_trip_against_a_socket_server() -> None:
    body = json.dumps({"data": {"ok": True}}).encode()
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(1)
    port = server.getsockname()[1]
    seen: list[bytes] = []

    def serve() -> None:
        conn, _ = server.accept()
        seen.append(read_request(conn))
        conn.sendall(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
            + str(len(body)).encode()
            + b"\r\nConnection: close\r\n\r\n"
            + body
        )
        conn.close()
        server.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    response = UrllibTransport().post(
        f"http://127.0.0.1:{port}/graphql", b'{"query":"{a}"}', {}, 5.0
    )
    thread.join(5)
    assert response.status == 200
    assert response.json() == {"data": {"ok": True}}
    assert b'{"query":"{a}"' in seen[0]
    assert b"user-agent: graphql-dead-letter-queue" in seen[0].lower()


def test_real_http_4xx_is_returned_not_raised() -> None:
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(1)
    port = server.getsockname()[1]

    def serve() -> None:
        conn, _ = server.accept()
        read_request(conn)
        conn.sendall(
            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
        )
        conn.close()
        server.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    response = UrllibTransport().post(f"http://127.0.0.1:{port}/graphql", b"{}", {}, 5.0)
    thread.join(5)
    assert response.status == 503


def test_a_deadline_is_reported_as_a_timeout() -> None:
    silent = socket.socket()
    silent.bind(("127.0.0.1", 0))
    silent.listen(1)
    port = silent.getsockname()[1]
    with pytest.raises(TransportTimeout):
        UrllibTransport().post(f"http://127.0.0.1:{port}/graphql", b"{}", {}, 0.2)
    silent.close()


def test_connection_refused_is_retryable() -> None:
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    with pytest.raises(TransportError) as caught:
        UrllibTransport().post(f"http://127.0.0.1:{port}/graphql", b"{}", {}, 1.0)
    assert caught.value.retryable is True
