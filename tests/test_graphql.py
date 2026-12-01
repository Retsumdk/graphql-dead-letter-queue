"""GraphQL request building, error normalisation and one round trip."""

from __future__ import annotations

import json

import pytest

from gdlq.errors import InvalidOperation, TransportError, TransportTimeout
from gdlq.graphql import CallResult, GraphQLErrorInfo, Operation, execute, probe
from gdlq.retry import RetryPolicy
from gdlq.transport import Response, StubTransport

URL = "https://api.test/graphql"


def test_operation_infers_its_name_and_digest() -> None:
    named = Operation(query="query GetUser($id: ID!) { user(id: $id) { id } }")
    anonymous = Operation(query="{ viewer { id } }")
    assert named.name == "GetUser"
    assert anonymous.name == "viewer"
    assert named.digest != anonymous.digest
    assert named.as_dict()["type"] == "query"


def test_operation_rejects_unusable_documents() -> None:
    with pytest.raises(InvalidOperation, match="empty"):
        Operation(query="  ")
    with pytest.raises(InvalidOperation, match="selection set"):
        Operation(query="query Broken")
    with pytest.raises(InvalidOperation, match="operation type"):
        Operation(query="{ a }", operation_type="subscribe")


def test_payload_carries_variables_and_operation_name() -> None:
    operation = Operation(
        query="mutation Send($id: ID!) { send(id: $id) { ok } }", variables={"id": 7}
    )
    payload = json.loads(operation.body)
    assert payload == {
        "query": operation.query,
        "variables": {"id": 7},
        "operationName": "Send",
    }


def test_successful_round_trip() -> None:
    transport = StubTransport([Response.json_response({"data": {"viewer": {"id": "1"}}})])
    result = execute(transport, URL, Operation(query="{ viewer { id } }"))
    assert result.ok
    assert result.data == {"viewer": {"id": "1"}}
    assert result.errors == ()
    assert transport.calls[0]["body"]["query"] == "{ viewer { id } }"
    assert transport.calls[0]["headers"]["accept"] == "application/json"


def test_graphql_errors_are_normalised_and_classified() -> None:
    transport = StubTransport(
        [
            Response.json_response(
                {
                    "data": None,
                    "errors": [
                        {
                            "message": "upstream timed out",
                            "path": ["user", "profile"],
                            "extensions": {"code": "TIMEOUT"},
                        },
                        {"message": "no code here"},
                    ],
                }
            )
        ]
    )
    result = execute(transport, URL, Operation(query="{ user { profile { id } } }"))
    assert not result.ok
    assert not result.retryable, "a mixed response is not worth repeating"
    assert [error.code for error in result.errors] == ["TIMEOUT", "GRAPHQL_ERROR"]
    assert result.errors[0].path == ("user", "profile")
    assert result.errors[0].retryable is True
    assert result.errors[1].retryable is False


def test_retryable_response_when_every_error_is_transient() -> None:
    transport = StubTransport(
        [
            Response.json_response(
                {"errors": [{"message": "try later", "extensions": {"code": "UNAVAILABLE"}}]}
            )
        ]
    )
    result = execute(transport, URL, Operation(query="{ a }"))
    assert result.retryable
    assert result.codes == ("UNAVAILABLE",)


def test_http_error_without_graphql_errors_is_mapped() -> None:
    transport = StubTransport([Response(status=503, body=b'{"message":"down"}')])
    result = execute(transport, URL, Operation(query="{ a }"))
    assert result.status == 503
    assert result.codes == ("SERVICE_UNAVAILABLE",)
    assert result.retryable


def test_http_400_is_not_retryable() -> None:
    transport = StubTransport([Response(status=400, body=b"{}")])
    result = execute(transport, URL, Operation(query="{ a }"))
    assert result.codes == ("BAD_REQUEST",)
    assert not result.retryable


def test_malformed_body_is_reported_not_raised() -> None:
    transport = StubTransport([Response(status=200, body=b"<html>nope</html>")])
    result = execute(transport, URL, Operation(query="{ a }"))
    assert result.status == 200
    assert result.codes == ("HTTP_200",)
    assert not result.ok


def test_non_object_json_is_malformed() -> None:
    transport = StubTransport([Response.json_response([1, 2, 3])])
    result = execute(transport, URL, Operation(query="{ a }"))
    assert result.errors[0].code == "MALFORMED_RESPONSE"
    assert result.retryable


def test_retry_after_header_is_surfaced() -> None:
    transport = StubTransport(
        [
            Response(
                status=429,
                body=b'{"message":"slow down"}',
                headers={"Retry-After": "4.5"},
            )
        ]
    )
    result = execute(transport, URL, Operation(query="{ a }"))
    assert result.retry_after == 4.5
    assert result.codes == ("RATE_LIMITED",)


def test_transport_failure_propagates() -> None:
    transport = StubTransport([TransportTimeout("no response within 1s")])
    with pytest.raises(TransportError):
        execute(transport, URL, Operation(query="{ a }"))


def test_error_rendering_and_dict() -> None:
    error = GraphQLErrorInfo(code="BAD", message="nope", path=("a", "b"))
    assert str(error) == "BAD: nope (at a.b)"
    assert error.as_dict() == {
        "code": "BAD",
        "message": "nope",
        "path": ["a", "b"],
        "retryable": False,
    }


def test_policy_is_honoured_for_extension_retryable_flag() -> None:
    transport = StubTransport(
        [
            Response.json_response(
                {
                    "errors": [
                        {"message": "x", "extensions": {"code": "SOMETHING", "retryable": True}}
                    ]
                }
            )
        ]
    )
    result = execute(transport, URL, Operation(query="{ a }"), policy=RetryPolicy())
    assert result.errors[0].retryable is True


def test_probe_uses_a_typename_query() -> None:
    transport = StubTransport([Response.json_response({"data": {"__typename": "Query"}})])
    result = probe(transport, URL)
    assert result.ok
    assert "__typename" in transport.calls[0]["body"]["query"]


def test_codes_and_message_are_deduplicated() -> None:
    result = CallResult(
        status=200,
        errors=(
            GraphQLErrorInfo(code="A", message="first"),
            GraphQLErrorInfo(code="A", message="second"),
        ),
    )
    assert result.codes == ("A",)
    assert result.message == "A: first; A: second"
