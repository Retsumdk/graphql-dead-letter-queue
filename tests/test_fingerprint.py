"""Fingerprints: one row per bug, not one per occurrence."""

from __future__ import annotations

from gdlq.fingerprint import fingerprint, normalise_message, signature, token


def test_volatile_numbers_collapse() -> None:
    assert normalise_message("timed out after 30s") == normalise_message("timed out after 31s")
    assert "<n>" in normalise_message("timed out after 30s")


def test_identifiers_and_hosts_are_masked() -> None:
    message = 'failed for "acct_123" at 10.1.2.3:8080 id 4f2b8c9d1e0a3b4c5d6e7f8091a2b3c4'
    normalised = normalise_message(message)
    assert "<value>" in normalised
    assert "<host>" in normalised
    assert "<hex>" in normalised


def test_case_and_whitespace_do_not_matter() -> None:
    assert normalise_message("  Upstream\n TIMEOUT ") == "upstream timeout"


def test_signature_names_the_code_and_field() -> None:
    assert (
        signature("validation_error", "bad", ["input", "title"])
        == "VALIDATION_ERROR@input.title:bad"
    )


def test_fingerprint_is_order_independent_and_stable() -> None:
    a = fingerprint("Send", ["A@:one", "B@:two"])
    b = fingerprint("Send", ["B@:two", "A@:one", "A@:one"])
    assert a == b
    assert len(a) == 16


def test_different_operations_or_shapes_differ() -> None:
    assert fingerprint("Send", ["A@:one"]) != fingerprint("Fetch", ["A@:one"])
    assert fingerprint("Send", ["A@:one"]) != fingerprint("Send", ["A@:two"])
    assert fingerprint("Send", ["A@:one"]) != fingerprint("Send", ["B@:one"])


def test_empty_signatures_still_hash() -> None:
    assert fingerprint("Send", []) == fingerprint("Send", ["UNKNOWN@:"])


def test_tokens_are_unique() -> None:
    assert len({token() for _ in range(50)}) == 50
    assert len(token()) == 32
