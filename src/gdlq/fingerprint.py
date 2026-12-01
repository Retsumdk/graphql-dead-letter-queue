"""Failure fingerprints: the same bug reported a thousand times is one row.

A dead letter queue that stores every failure verbatim is a log file. A queue that
groups equivalent failures is an inbox. A fingerprint is the operation name plus the
*shape* of its failure -- codes and field paths, with the volatile parts of the message
normalised away -- so "timed out after 30s" and "timed out after 31s" collapse while a
validation error on a different field does not.
"""

from __future__ import annotations

import hashlib
import json
import re
import secrets
from collections.abc import Iterable, Sequence

_IP = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b")
_UUID = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
_HEX = re.compile(r"\b[0-9a-fA-F]{16,}\b")
_QUOTED = re.compile(r"'[^']*'|\"[^\"]*\"")
_NUMBER = re.compile(r"\b\d+(?:\.\d+)?")
_SPACE = re.compile(r"\s+")


def normalise_message(message: str) -> str:
    """Remove the parts of a message that change between identical failures."""
    text = _UUID.sub("<uuid>", message)
    text = _IP.sub("<host>", text)
    text = _HEX.sub("<hex>", text)
    text = _QUOTED.sub("<value>", text)
    text = _NUMBER.sub("<n>", text)
    return _SPACE.sub(" ", text.replace("\n", " ")).strip().lower()


def signature(code: str, message: str, path: Sequence[object] = ()) -> str:
    """One failure, reduced to ``CODE@field.path:normalised message``."""
    where = ".".join(str(part) for part in path)
    return f"{code.upper()}@{where}:{normalise_message(message)}"


def fingerprint(operation: str, signatures: Iterable[str]) -> str:
    """Stable 16-hex-character id for a failure shape.

    Sorted and de-duplicated, so the order the server listed its errors in cannot
    split one bug into two rows.
    """
    ordered = sorted(set(signatures)) or ["UNKNOWN@:"]
    payload = json.dumps([operation or "anonymous", ordered], separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def token() -> str:
    """A random lease token; never derived from the entry id alone."""
    return secrets.token_hex(16)
