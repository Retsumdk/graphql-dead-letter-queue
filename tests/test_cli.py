"""The command line, driven the way a shell script drives it."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from gdlq.cli import EXIT_OK, EXIT_QUEUED, EXIT_USAGE, main

QUERY = "mutation Send($id: ID!) { send(id: $id) { ok } }"


def reply(status: int, body: dict[str, Any]) -> dict[str, Any]:
    return {"status": status, "body": body}


def test_version_and_help_exit_zero(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main(["--version"])
    assert raised.value.code == 0
    assert "gdlq" in capsys.readouterr().out


def test_no_command_is_a_usage_error(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main([])
    assert raised.value.code == 2


def test_a_queue_that_does_not_exist_yet_reads_as_empty(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(["--db", str(tmp_path / "queue.db"), "--json", "stats"])
    assert code == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["total"] == 0


def test_run_records_a_failure_and_exits_one(
    tmp_path: Path, graphql_server: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    graphql_server.script.append(reply(503, {"message": "upstream busy"}))
    code = main(
        [
            "--db",
            str(tmp_path / "queue.db"),
            "--endpoint",
            graphql_server.url,
            "--max-attempts",
            "2",
            "--json",
            "run",
            "--query",
            QUERY,
            "--var",
            "id=7",
            "--no-retry",
        ]
    )
    assert code == EXIT_QUEUED
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is False
    assert payload["entry"]["status"] == "pending"
    assert payload["entry"]["attempts"] == 1


def test_run_that_succeeds_exits_zero(
    tmp_path: Path, graphql_server: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    graphql_server.script.append(reply(200, {"data": {"send": {"ok": True}}}))
    code = main(
        [
            "--db",
            str(tmp_path / "queue.db"),
            "--endpoint",
            graphql_server.url,
            "--json",
            "run",
            "--query",
            QUERY,
        ]
    )
    assert code == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["data"] == {"send": {"ok": True}}


def test_drain_retries_a_parked_operation_until_it_lands(
    tmp_path: Path, graphql_server: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    db = str(tmp_path / "queue.db")
    graphql_server.script.append(reply(503, {"message": "upstream busy"}))
    main(
        [
            "--db",
            db,
            "--endpoint",
            graphql_server.url,
            "--json",
            "--base-delay",
            "0",
            "run",
            "--query",
            QUERY,
            "--no-retry",
        ]
    )
    capsys.readouterr()

    graphql_server.script.append(reply(200, {"data": {"send": {"ok": True}}}))
    code = main(
        ["--db", db, "--endpoint", graphql_server.url, "--json", "--base-delay", "0", "drain"]
    )
    assert code == EXIT_OK
    report = json.loads(capsys.readouterr().out)
    assert report["claimed"] == 1
    assert report["resolved"] == 1

    code = main(["--db", db, "--json", "list", "--status", "resolved"])
    assert code == EXIT_OK
    entries = json.loads(capsys.readouterr().out)["entries"]
    assert [entry["status"] for entry in entries] == ["resolved"]


def test_show_prints_the_attempt_history(
    tmp_path: Path, graphql_server: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    db = str(tmp_path / "queue.db")
    graphql_server.script.append(reply(503, {"message": "upstream busy"}))
    main(
        [
            "--db",
            db,
            "--endpoint",
            graphql_server.url,
            "--json",
            "--base-delay",
            "0",
            "run",
            "--query",
            QUERY,
            "--no-retry",
        ]
    )
    capsys.readouterr()

    code = main(["--db", db, "--json", "show", "1"])
    assert code == EXIT_OK
    shown = json.loads(capsys.readouterr().out)
    assert shown["id"] == 1
    assert len(shown["attemptsLog"]) == 1
    assert shown["attemptsLog"][0]["kind"] == "http"


def test_purge_without_a_selector_refuses(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(["--db", str(tmp_path / "queue.db"), "purge"])
    assert code == EXIT_USAGE
    assert "refus" in capsys.readouterr().err.lower()


def test_config_reports_the_effective_policy(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["--endpoint", "https://example.test/graphql", "--json", "config"])
    assert code == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["endpoint"] == "https://example.test/graphql"
    assert payload["policy"]["maxAttempts"] >= 1


def test_demo_command_passes_and_prints_a_transcript(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["demo"])
    assert code == EXIT_OK
    assert "RESULT: PASS" in capsys.readouterr().out
