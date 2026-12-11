"""Tests of the command line that need no Feldera: models, queries on an in-memory Redis, and argument errors."""

from __future__ import annotations

import json
from pathlib import Path

import fakeredis
import pytest

from minifga import compile_model
from minifga.cli import main
from minifga.index import permission_key
from minifga.storetest import AssertionResult, TestResult, format_results

DATA = Path(__file__).parent / "data"


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    status = main(list(argv))
    out, err = capsys.readouterr()
    return status, out, err


def test_validates_models(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    assert _run(capsys, "model", "validate", "--file", str(DATA / "drive.fga")) == (0, '{\n  "is_valid": true\n}\n', "")
    bad = tmp_path / "bad.fga"
    bad.write_text("model\n  schema 1.1\ntype user\n  relations\n    define viewer: [user:*]\n")
    status, out, _ = _run(capsys, "model", "validate", "--file", str(bad))
    assert status == 1
    assert json.loads(out) == {"is_valid": False, "error": "line 5: wildcards ('user:*') are not supported"}


def test_transforms_models_to_sql(capsys: pytest.CaptureFixture[str]) -> None:
    status, out, _ = _run(capsys, "model", "transform", "--file", str(DATA / "drive.fga"))
    assert (status, out) == (0, compile_model((DATA / "drive.fga").read_text()))


@pytest.fixture
def fake_redis(monkeypatch: pytest.MonkeyPatch) -> fakeredis.FakeRedis:
    server = fakeredis.FakeRedis(decode_responses=True)
    monkeypatch.setattr("minifga.index.redis.Redis.from_url", lambda url, **kwargs: server)
    for obj in ("document:roadmap", "document:budget"):
        server.set(permission_key("agent:summarizer", "viewer", obj), "{}")
    return server


def test_queries_print_fga_json(capsys: pytest.CaptureFixture[str], fake_redis: fakeredis.FakeRedis) -> None:
    status, out, _ = _run(capsys, "query", "check", "agent:summarizer", "viewer", "document:roadmap")
    assert (status, json.loads(out)) == (0, {"allowed": True})
    status, out, _ = _run(capsys, "query", "check", "agent:summarizer", "viewer", "document:roadmap", "document:x")
    assert json.loads(out) == {
        "results": [{"object": "document:roadmap", "allowed": True}, {"object": "document:x", "allowed": False}]
    }


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["query", "check", "group:eng#member", "viewer", "document:a"], "is a userset"),
        (["tuple", "write", "user:anne", "viewer", "document:a", "--file", "t.csv"], "either a tuple or --file"),
        (["tuple", "delete", "user:anne", "viewer"], "pass a tuple (user, relation and object) or --file"),
        (["tuple", "write", "user:anne", "viewer", "document"], "invalid object 'document'"),
        (["store", "delete"], "no store given"),
        (["model", "validate", "--file", "missing.fga"], "No such file"),
    ],
)
def test_reports_errors(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    fake_redis: fakeredis.FakeRedis,
    argv: list[str],
    message: str,
) -> None:
    monkeypatch.delenv("MINIFGA_STORE_ID", raising=False)
    status, out, err = _run(capsys, *argv)
    assert (status, out) == (1, "")
    assert err.startswith("Error: ") and message in err


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["store", "create", "--name", "s", "--model", "m.fga", "--kafka-topic", "t"], "go together"),
        (["tuple", "write", "--file", "t.csv", "--max-tuples-per-write", "0"], "must be at least 1"),
        (["model", "transform", "--file", "m.fga", "--output-format", "json"], "invalid choice"),
        (["query", "check", "user:anne", "viewer"], "the following arguments are required: object"),
    ],
)
def test_rejects_invalid_arguments(capsys: pytest.CaptureFixture[str], argv: list[str], message: str) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(argv)
    assert exit_info.value.code == 2
    assert message in capsys.readouterr().err


def test_formats_test_results_like_fga() -> None:
    passing = TestResult("a", checks=[AssertionResult("Check(x)", True, True)])
    failing = TestResult(
        "b",
        checks=[AssertionResult("Check(y)", False, True), AssertionResult("Check(z)", True, True)],
        skipped=2,
    )
    assert format_results([passing, failing]) == "\n".join(
        [
            "(PASSING) a: Checks (1/1 passing)",
            "(FAILING) b: Checks (1/2 passing)",
            "  FAILED Check(y): expected=False, got=True",
            "---",
            "# Test Summary #",
            "Tests 1/2 passing",
            "Checks 2/3 passing",
            "Skipped 2 assertions that mini-fga cannot run (list-objects, list-users, usersets as users)",
        ]
    )
