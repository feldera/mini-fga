"""Tests of tuple syntax, tuple files and store files."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from minifga.tuples import (
    TupleError,
    TupleKey,
    make_tuple,
    parse_individual_user,
    parse_object,
    parse_user,
    read_store_file,
    read_tuple_file,
    write_jsonl,
)

DATA = Path(__file__).parent / "data"
TUPLES = [
    TupleKey("user:anne", "viewer", "document:roadmap"),
    TupleKey("group:eng#member", "editor", "folder:product"),
]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("user:anne", ("user", "anne", None)),
        ("group:eng#member", ("group", "eng", "member")),
        ("user:anne@example.com", ("user", "anne@example.com", None)),
        ("service_account:ci-1", ("service_account", "ci-1", None)),
    ],
)
def test_parses_users(text: str, expected: tuple[str, str, str | None]) -> None:
    assert parse_user(text) == expected


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("anne", "expected type:id"),
        ("user:", "invalid id"),
        ("user:an ne", "invalid id"),
        ("user:*", "wildcards ('user:*') are not supported"),
        ("User:anne", "invalid type 'User'"),
        ("group:eng#Member", "invalid relation 'Member'"),
        ("group:eng#", "invalid relation ''"),
        ("group:a:b", "invalid id"),
    ],
)
def test_rejects_malformed_users(text: str, message: str) -> None:
    with pytest.raises(TupleError, match=re.escape(message)):
        parse_user(text)


def test_rejects_malformed_objects() -> None:
    assert parse_object("document:roadmap") == ("document", "roadmap")
    with pytest.raises(TupleError, match="invalid id"):
        parse_object("document:a#b")
    with pytest.raises(TupleError, match="expected type:id"):
        parse_object("document")


def test_queries_take_individual_users() -> None:
    assert parse_individual_user("user:anne") == ("user", "anne")
    with pytest.raises(TupleError, match="is a userset"):
        parse_individual_user("group:eng#member")


def test_makes_rows_of_the_tuples_table() -> None:
    assert TUPLES[1].row() == {
        "object_type": "folder",
        "object_id": "product",
        "relation": "editor",
        "subject_type": "group",
        "subject_id": "eng",
        "subject_relation": "member",
    }
    with pytest.raises(TupleError, match="invalid relation 'can view'"):
        make_tuple("user:anne", "can view", "document:roadmap")


_ids = st.text(st.characters(blacklist_characters=":#", blacklist_categories=["Z", "C"]), min_size=1, max_size=8)


@given(_ids, _ids, st.one_of(st.none(), st.sampled_from(["member", "owner"])))
def test_rows_round_trip(user_id: str, object_id: str, user_relation: str | None) -> None:
    user = f"user:{user_id}" + (f"#{user_relation}" if user_relation else "")
    key = TupleKey(user, "viewer", f"document:{object_id}")
    if user_id == "*":
        with pytest.raises(TupleError, match="wildcards"):
            key.row()
    else:
        assert TupleKey.from_row(key.row()) == key


def _write(path: Path, text: str) -> Path:
    path.write_text(text)
    return path


@pytest.mark.parametrize(
    ("name", "text"),
    [
        ("tuples.json", json.dumps([t.as_dict() for t in TUPLES])),
        (
            "tuples.yaml",
            "- user: user:anne\n  relation: viewer\n  object: document:roadmap\n"
            "- user: group:eng#member\n  relation: editor\n  object: folder:product\n",
        ),
        (
            "tuples.yml",
            "- {user: user:anne, relation: viewer, object: 'document:roadmap'}\n"
            "- {user: 'group:eng#member', relation: editor, object: 'folder:product'}\n",
        ),
        ("tuples.jsonl", "\n".join(json.dumps(t.as_dict()) for t in TUPLES) + "\n\n"),
        (
            "tuples.csv",
            "object_type,object_id,relation,user_type,user_id,user_relation\n"
            "document,roadmap,viewer,user,anne,\n"
            "\n"
            "folder,product,editor,group,eng,member\n",
        ),
        (
            "no_user_relation.csv",
            "user_type,user_id,relation,object_type,object_id\nuser,anne,viewer,document,roadmap\n",
        ),
    ],
)
def test_reads_tuple_files(tmp_path: Path, name: str, text: str) -> None:
    expected = TUPLES[:1] if name.startswith("no_") else TUPLES
    assert read_tuple_file(_write(tmp_path / name, text)) == expected


@pytest.mark.parametrize(
    ("name", "text", "message"),
    [
        ("t.txt", "", "unknown tuple file format '.txt'"),
        ("t.json", "{}", "expected a list of tuples"),
        ("t.json", "[", "t.json: Expecting value"),
        ("t.json", '[{"user": "user:anne", "relation": "viewer"}]', "tuple 1: missing or non-string object"),
        (
            "t.yaml",
            "- {user: 'user:anne', relation: viewer, object: 'doc:a', condition: {name: c}}",
            "tuple 1: conditions are not supported",
        ),
        ("t.jsonl", '{"user": "user:anne", "relation": "viewer", "object": "doc"}', "line 1: invalid object 'doc'"),
        ("t.csv", "user_type,user_id,relation,object_type\n", "missing column object_id"),
        ("t.csv", "user_type,user_id,relation,object_type,object_id,owner\n", "unknown column 'owner'"),
        ("t.csv", "user_type,user_id,relation,object_type,object_id\nuser,anne,viewer\n", "line 2: expected 5 values"),
        (
            "t.csv",
            "user_type,user_id,relation,object_type,object_id,condition_name\nuser,anne,viewer,doc,a,c\n",
            "line 2: conditions are not supported",
        ),
        ("t.csv", "user_type,user_id,relation,object_type,object_id\nuser,*,viewer,doc,a\n", "line 2: wildcards"),
    ],
)
def test_rejects_malformed_tuple_files(tmp_path: Path, name: str, text: str, message: str) -> None:
    with pytest.raises(TupleError, match=message):
        read_tuple_file(_write(tmp_path / name, text))


def test_writes_jsonl_that_reads_back(tmp_path: Path) -> None:
    path = tmp_path / "backup.jsonl"
    write_jsonl(TUPLES, path)
    assert read_tuple_file(path) == TUPLES


def test_reads_store_file_with_model_file_and_tests() -> None:
    store = read_store_file(DATA / "drive.fga.yaml")
    assert store.name == "drive"
    assert store.model == (DATA / "drive.fga").read_text()
    assert len(store.tuples) == 8
    first, second = store.tests
    assert (first.name, len(first.checks), first.skipped_count, first.tuples) == ("inherited-access", 6, 0, [])
    # `users: [user:beth, agent:summarizer]` checks each user.
    assert [c.user for c in first.checks[3:5]] == ["user:beth", "agent:summarizer"]
    assert second.tuples == [TupleKey("agent:summarizer", "blocked", "folder:product")]
    # `objects: [...]` checks each object.
    assert [c.object for c in second.checks] == ["document:roadmap", "document:budget"]


def test_reads_store_file_with_inline_model_and_tuple_files(tmp_path: Path) -> None:
    _write(tmp_path / "a.csv", "user_type,user_id,relation,object_type,object_id\nuser,anne,viewer,document,roadmap\n")
    _write(tmp_path / "b.jsonl", json.dumps(TUPLES[1].as_dict()))
    _write(tmp_path / "c.yaml", "- {user: 'user:beth', relation: viewer, object: 'document:roadmap'}\n")
    store = read_store_file(
        _write(
            tmp_path / "s.fga.yaml",
            "model: |\n  model\n    schema 1.1\n  type user\n"
            "tuple_file: a.csv\ntuple_files: [b.jsonl]\n"
            "tests:\n- name: t\n  tuple_file: c.yaml\n"
            "  list_users:\n  - object: 'document:roadmap'\n"
            "    assertions: {viewer: {users: []}, editor: {users: []}}\n"
            "  list_objects:\n  - {user: 'user:anne', type: document, assertions: {viewer: []}}\n",
        )
    )
    assert store.name == "s"
    assert store.model.startswith("model\n  schema 1.1")
    assert store.tuples == [TupleKey("user:anne", "viewer", "document:roadmap"), TUPLES[1]]
    assert store.tests[0].tuples == [TupleKey("user:beth", "viewer", "document:roadmap")]
    # mini-fga skips list-users and list-objects assertions, and counts them.
    assert store.tests[0].skipped_count == 3


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("name: s\n", "no model"),
        ("[]", "expected a mapping"),
        ("model: m\ntests:\n- check:\n  - {user: 'user:a', object: 'd:a', context: {x: 1}}\n", "conditions"),
        ("model: m\ntests:\n- check:\n  - {user: 'user:a', users: ['user:b'], object: 'd:a'}\n", "both 'user'"),
        ("model: m\ntests:\n- check:\n  - {object: 'd:a', assertions: {v: true}}\n", "expected 'user' or 'users'"),
        ("model: m\ntests:\n- check:\n  - {user: 'user:a', object: 'd:a', assertions: {v: 1}}\n", "true or false"),
    ],
)
def test_rejects_malformed_store_files(tmp_path: Path, text: str, message: str) -> None:
    with pytest.raises(TupleError, match=message):
        read_store_file(_write(tmp_path / "s.fga.yaml", text))
