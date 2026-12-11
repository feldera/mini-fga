"""Tests of the model checks and the SQL generator."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from minifga import KafkaTopic, ModelError, compile_model
from minifga.analysis import analyze
from minifga.parser import parse_model

DATA = Path(__file__).parent / "data"
HEADER = "model\n  schema 1.1\ntype user\ntype group\n  relations\n    define member: [user]\n"


def test_generates_expected_sql() -> None:
    """Compare with tests/data/drive.sql; regenerate it after a deliberate change with
    `uv run python -c "from minifga import compile_model as c; print(c(open('tests/data/drive.fga').read(),
    'redis://localhost:6379/0'), end='')" > tests/data/drive.sql`."""
    sql = compile_model((DATA / "drive.fga").read_text(), redis_url="redis://localhost:6379/0")
    assert sql == (DATA / "drive.sql").read_text()


def test_groups_mutually_recursive_relations() -> None:
    components = analyze(parse_model((DATA / "projects.fga").read_text()))
    recursive = {c.relations for c in components if c.recursive}
    assert (("org", "member"), ("team", "member")) in recursive
    assert (("project", "viewer"),) in recursive
    assert (("project", "reader"),) not in recursive
    position = {r: i for i, c in enumerate(components) for r in c.relations}
    assert position[("project", "blocked")] < position[("project", "viewer")]
    assert position[("org", "member")] < position[("project", "member")]


def test_quotes_redis_url() -> None:
    sql = compile_model(HEADER, redis_url="redis://user:it's@localhost/0")
    assert sql.count('"connection_string": "redis://user:it\'\'s@localhost/0"') == 1
    assert "WITH ('connectors'" not in compile_model(HEADER)


def test_sends_relationship_changes_to_kafka() -> None:
    sql = compile_model(HEADER, kafka=KafkaTopic("broker-1:9092,broker-2:9092", "changes"))
    view = sql[sql.index("CREATE VIEW relationships") : sql.index("-- The permissions index")]
    connectors = json.loads(view[view.index("'[") + 1 : view.index("]'") + 1])
    assert connectors == [
        {
            "name": "kafka",
            "transport": {
                "name": "kafka_output",
                "config": {"bootstrap.servers": "broker-1:9092,broker-2:9092", "topic": "changes"},
            },
            "format": {"name": "json", "config": {"update_format": "insert_delete", "buffer_size_records": 1}},
        }
    ]
    assert "kafka" not in compile_model(HEADER)


@pytest.mark.parametrize(
    ("relations", "message", "line"),
    [
        ("define viewer: [person]", "unknown type 'person'", 9),
        ("define viewer: [group#owner]", "type 'group' has no relation 'owner'", 9),
        ("define viewer: editor", "type 'doc' has no relation 'editor'", 9),
        ("define viewer: viewer from parent", "type 'doc' has no relation 'parent'", 9),
        (
            "define parent: [group#member]\n    define viewer: member from parent",
            "'parent' in 'member from parent' must be a direct assignment of types",
            10,
        ),
        (
            "define owner: [group]\n    define parent: owner\n    define viewer: member from parent",
            "must be a direct assignment of types, such as '[folder]', not 'owner'",
            11,
        ),
        (
            "define parent: [user]\n    define viewer: member from parent",
            "no type in 'parent: [user]' has a relation 'member'",
            10,
        ),
        ("define viewer: [user] but not viewer", "'doc#viewer' depends on itself", 9),
        (
            "define parent: [doc]\n    define viewer: [user] but not viewer from parent",
            "depends on itself",
            10,
        ),
        (
            "define viewer: [user] but not (editor or owner)\n    define editor: [user]\n    define owner: viewer",
            "'doc#viewer' depends on itself through the right side of '[user] but not (editor or owner)'",
            9,
        ),
    ],
)
def test_rejects_invalid_models(relations: str, message: str, line: int) -> None:
    with pytest.raises(ModelError) as error:
        compile_model(f"{HEADER}type doc\n  relations\n    {relations}\n")
    assert message in error.value.message
    assert error.value.line == line


def test_rejects_model_without_relations() -> None:
    with pytest.raises(ModelError, match="the model defines no relations"):
        compile_model("model\n  schema 1.1\ntype user\n")
