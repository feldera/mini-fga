"""Tests of the lookups in the Redis permissions index, on an in-memory Redis."""

from __future__ import annotations

import json

import fakeredis
import pytest

from minifga.index import Index, permission_key
from minifga.tuples import TupleError


@pytest.fixture
def index() -> Index:
    index = Index("redis://localhost:6379/0")
    index.redis = fakeredis.FakeRedis(decode_responses=True)
    # As the pipeline writes them: the row as JSON, under the key column.
    key = permission_key("user:anne", "viewer", "document:roadmap")
    index.redis.set(key, json.dumps({"tuple_key": key}))
    return index


def test_keys_use_openfga_notation() -> None:
    assert permission_key("user:anne", "viewer", "document:roadmap") == "document:roadmap#viewer@user:anne"


def test_checks_several_objects_in_order(index: Index) -> None:
    objects = ["document:budget", "document:roadmap", "folder:roadmap"]
    assert index.check("user:anne", "viewer", objects) == [False, True, False]
    assert index.check("user:anne", "editor", ["document:roadmap"]) == [False]
    assert index.check("user:beth", "viewer", ["document:roadmap"]) == [False]


@pytest.mark.parametrize(
    ("call", "message"),
    [
        (lambda i: i.check("group:eng#member", "viewer", ["document:a"]), "is a userset"),
        (lambda i: i.check("user:anne", "can view", ["document:a"]), "invalid relation"),
        (lambda i: i.check("user:anne", "viewer", ["document"]), "invalid object"),
        (lambda i: i.check("user:*", "viewer", ["document:a"]), "wildcards"),
    ],
)
def test_rejects_malformed_queries(index: Index, call, message: str) -> None:
    with pytest.raises(TupleError, match=message):
        call(index)


def test_clear_empties_the_database(index: Index) -> None:
    index.clear()
    assert index.redis.dbsize() == 0
