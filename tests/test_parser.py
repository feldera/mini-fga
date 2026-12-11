"""Tests of the model parser."""

from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

from minifga.model import (
    Computed,
    Direct,
    Exclusion,
    Intersection,
    ModelError,
    Relation,
    TupleToUserset,
    TypeDefinition,
    TypeRestriction,
    Union,
    format_rewrite,
)
from minifga.parser import parse_model

HEADER = "model\n  schema 1.1\n"


def test_parses_every_construct() -> None:
    model = parse_model(
        HEADER
        + """
type user

type folder
  relations
    define parent: [folder]
    define viewer: [user, group#member] or viewer from parent
    define can_read: (viewer and owner) but not (blocked or banned)
"""
    )
    assert list(model.types) == ["user", "folder"]
    assert model.types["user"] == TypeDefinition("user", {}, 4)
    folder = model.types["folder"]
    assert folder.relations["parent"] == Relation("parent", Direct((TypeRestriction("folder"),)), 8)
    assert folder.relations["viewer"].rewrite == Union(
        (
            Direct((TypeRestriction("user"), TypeRestriction("group", "member"))),
            TupleToUserset("viewer", "parent"),
        )
    )
    assert folder.relations["can_read"].rewrite == Exclusion(
        Intersection((Computed("viewer"), Computed("owner"))),
        Union((Computed("blocked"), Computed("banned"))),
    )


def test_ignores_comments_and_line_breaks() -> None:
    compact = parse_model(HEADER + "type user\ntype doc\n  relations\n    define viewer: [user, doc#viewer]\n")
    spread = parse_model(
        """# A model.
model
  schema 1.1
type user  # people
type doc
  relations
    # Who can view.
    define viewer: [
      user,
      doc#viewer
    ]
"""
    )
    assert [r.rewrite for r in spread.types["doc"].relations.values()] == [
        r.rewrite for r in compact.types["doc"].relations.values()
    ]


@pytest.mark.parametrize(
    ("text", "message", "line"),
    [
        ("module drive\n", "modules are not supported", 1),
        (HEADER + "extend type doc\n", "modules are not supported", 3),
        ("model\n  schema 1.2\n", "unsupported schema version '1.2'", 2),
        (HEADER + "type doc\n  relations\n    define viewer: [user:*]\n", "wildcards ('user:*')", 5),
        (HEADER + "type doc\n  relations\n    define viewer: [user with x]\n", "conditions", 5),
        (HEADER + "type user\ncondition x(a: int) {\n  a < 1\n}\n", "conditions", 4),
        (HEADER + "type doc\n  relations\n    define v: a or b and c\n", "use parentheses", 5),
        (HEADER + "type doc\n  relations\n    define v: a but not b but not c\n", "use parentheses", 5),
        (HEADER + "type doc\n  relations\n    define v: (a or b\n", "expected ')'", 6),
        (HEADER + "type doc\n  relations\n    define v: a b\n", "expected 'type' or 'define', found 'b'", 5),
        (HEADER + "type doc\n  relations\n    define v:\n", "expected a relation name, '[' or '('", 6),
        (HEADER + "type doc\n  relations\n", "expected 'define'", 5),
        (HEADER + "type Doc\n", "invalid name 'Doc'", 3),
        (HEADER + "type can-view\n", "invalid name 'can-view'", 3),
        (HEADER + "type a__b\n", "invalid name 'a__b'", 3),
        (HEADER + "type from\n", "expected a type name, found 'from'", 3),
        (HEADER + "type doc\ntype doc\n", "type 'doc' is defined twice", 4),
        (
            HEADER + "type doc\n  relations\n    define v: [doc]\n    define v: [doc]\n",
            "relation 'v' of type 'doc' is defined twice",
            6,
        ),
        (HEADER + "type doc\n  relations\n    define v: [doc] + x\n", "found '+'", 5),
    ],
)
def test_rejects_invalid_models(text: str, message: str, line: int) -> None:
    with pytest.raises(ModelError) as error:
        parse_model(text)
    assert message in error.value.message
    assert error.value.line == line


_names = st.sampled_from(["a", "viewer", "can_read", "x1"])
_leaves = (
    st.builds(
        Direct,
        st.lists(st.builds(TypeRestriction, _names, st.none() | _names), min_size=1, max_size=3).map(tuple),
    )
    | st.builds(Computed, _names)
    | st.builds(TupleToUserset, _names, _names)
)
_rewrites = st.recursive(
    _leaves,
    lambda children: (
        st.builds(Union, st.lists(children, min_size=2, max_size=3).map(tuple))
        | st.builds(Intersection, st.lists(children, min_size=2, max_size=3).map(tuple))
        | st.builds(Exclusion, children, children)
    ),
    max_leaves=12,
)


@given(_rewrites)
def test_parse_inverts_format(rewrite) -> None:
    model = parse_model(f"{HEADER}type doc\n  relations\n    define v: {format_rewrite(rewrite)}\n")
    assert model.types["doc"].relations["v"].rewrite == rewrite
