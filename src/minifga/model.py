"""Syntax tree of an authorization model written in the supported OpenFGA subset.

A model is a list of types. Each type defines relations, and each relation is
defined by a rewrite: an expression that says which subjects hold the relation
on an object of that type.
"""

from __future__ import annotations

from dataclasses import dataclass


class ModelError(Exception):
    """An error in an authorization model, with the line where it was found."""

    def __init__(self, message: str, line: int | None = None) -> None:
        """Create an error.

        Args:
            message: what is wrong with the model.
            line: the 1-based line of the model the error refers to, if known.
        """
        super().__init__(message if line is None else f"line {line}: {message}")
        self.message = message
        self.line = line


@dataclass(frozen=True)
class TypeRestriction:
    """One entry of a direct assignment: a type (`user`) or a userset (`group#member`)."""

    type: str
    relation: str | None = None

    def __str__(self) -> str:
        return self.type if self.relation is None else f"{self.type}#{self.relation}"


@dataclass(frozen=True)
class Direct:
    """`[user, group#member]`: the subjects that tuples assign to the relation."""

    restrictions: tuple[TypeRestriction, ...]


@dataclass(frozen=True)
class Computed:
    """`owner`: the subjects of another relation of the same object."""

    relation: str


@dataclass(frozen=True)
class TupleToUserset:
    """`viewer from parent`: the subjects of `viewer` on every `parent` of the object."""

    relation: str
    tupleset: str


@dataclass(frozen=True)
class Union:
    """`a or b`: the subjects of any child."""

    children: tuple[Rewrite, ...]


@dataclass(frozen=True)
class Intersection:
    """`a and b`: the subjects of every child."""

    children: tuple[Rewrite, ...]


@dataclass(frozen=True)
class Exclusion:
    """`a but not b`: the subjects of `base` that are not subjects of `subtract`."""

    base: Rewrite
    subtract: Rewrite


Rewrite = Direct | Computed | TupleToUserset | Union | Intersection | Exclusion


@dataclass(frozen=True)
class Relation:
    """`define name: rewrite`."""

    name: str
    rewrite: Rewrite
    line: int


@dataclass(frozen=True)
class TypeDefinition:
    """`type name` with its relations, in the order the model defines them."""

    name: str
    relations: dict[str, Relation]
    line: int


@dataclass(frozen=True)
class Model:
    """The types of a model, in the order the model defines them."""

    types: dict[str, TypeDefinition]


def format_rewrite(rewrite: Rewrite) -> str:
    """Render a rewrite in OpenFGA syntax.

    Every child of `or`, `and` and `but not` that is itself one of these
    operators is put in parentheses, so parsing the result gives back the same
    tree.

    Args:
        rewrite: the rewrite to render.

    Returns:
        The rewrite as it would appear after `define name:` in a model.
    """

    def operand(child: Rewrite) -> str:
        text = format_rewrite(child)
        return f"({text})" if isinstance(child, Union | Intersection | Exclusion) else text

    match rewrite:
        case Direct(restrictions):
            return "[" + ", ".join(str(r) for r in restrictions) + "]"
        case Computed(relation):
            return relation
        case TupleToUserset(relation, tupleset):
            return f"{relation} from {tupleset}"
        case Union(children):
            return " or ".join(operand(c) for c in children)
        case Intersection(children):
            return " and ".join(operand(c) for c in children)
        case Exclusion(base, subtract):
            return f"{operand(base)} but not {operand(subtract)}"
    raise TypeError(f"not a rewrite: {rewrite!r}")
