"""Semantic checks on a model and the order in which its relations are computed.

A relation depends on the relations its rewrite reads. Relations that depend
on each other, directly or through other relations, form a strongly connected
component of the dependency graph and must be computed together, as mutually
recursive views.
"""

from __future__ import annotations

from dataclasses import dataclass

from minifga.model import (
    Computed,
    Direct,
    Exclusion,
    Intersection,
    Model,
    ModelError,
    Rewrite,
    TupleToUserset,
    TypeDefinition,
    TypeRestriction,
    Union,
    format_rewrite,
)

RelationId = tuple[str, str]
"""A relation, as (type name, relation name)."""


@dataclass(frozen=True)
class Component:
    """Relations computed together: one relation, or relations that depend on each other."""

    relations: tuple[RelationId, ...]
    recursive: bool


def analyze(model: Model) -> list[Component]:
    """Check a model and order its relations for computation.

    The checks reject references to undefined types and relations, a
    `x from y` whose `y` is not a direct assignment of plain types (OpenFGA's
    own rule), and recursion through `but not`, which has no well-defined
    result.

    Args:
        model: the model to check.

    Returns:
        The model's relations, grouped into strongly connected components of
        the dependency graph. Each component comes after every component it
        depends on.

    Raises:
        ModelError: the model fails a check.
    """
    if not any(type_def.relations for type_def in model.types.values()):
        raise ModelError("the model defines no relations")
    graph = {
        (type_def.name, relation.name): _dependencies(model, type_def, relation.rewrite, relation.line)
        for type_def in model.types.values()
        for relation in type_def.relations.values()
    }
    components = _strongly_connected_components(graph)
    _check_exclusions(model, components)
    return components


def _dependencies(model: Model, type_def: TypeDefinition, rewrite: Rewrite, line: int) -> list[RelationId]:
    """Check the references in a rewrite and list the relations it reads.

    Args:
        model: the model the rewrite belongs to.
        type_def: the type whose relation the rewrite defines.
        rewrite: the rewrite.
        line: the line of the relation's definition, for error messages.

    Returns:
        The relations the rewrite reads, without duplicates, in the order it
        reads them.

    Raises:
        ModelError: the rewrite refers to an undefined type or relation, or
            breaks the rule for `x from y`.
    """
    match rewrite:
        case Direct(restrictions):
            for restriction in restrictions:
                _check_restriction(model, restriction, line)
            found = [(r.type, r.relation) for r in restrictions if r.relation is not None]
        case Computed(relation):
            _check_relation(type_def, relation, line)
            found = [(type_def.name, relation)]
        case TupleToUserset(relation, tupleset):
            found = [(type_def.name, tupleset)]
            found += [(t, relation) for t in tupleset_targets(model, type_def, rewrite, line)]
        case Union(children) | Intersection(children):
            found = [d for child in children for d in _dependencies(model, type_def, child, line)]
        case Exclusion(base, subtract):
            found = _dependencies(model, type_def, base, line) + _dependencies(model, type_def, subtract, line)
    return list(dict.fromkeys(found))


def _check_restriction(model: Model, restriction: TypeRestriction, line: int) -> None:
    if restriction.type not in model.types:
        raise ModelError(f"unknown type '{restriction.type}'", line)
    if restriction.relation is not None:
        _check_relation(model.types[restriction.type], restriction.relation, line)


def _check_relation(type_def: TypeDefinition, relation: str, line: int) -> None:
    if relation not in type_def.relations:
        raise ModelError(f"type '{type_def.name}' has no relation '{relation}'", line)


def tupleset_targets(model: Model, type_def: TypeDefinition, rewrite: TupleToUserset, line: int) -> list[str]:
    """List the types whose relation `rewrite.relation` a `x from y` reads.

    Args:
        model: the model the rewrite belongs to.
        type_def: the type whose relation the rewrite defines.
        rewrite: the `x from y` rewrite.
        line: the line of the relation's definition, for error messages.

    Returns:
        The types that `y` may relate an object to and that define `x`.

    Raises:
        ModelError: `y` is undefined or is not a direct assignment of plain
            types, or no type it allows defines `x`.
    """
    _check_relation(type_def, rewrite.tupleset, line)
    tupleset = type_def.relations[rewrite.tupleset]
    restrictions = tupleset.rewrite.restrictions if isinstance(tupleset.rewrite, Direct) else ()
    if not restrictions or any(r.relation is not None for r in restrictions):
        raise ModelError(
            f"'{rewrite.tupleset}' in '{format_rewrite(rewrite)}' must be a direct "
            f"assignment of types, such as '[folder]', not '{format_rewrite(tupleset.rewrite)}'",
            line,
        )
    for restriction in restrictions:
        _check_restriction(model, restriction, tupleset.line)
    targets = [r.type for r in restrictions if rewrite.relation in model.types[r.type].relations]
    if not targets:
        raise ModelError(
            f"no type in '{rewrite.tupleset}: {format_rewrite(tupleset.rewrite)}' has a relation '{rewrite.relation}'",
            line,
        )
    return targets


def _strongly_connected_components(graph: dict[RelationId, list[RelationId]]) -> list[Component]:
    """Find the strongly connected components of a dependency graph (Tarjan's algorithm).

    Args:
        graph: the relations each relation depends on.

    Returns:
        The components, each after every component it depends on, with their
        relations in the graph's order.
    """
    position = {node: i for i, node in enumerate(graph)}
    index: dict[RelationId, int] = {}
    low: dict[RelationId, int] = {}
    stack: list[RelationId] = []
    on_stack: set[RelationId] = set()
    components: list[Component] = []

    def visit(node: RelationId) -> None:
        index[node] = low[node] = len(index)
        stack.append(node)
        on_stack.add(node)
        for successor in graph[node]:
            if successor not in index:
                visit(successor)
                low[node] = min(low[node], low[successor])
            elif successor in on_stack:
                low[node] = min(low[node], index[successor])
        if low[node] == index[node]:
            members = []
            while not members or members[-1] != node:
                members.append(stack.pop())
                on_stack.discard(members[-1])
            members.sort(key=position.__getitem__)
            recursive = len(members) > 1 or node in graph[node]
            components.append(Component(tuple(members), recursive))

    for node in graph:
        if node not in index:
            visit(node)
    return components


def _check_exclusions(model: Model, components: list[Component]) -> None:
    """Reject a relation that depends on itself through the right side of `but not`.

    Args:
        model: the model, already checked for undefined references.
        components: the strongly connected components of its dependency graph.

    Raises:
        ModelError: such a relation exists.
    """
    component_of = {r: i for i, c in enumerate(components) for r in c.relations}

    def check(type_def: TypeDefinition, name: str, rewrite: Rewrite, line: int) -> None:
        match rewrite:
            case Union(children) | Intersection(children):
                for child in children:
                    check(type_def, name, child, line)
            case Exclusion(base, subtract):
                check(type_def, name, base, line)
                check(type_def, name, subtract, line)
                own = component_of[(type_def.name, name)]
                if any(component_of[d] == own for d in _dependencies(model, type_def, subtract, line)):
                    raise ModelError(
                        f"'{type_def.name}#{name}' depends on itself through the right "
                        f"side of '{format_rewrite(rewrite)}'",
                        line,
                    )

    for type_def in model.types.values():
        for relation in type_def.relations.values():
            check(type_def, relation.name, relation.rewrite, relation.line)
