"""Reference evaluator of authorization checks, the oracle of the Feldera tests.

It answers one check at a time by searching the tuple graph from the object,
as an OpenFGA server does, rather than computing whole relations as the
generated SQL does. A search that reaches a (object, relation) pair it is
already inside of fails, so cycles in the tuple graph end the search.
"""

from __future__ import annotations

import random
from collections import defaultdict
from collections.abc import Iterable, Iterator

from minifga.model import (
    Computed,
    Direct,
    Exclusion,
    Intersection,
    Model,
    Rewrite,
    TupleToUserset,
    TypeRestriction,
    Union,
)

Object = tuple[str, str]
"""An object or a subject, as (type, id)."""

Tuple = tuple[str, str, str, str, str, str]
"""A relationship tuple, as the row (object_type, object_id, relation,
subject_type, subject_id, subject_relation) of the `tuples` table."""


class Reference:
    """Checks whether relations hold, given a model and a set of tuples."""

    def __init__(self, model: Model, tuples: Iterable[Tuple]) -> None:
        self.model = model
        self.assigned: dict[tuple[str, str, str], list[tuple[str, str, str]]] = defaultdict(list)
        for object_type, object_id, relation, subject_type, subject_id, subject_relation in tuples:
            self.assigned[(object_type, object_id, relation)].append((subject_type, subject_id, subject_relation))
        self.proven: set[tuple[Object, str, Object]] = set()

    def check(self, obj: Object, relation: str, subject: Object) -> bool:
        """Report whether `subject` has `relation` with `obj`."""
        return self._check(obj, relation, subject, frozenset())

    def _check(self, obj: Object, relation: str, subject: Object, path: frozenset[tuple[Object, str]]) -> bool:
        # A relation proven to hold stays proven whatever the path; one that
        # failed may hold when reached by another path, so failures are not kept.
        if (obj, relation, subject) in self.proven:
            return True
        if (obj, relation) in path:
            return False
        rewrite = self.model.types[obj[0]].relations[relation].rewrite
        holds = self._eval(obj, relation, rewrite, subject, path | {(obj, relation)})
        if holds:
            self.proven.add((obj, relation, subject))
        return holds

    def _eval(
        self,
        obj: Object,
        relation: str,
        rewrite: Rewrite,
        subject: Object,
        path: frozenset[tuple[Object, str]],
    ) -> bool:
        match rewrite:
            case Direct(restrictions):
                for subject_type, subject_id, subject_relation in self.assigned[(*obj, relation)]:
                    if subject_relation == "":
                        if TypeRestriction(subject_type) in restrictions and (subject_type, subject_id) == subject:
                            return True
                    elif TypeRestriction(subject_type, subject_relation) in restrictions and self._check(
                        (subject_type, subject_id), subject_relation, subject, path
                    ):
                        return True
                return False
            case Computed(other):
                return self._check(obj, other, subject, path)
            case TupleToUserset(other, tupleset):
                allowed = self.model.types[obj[0]].relations[tupleset].rewrite.restrictions
                for subject_type, subject_id, subject_relation in self.assigned[(*obj, tupleset)]:
                    if (
                        subject_relation == ""
                        and TypeRestriction(subject_type) in allowed
                        and other in self.model.types[subject_type].relations
                        and self._check((subject_type, subject_id), other, subject, path)
                    ):
                        return True
                return False
            case Union(children):
                return any(self._eval(obj, relation, c, subject, path) for c in children)
            case Intersection(children):
                return all(self._eval(obj, relation, c, subject, path) for c in children)
            case Exclusion(base, subtract):
                return self._eval(obj, relation, base, subject, path) and not self._eval(
                    obj, relation, subtract, subject, path
                )
        raise TypeError(f"not a rewrite: {rewrite!r}")


def tuple_key(obj: Object, relation: str, subject: Object) -> str:
    """Write a relation in OpenFGA's notation, as the permissions index keys it."""
    return f"{obj[0]}:{obj[1]}#{relation}@{subject[0]}:{subject[1]}"


def expected_permissions(model: Model, tuples: Iterable[Tuple], ids: list[str]) -> set[str]:
    """List every relation that holds among the objects of a small universe.

    Args:
        model: the model.
        tuples: the relationship tuples.
        ids: the object ids of every type; the universe holds one object of each
            type for each id, and every tuple refers to objects in it.

    Returns:
        The keys of all relations that hold, as `permissions.tuple_key` writes them.
    """
    reference = Reference(model, tuples)
    objects = [(t, i) for t in model.types for i in ids]
    return {
        tuple_key(obj, relation, subject)
        for obj in objects
        for relation in model.types[obj[0]].relations
        for subject in objects
        if reference.check(obj, relation, subject)
    }


def _directs(rewrite: Rewrite) -> Iterator[Direct]:
    match rewrite:
        case Direct():
            yield rewrite
        case Union(children) | Intersection(children):
            for child in children:
                yield from _directs(child)
        case Exclusion(base, subtract):
            yield from _directs(base)
            yield from _directs(subtract)


def random_tuples(model: Model, ids: list[str], count: int, rng: random.Random) -> set[Tuple]:
    """Draw random tuples over a small universe of objects.

    Nine tuples in ten are valid: their subject is one the relation's direct
    assignment allows. The rest have a random subject type and relation, which
    the model may not allow.

    Args:
        model: the model.
        ids: the object ids of every type.
        count: the number of tuples to draw; duplicates are drawn only once.
        rng: the source of randomness.

    Returns:
        The tuples.
    """
    slots = [
        (type_def.name, relation.name, restriction)
        for type_def in model.types.values()
        for relation in type_def.relations.values()
        for direct in _directs(relation.rewrite)
        for restriction in direct.restrictions
    ]
    relation_names = sorted({r for t in model.types.values() for r in t.relations})
    tuples = set()
    for _ in range(count):
        object_type, relation, restriction = rng.choice(slots)
        if rng.random() < 0.9:
            subject_type, subject_relation = restriction.type, restriction.relation or ""
        else:
            subject_type = rng.choice(list(model.types))
            subject_relation = rng.choice(["", *relation_names])
        tuples.add((object_type, rng.choice(ids), relation, subject_type, rng.choice(ids), subject_relation))
    return tuples
