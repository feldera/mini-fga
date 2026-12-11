"""Lookups in the permissions index that Feldera keeps in Redis.

The pipeline writes one key for every relationship, from the view
`permissions` that `minifga.compiler` generates: the key
`document:readme#viewer@user:alice` exists if user:alice is a viewer of
document:readme. One store owns a whole Redis database: `clear` empties it.
"""

from __future__ import annotations

import redis

from minifga.parser import NAME
from minifga.tuples import TupleError, parse_individual_user, parse_object


def permission_key(user: str, relation: str, obj: str) -> str:
    """Return the key that exists in Redis if a user has a relation with an object.

    Args:
        user: an individual user, such as `user:anne`.
        relation: the relation, such as `viewer`.
        obj: the object, such as `document:roadmap`.

    Returns:
        The key, such as `document:roadmap#viewer@user:anne`.
    """
    return f"{obj}#{relation}@{user}"


def _check_relation(relation: str) -> None:
    if not NAME.fullmatch(relation):
        raise TupleError(f"invalid relation '{relation}'")


class Index:
    """The permissions index of one store, in one Redis database."""

    def __init__(self, url: str) -> None:
        """Connect to the Redis database that holds the index.

        Args:
            url: the database, as a `redis://` URL, such as `redis://localhost:6379/0`.
        """
        self.url = url
        self.redis = redis.Redis.from_url(url, decode_responses=True)

    def check(self, user: str, relation: str, objects: list[str]) -> list[bool]:
        """Report whether a user has a relation with each of several objects, in one round trip.

        Args:
            user: an individual user, such as `user:alice`.
            relation: the relation, such as `viewer`.
            objects: the objects, such as `document:readme`.

        Returns:
            For each object, in order, whether the relation holds. A relation
            or type that the model does not define never holds.

        Raises:
            TupleError: the user, the relation or an object is malformed.
        """
        parse_individual_user(user)
        _check_relation(relation)
        for obj in objects:
            parse_object(obj)
        values = self.redis.mget([permission_key(user, relation, obj) for obj in objects])
        return [value is not None for value in values]

    def clear(self) -> None:
        """Delete every key in the database, before the pipeline rebuilds the index.

        The database is empty as soon as the call returns; Redis frees the
        memory of the old keys in the background, so that emptying an index
        of tens of millions of keys neither blocks Redis nor times out.
        """
        self.redis.flushdb(asynchronous=True)
