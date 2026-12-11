"""Relationship tuples, the OpenFGA CLI's tuple files, and store files.

A tuple says that a user has a relation with an object, in OpenFGA's notation:
user `user:alice`, relation `viewer`, object `document:readme`. The user may
also be a userset, such as `group:eng#member`: every member of the group.

The OpenFGA CLI reads tuples from four kinds of files, which mini-fga reads
too, choosing the format by the file's extension:

- `.json`, `.yaml`, `.yml`: a list of objects with the keys `user`,
  `relation` and `object`;
- `.jsonl`: one such object per line;
- `.csv`: the columns `user_type`, `user_id`, `user_relation` (optional),
  `relation`, `object_type` and `object_id`, in any order, named in a header.

A store file (`*.fga.yaml`) bundles a model, tuples and tests; `read_store_file`
reads it.
"""

from __future__ import annotations

import csv
import io
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from minifga.parser import NAME

# OpenFGA's rule for ids: no colon, hash, whitespace or control character.
_ID = re.compile(r"[^:#\s\x00-\x1f\x7f]+")

TUPLE_COLUMNS = ("object_type", "object_id", "relation", "subject_type", "subject_id", "subject_relation")
"""The columns of the `tuples` table, in the order of its definition."""


class TupleError(Exception):
    """A malformed tuple, tuple file or store file."""


@dataclass(frozen=True, order=True)
class TupleKey:
    """A relationship tuple: `user` has `relation` with `object`."""

    user: str
    relation: str
    object: str

    def row(self) -> dict[str, str]:
        """Return the tuple as a row of the `tuples` table.

        Returns:
            The row, keyed by column name.

        Raises:
            TupleError: the tuple is malformed.
        """
        subject_type, subject_id, subject_relation = parse_user(self.user)
        object_type, object_id = parse_object(self.object)
        _check_name(self.relation, "relation", self.relation)
        return {
            "object_type": object_type,
            "object_id": object_id,
            "relation": self.relation,
            "subject_type": subject_type,
            "subject_id": subject_id,
            "subject_relation": subject_relation or "",
        }

    @staticmethod
    def from_row(row: dict[str, str]) -> TupleKey:
        """Build a tuple from a row of the `tuples` table, the inverse of `row`.

        Args:
            row: the row, keyed by column name.

        Returns:
            The tuple.
        """
        user = f"{row['subject_type']}:{row['subject_id']}"
        if row["subject_relation"]:
            user += f"#{row['subject_relation']}"
        return TupleKey(user, row["relation"], f"{row['object_type']}:{row['object_id']}")

    def as_dict(self) -> dict[str, str]:
        """Return the tuple as the OpenFGA CLI prints it."""
        return {"user": self.user, "relation": self.relation, "object": self.object}


def _check_name(name: str, what: str, text: str) -> None:
    if not NAME.fullmatch(name):
        raise TupleError(
            f"invalid {what} '{name}' in '{text}': names are lower-case letters and digits, "
            "with single underscores between words"
        )


def _check_id(object_id: str, text: str) -> None:
    if object_id == "*":
        raise TupleError(f"wildcards ('{text}') are not supported")
    if not _ID.fullmatch(object_id):
        raise TupleError(f"invalid id in '{text}': an id is not empty and has no ':', '#' or whitespace")


def parse_object(text: str) -> tuple[str, str]:
    """Split an object, such as `document:readme`, into its type and id.

    Args:
        text: the object.

    Returns:
        (type, id).

    Raises:
        TupleError: the object is malformed.
    """
    object_type, colon, object_id = text.partition(":")
    if not colon:
        raise TupleError(f"invalid object '{text}': expected type:id, such as document:readme")
    _check_name(object_type, "type", text)
    _check_id(object_id, text)
    return object_type, object_id


def parse_user(text: str) -> tuple[str, str, str | None]:
    """Split a user, such as `user:alice` or `group:eng#member`, into its parts.

    Args:
        text: the user: an object, or an object and a relation joined by `#`.

    Returns:
        (type, id, relation), where relation is None for an individual user.

    Raises:
        TupleError: the user is malformed.
    """
    user_object, hash_sign, relation = text.partition("#")
    if not user_object.partition(":")[1]:
        raise TupleError(f"invalid user '{text}': expected type:id or type:id#relation, such as user:alice")
    user_type, user_id = parse_object(user_object)
    if not hash_sign:
        return user_type, user_id, None
    _check_name(relation, "relation", text)
    return user_type, user_id, relation


def parse_individual_user(text: str) -> tuple[str, str]:
    """Split a user that must be an individual subject, such as `user:alice`.

    The index holds individual subjects only, so a query can name no userset.

    Args:
        text: the user.

    Returns:
        (type, id).

    Raises:
        TupleError: the user is malformed or is a userset.
    """
    user_type, user_id, relation = parse_user(text)
    if relation is not None:
        raise TupleError(f"'{text}' is a userset; queries take an individual user, such as user:alice")
    return user_type, user_id


def make_tuple(user: str, relation: str, obj: str) -> TupleKey:
    """Build a tuple and check its syntax.

    Args:
        user: the user, such as `user:alice` or `group:eng#member`.
        relation: the relation, such as `viewer`.
        obj: the object, such as `document:readme`.

    Returns:
        The tuple.

    Raises:
        TupleError: the tuple is malformed.
    """
    key = TupleKey(user, relation, obj)
    key.row()
    return key


def _tuple_from_mapping(item: Any, where: str) -> TupleKey:
    """Build a tuple from a mapping with the keys `user`, `relation` and `object`."""
    if not isinstance(item, dict):
        raise TupleError(f"{where}: expected a mapping with user, relation and object, found {item!r}")
    if item.get("condition") is not None:
        raise TupleError(f"{where}: conditions are not supported")
    missing = [k for k in ("user", "relation", "object") if not isinstance(item.get(k), str)]
    if missing:
        raise TupleError(f"{where}: missing or non-string {', '.join(missing)}")
    try:
        return make_tuple(item["user"], item["relation"], item["object"])
    except TupleError as error:
        raise TupleError(f"{where}: {error}") from None


def tuples_from_list(items: Any, source: str) -> list[TupleKey]:
    """Build tuples from a list of mappings, as JSON, YAML and store files hold them.

    Args:
        items: the list.
        source: where the list comes from, for error messages.

    Returns:
        The tuples, in the list's order.

    Raises:
        TupleError: `items` is not a list, or one of its tuples is malformed.
    """
    if items is None:
        return []
    if not isinstance(items, list):
        raise TupleError(f"{source}: expected a list of tuples")
    return [_tuple_from_mapping(item, f"{source}, tuple {i + 1}") for i, item in enumerate(items)]


def _tuples_from_csv(text: str, source: str) -> list[TupleKey]:
    reader = csv.reader(io.StringIO(text))
    header = [column.strip() for column in next(reader, [])]
    known = {"user_type", "user_id", "user_relation", "relation", "object_type", "object_id"}
    known_conditions = {"condition_name", "condition_context"}
    for column in header:
        if column not in known | known_conditions:
            raise TupleError(f"{source}: unknown column '{column}'; valid columns are {', '.join(sorted(known))}")
    missing = sorted(known - {"user_relation"} - set(header))
    if missing:
        raise TupleError(f"{source}: missing column {', '.join(missing)}")
    position = {column: i for i, column in enumerate(header)}
    tuples = []
    for line, values in enumerate(reader, start=2):
        if not any(v.strip() for v in values):
            continue
        if len(values) != len(header):
            raise TupleError(f"{source}, line {line}: expected {len(header)} values, found {len(values)}")
        row = {column: values[i].strip() for column, i in position.items()}
        if row.get("condition_name"):
            raise TupleError(f"{source}, line {line}: conditions are not supported")
        user = f"{row['user_type']}:{row['user_id']}"
        if row.get("user_relation"):
            user += f"#{row['user_relation']}"
        try:
            tuples.append(make_tuple(user, row["relation"], f"{row['object_type']}:{row['object_id']}"))
        except TupleError as error:
            raise TupleError(f"{source}, line {line}: {error}") from None
    return tuples


def read_tuple_file(path: Path) -> list[TupleKey]:
    """Read a tuple file in one of the OpenFGA CLI's formats, chosen by its extension.

    Args:
        path: the file: `.json`, `.yaml`, `.yml`, `.jsonl` or `.csv`.

    Returns:
        The tuples, in the file's order.

    Raises:
        TupleError: the extension is unknown, or the file is malformed.
        OSError: the file cannot be read.
    """
    text = path.read_text()
    source = str(path)
    suffix = path.suffix.lower()
    try:
        if suffix == ".json":
            return tuples_from_list(json.loads(text), source)
        if suffix in (".yaml", ".yml"):
            return tuples_from_list(yaml.safe_load(text), source)
        if suffix == ".jsonl":
            return [
                _tuple_from_mapping(json.loads(line), f"{source}, line {number}")
                for number, line in enumerate(text.splitlines(), start=1)
                if line.strip()
            ]
    except (json.JSONDecodeError, yaml.YAMLError) as error:
        raise TupleError(f"{source}: {error}") from None
    if suffix == ".csv":
        return _tuples_from_csv(text, source)
    raise TupleError(f"{source}: unknown tuple file format '{suffix}'; use .json, .yaml, .yml, .jsonl or .csv")


def write_jsonl(tuples: Iterable[TupleKey], path: Path) -> None:
    """Write tuples to a `.jsonl` tuple file, which `read_tuple_file` reads back.

    Args:
        tuples: the tuples.
        path: the file, which is replaced.
    """
    with path.open("w") as out:
        for key in tuples:
            out.write(json.dumps(key.as_dict()) + "\n")


@dataclass(frozen=True)
class CheckTest:
    """A check assertion of a store file: whether `user` has each relation with `object`."""

    user: str
    object: str
    assertions: dict[str, bool]


@dataclass(frozen=True)
class StoreTest:
    """One test of a store file: tuples added to the store's own, and assertions about the result.

    `skipped_count` counts the list-objects and list-users assertions, which
    mini-fga cannot run and skips.
    """

    name: str
    tuples: list[TupleKey]
    checks: list[CheckTest]
    skipped_count: int = 0


@dataclass(frozen=True)
class StoreFile:
    """A store file: a model, tuples and tests."""

    name: str
    model: str
    tuples: list[TupleKey]
    tests: list[StoreTest] = field(default_factory=list)


def _relative_path(base: Path, reference: Any, source: str) -> Path:
    if not isinstance(reference, str):
        raise TupleError(f"{source}: expected a file name, found {reference!r}")
    return base / reference


def _file_tuples(data: dict[str, Any], base: Path, source: str) -> list[TupleKey]:
    """Collect the tuples of a store file or test: inline, then `tuple_file`, then `tuple_files`."""
    tuples = tuples_from_list(data.get("tuples"), f"{source}, tuples")
    files = [data["tuple_file"]] if data.get("tuple_file") else []
    files += data.get("tuple_files") or []
    for reference in files:
        tuples += read_tuple_file(_relative_path(base, reference, source))
    return tuples


def _as_list(item: dict[str, Any], one: str, many: str, where: str) -> list[str]:
    """Read a key that holds one string (`user`) or a list of them (`users`)."""
    if item.get(one) is not None and item.get(many) is not None:
        raise TupleError(f"{where}: cannot have both '{one}' and '{many}'")
    values = [item[one]] if item.get(one) is not None else item.get(many)
    if not values or not all(isinstance(v, str) for v in values):
        raise TupleError(f"{where}: expected '{one}' or '{many}'")
    return values


def _parse_test(data: Any, base: Path, source: str) -> StoreTest:
    if not isinstance(data, dict):
        raise TupleError(f"{source}: expected a mapping")
    name = str(data.get("name", source))
    where = f"{source} ('{name}')"
    checks = []
    for i, item in enumerate(data.get("check") or []):
        at = f"{where}, check {i + 1}"
        if item.get("context"):
            raise TupleError(f"{at}: conditions are not supported")
        assertions = item.get("assertions") or {}
        if not all(isinstance(v, bool) for v in assertions.values()):
            raise TupleError(f"{at}: assertions map relations to true or false")
        for user in _as_list(item, "user", "users", at):
            for obj in _as_list(item, "object", "objects", at):
                checks.append(CheckTest(user, obj, dict(assertions)))
    skipped_count = sum(
        len(item.get("assertions") or {})
        for key in ("list_objects", "list_users")
        for item in data.get(key) or []
        if isinstance(item, dict)
    )
    return StoreTest(name, _file_tuples(data, base, where), checks, skipped_count)


def read_store_file(path: Path) -> StoreFile:
    """Read a store file (`*.fga.yaml`), as `fga store import` and `fga model test` do.

    File names in it (`model_file`, `tuple_file`, `tuple_files`) are relative
    to the store file's directory.

    Args:
        path: the store file.

    Returns:
        Its name, model, tuples and tests.

    Raises:
        TupleError: the file is malformed or has no model.
        OSError: the file, or a file it names, cannot be read.
    """
    source = str(path)
    try:
        data = yaml.safe_load(path.read_text())
    except yaml.YAMLError as error:
        raise TupleError(f"{source}: {error}") from None
    if not isinstance(data, dict):
        raise TupleError(f"{source}: expected a mapping with name, model and tuples")
    base = path.parent
    model = data.get("model")
    if not model and data.get("model_file"):
        model = _relative_path(base, data["model_file"], source).read_text()
    if not isinstance(model, str) or not model.strip():
        raise TupleError(f"{source}: no model; set 'model' or 'model_file'")
    tests = [_parse_test(t, base, f"{source}, test {i + 1}") for i, t in enumerate(data.get("tests") or [])]
    name = str(data.get("name") or path.name.split(".")[0])
    return StoreFile(name, model, _file_tuples(data, base, source), tests)
