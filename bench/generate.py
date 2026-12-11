"""Generate the benchmark's dataset for the `drive` model: tuple files and check workloads.

The dataset is a number of organizations of the same shape, so that its size
grows in proportion to the number of tuples asked for. In each organization:

- users belong to teams, and teams to departments (groups nest two levels);
- folders form a tree four levels deep, one top folder per department, and
  documents sit in the deepest folders;
- a department can view its top folder, a team edits a folder below it, and
  some documents and folders are shared with individual users;
- each agent belongs to a team and is blocked from one folder.

A separate structure, the fan-out organization, holds groups and folders of
exact sizes, so that one tuple that shares a folder with a group changes a
known number of permissions.

Every file holds tuples as JSON lines, `{"user": ..., "relation": ...,
"object": ...}`, which both `fga tuple write --file` and `mini-fga tuple write
--file` read. The change files are disjoint from the base and from each other,
so each one can be written and then deleted, leaving the base as it was.

Usage: `python bench/generate.py --tuples 1000000 --seed 1 --out DIR`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import subprocess
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path

Tuple = tuple[str, str, str]
"""A tuple as (user, relation, object)."""

USERS_PER_TEAM = 10
TEAMS_PER_DEPARTMENT = 5
DEPARTMENTS = 4
FOLDER_FANOUT = 4
"""Subfolders of each folder above the deepest level."""
DOCUMENTS_PER_FOLDER = 50
"""Documents in each folder of the deepest level."""
SHARED_DOCUMENT_FRACTION = 0.1
"""The fraction of documents shared with one more user."""

WRITE_SIZES = (1, 10, 100, 1_000, 10_000, 100_000)
"""Sizes, in tuples, of the change files for writes of growing size."""
FANOUT_SIZES = ((1, 0), (5, 10), (50, 100), (500, 1_000))
"""(group members, documents) for each fan-out change; the first blocks an agent."""

CHECK_BATCHES = 100_000
CANDIDATES_PER_BATCH = 50
GATE_CHECKS = 10_000
GATE_RELATIONS = ("viewer", "editor", "can_read", "can_delete", "owner", "blocked")


@dataclass(frozen=True)
class Organization:
    """The names of one organization's users, agents, groups, folders and documents."""

    number: int

    @property
    def prefix(self) -> str:
        return f"o{self.number}"

    @property
    def teams(self) -> int:
        return DEPARTMENTS * TEAMS_PER_DEPARTMENT

    def user(self, team: int, index: int) -> str:
        return f"user:{self.prefix}-t{team}-u{index}"

    def agent(self, team: int) -> str:
        return f"agent:{self.prefix}-a{team}"

    def team(self, team: int) -> str:
        return f"group:{self.prefix}-t{team}"

    def department(self, department: int) -> str:
        return f"group:{self.prefix}-d{department}"

    def folder(self, path: tuple[int, ...]) -> str:
        return f"folder:{self.prefix}-f" + ("-".join(map(str, path)) if path else "root")

    def document(self, path: tuple[int, ...], index: int) -> str:
        return f"document:{self.prefix}-f{'-'.join(map(str, path))}-d{index}"

    def users(self) -> Iterator[str]:
        """Yield every user of the organization."""
        for team in range(self.teams):
            for index in range(USERS_PER_TEAM):
                yield self.user(team, index)

    def leaf_folders(self) -> Iterator[tuple[int, ...]]:
        """Yield the path of every folder at the deepest level: department, then two levels below it."""
        for department in range(DEPARTMENTS):
            for second in range(FOLDER_FANOUT):
                for third in range(FOLDER_FANOUT):
                    yield (department, second, third)

    def documents(self) -> Iterator[str]:
        """Yield every document of the organization."""
        for path in self.leaf_folders():
            for index in range(DOCUMENTS_PER_FOLDER):
                yield self.document(path, index)


def organization_tuples(org: Organization, rng: random.Random) -> Iterator[Tuple]:
    """Yield the tuples of one organization.

    Args:
        org: the organization.
        rng: chooses owners, shares and blocks.

    Returns:
        An iterator over the tuples, each once.
    """
    for team in range(org.teams):
        department = team // TEAMS_PER_DEPARTMENT
        yield f"{org.team(team)}#member", "member", org.department(department)
        yield org.agent(team), "member", org.team(team)
        for index in range(USERS_PER_TEAM):
            yield org.user(team, index), "member", org.team(team)

    yield rng.choice(list(org.users())), "owner", org.folder(())
    for department in range(DEPARTMENTS):
        top = (department,)
        team_base = department * TEAMS_PER_DEPARTMENT
        yield org.folder(()), "parent", org.folder(top)
        yield f"{org.department(department)}#member", "viewer", org.folder(top)
        yield org.user(team_base, 0), "owner", org.folder(top)
        for second in range(FOLDER_FANOUT):
            middle = (department, second)
            team = team_base + second
            yield org.folder(top), "parent", org.folder(middle)
            yield f"{org.team(team)}#member", "editor", org.folder(middle)
            yield org.user(team, 0), "owner", org.folder(middle)
            for third in range(FOLDER_FANOUT):
                leaf = (department, second, third)
                yield org.folder(middle), "parent", org.folder(leaf)
                yield org.user(team, rng.randrange(USERS_PER_TEAM)), "owner", org.folder(leaf)
                # Share each leaf folder with a user of another department.
                other = (department + 1 + rng.randrange(DEPARTMENTS - 1)) % DEPARTMENTS
                other_team = other * TEAMS_PER_DEPARTMENT + rng.randrange(TEAMS_PER_DEPARTMENT)
                yield org.user(other_team, rng.randrange(USERS_PER_TEAM)), "viewer", org.folder(leaf)
                for index in range(DOCUMENTS_PER_FOLDER):
                    document = org.document(leaf, index)
                    yield org.folder(leaf), "parent", document
                    yield org.user(team, rng.randrange(USERS_PER_TEAM)), "owner", document
                    if rng.random() < SHARED_DOCUMENT_FRACTION:
                        shared_team = rng.randrange(org.teams)
                        yield org.user(shared_team, rng.randrange(USERS_PER_TEAM)), "viewer", document

    leaves = list(org.leaf_folders())
    for team in range(org.teams):
        department = team // TEAMS_PER_DEPARTMENT
        own = [leaf for leaf in leaves if leaf[0] == department]
        yield org.agent(team), "blocked", org.folder(rng.choice(own))


@dataclass(frozen=True)
class Fanout:
    """One fan-out change: a tuple and the number of permissions it changes."""

    name: str
    change: Tuple
    permissions: int


def fanout_structure() -> tuple[list[Tuple], list[Fanout]]:
    """Build the fan-out organization: groups and folders of exact sizes, unshared.

    Sharing folder `fan-f<D>` with group `fan-g<M>` makes each of the M members
    a viewer of the folder and of its D documents, with `can_read` for each:
    2 * M * (D + 1) permissions. Blocking the agent `fan-a`, who can read
    nothing, from one document adds only the `blocked` permission.

    Returns:
        The tuples of the structure, and the fan-out changes, smallest first.
    """
    tuples: list[Tuple] = []
    changes: list[Fanout] = []
    next_user = 0
    for members, documents in FANOUT_SIZES:
        if documents == 0:
            tuples.append(("user:fan-owner", "owner", "document:fan-solo"))
            changes.append(Fanout("perm-1", ("agent:fan-a", "blocked", "document:fan-solo"), 1))
            continue
        group, folder = f"group:fan-g{members}", f"folder:fan-f{documents}"
        for _ in range(members):
            tuples.append((f"user:fan-u{next_user}", "member", group))
            next_user += 1
        for index in range(documents):
            tuples.append((folder, "parent", f"document:fan-f{documents}-d{index}"))
        permissions = 2 * members * (documents + 1)
        changes.append(Fanout(f"perm-{permissions}", (f"{group}#member", "viewer", folder), permissions))
    return tuples, changes


def write_changes(orgs: list[Organization], base: set[Tuple], rng: random.Random) -> dict[int, list[Tuple]]:
    """Choose the tuples of each write-size change file: new shares, memberships and blocks.

    Of each file, about 80% of the tuples share a document with a user, 15%
    add a user to a team and 5% block an agent from a folder, the mix of an
    active organization. No tuple is in the base or in another file.

    Args:
        orgs: the organizations.
        base: the base tuples, which the changes avoid.
        rng: chooses the tuples.

    Returns:
        The tuples of each file, by its size.
    """
    taken = set(base)
    files: dict[int, list[Tuple]] = {}
    for size in WRITE_SIZES:
        chosen: list[Tuple] = []
        while len(chosen) < size:
            org = rng.choice(orgs)
            kind = rng.random()
            team = rng.randrange(org.teams)
            if kind < 0.80:
                leaf = rng.choice(list(org.leaf_folders()))
                candidate = (
                    org.user(team, rng.randrange(USERS_PER_TEAM)),
                    "viewer",
                    org.document(leaf, rng.randrange(DOCUMENTS_PER_FOLDER)),
                )
            elif kind < 0.95:
                user = org.user(team, rng.randrange(USERS_PER_TEAM))
                candidate = (user, "member", org.team(rng.randrange(org.teams)))
            else:
                candidate = (org.agent(team), "blocked", org.folder(rng.choice(list(org.leaf_folders()))))
            if candidate not in taken:
                taken.add(candidate)
                chosen.append(candidate)
        files[size] = chosen
    return files


def check_batches(orgs: list[Organization], rng: random.Random) -> Iterator[dict]:
    """Yield the requests of the read workload: can a subject read each of 50 candidate documents?

    The subject is a user, or one time in five an agent, and the candidates
    are documents of the subject's organization, as a search would return.

    Args:
        orgs: the organizations.
        rng: chooses subjects and candidates.

    Returns:
        An iterator over the requests.
    """
    for _ in range(CHECK_BATCHES):
        org = rng.choice(orgs)
        team = rng.randrange(org.teams)
        subject = org.agent(team) if rng.random() < 0.2 else org.user(team, rng.randrange(USERS_PER_TEAM))
        leaves = list(org.leaf_folders())
        candidates = []
        for _ in range(CANDIDATES_PER_BATCH):
            candidates.append(org.document(rng.choice(leaves), rng.randrange(DOCUMENTS_PER_FOLDER)))
        yield {"user": subject, "relation": "can_read", "objects": candidates}


def gate_checks(orgs: list[Organization], rng: random.Random) -> Iterator[dict]:
    """Yield single checks for the correctness gate, over every relation that people ask about.

    Args:
        orgs: the organizations.
        rng: chooses the checks.

    Returns:
        An iterator over the checks.
    """
    for _ in range(GATE_CHECKS):
        org = rng.choice(orgs)
        # One check in ten asks about an object of another organization.
        object_org = rng.choice(orgs) if rng.random() < 0.1 else org
        team = rng.randrange(org.teams)
        subject = org.agent(team) if rng.random() < 0.2 else org.user(team, rng.randrange(USERS_PER_TEAM))
        leaf = rng.choice(list(object_org.leaf_folders()))
        if rng.random() < 0.8:
            obj = object_org.document(leaf, rng.randrange(DOCUMENTS_PER_FOLDER))
        else:
            obj = object_org.folder(leaf[: rng.randrange(len(leaf) + 1)])
        relation = rng.choice(GATE_RELATIONS)
        if obj.startswith("folder:") and relation == "can_delete":
            relation = "can_read"
        yield {"user": subject, "relation": relation, "object": obj}


def _write_jsonl(path: Path, rows: Iterable[dict]) -> int:
    """Write rows as JSON lines, replacing the file.

    Args:
        path: the file.
        rows: the rows.

    Returns:
        The number of rows written.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w") as out:
        for row in rows:
            out.write(json.dumps(row, separators=(",", ":")) + "\n")
            count += 1
    return count


def _tuple_rows(tuples: Iterable[Tuple]) -> Iterator[dict]:
    for user, relation, obj in tuples:
        yield {"user": user, "relation": relation, "object": obj}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as data:
        for block in iter(lambda: data.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _commit() -> str:
    """Return the commit of the generator's checkout, marked `-dirty` if it has changes."""
    root = Path(__file__).resolve().parent
    try:
        sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, text=True, check=True)
        dirty = subprocess.run(["git", "status", "--porcelain"], cwd=root, capture_output=True, text=True, check=True)
    except (OSError, subprocess.CalledProcessError):
        return "unknown"
    return sha.stdout.strip() + ("-dirty" if dirty.stdout.strip() else "")


def generate(tuples: int, seed: int, out: Path) -> dict:
    """Generate the dataset into a directory and describe it in `manifest.json`.

    Args:
        tuples: about how many tuples the base holds.
        seed: the seed of every random choice; the same seed gives the same files.
        out: the directory, created if missing.

    Returns:
        The manifest.
    """
    rng = random.Random(seed)
    per_org = sum(1 for _ in organization_tuples(Organization(0), random.Random(0)))
    orgs = [Organization(number) for number in range(max(1, round(tuples / per_org)))]

    base: list[Tuple] = []
    for org in orgs:
        base.extend(organization_tuples(org, rng))
    fan_tuples, fanouts = fanout_structure()
    base.extend(fan_tuples)
    base_set = set(base)
    if len(base_set) != len(base):
        raise AssertionError("the base holds a tuple twice")

    files: dict[str, dict] = {}

    def record(name: str, count: int, **extra: object) -> None:
        files[name] = {"lines": count, "sha256": _sha256(out / name), **extra}

    record("base.jsonl", _write_jsonl(out / "base.jsonl", _tuple_rows(base)))
    for size, chosen in write_changes(orgs, base_set, rng).items():
        name = f"writes/size-{size}.jsonl"
        record(name, _write_jsonl(out / name, _tuple_rows(chosen)))
    for fanout in fanouts:
        name = f"fanout/{fanout.name}.jsonl"
        record(name, _write_jsonl(out / name, _tuple_rows([fanout.change])), permissions=fanout.permissions)
    record("checks/batches.jsonl", _write_jsonl(out / "checks/batches.jsonl", check_batches(orgs, rng)))
    record("checks/gate.jsonl", _write_jsonl(out / "checks/gate.jsonl", gate_checks(orgs, rng)))

    manifest = {
        "model": "tests/data/drive.fga",
        "seed": seed,
        "tuples_requested": tuples,
        "organizations": len(orgs),
        "tuples_per_organization": per_org,
        "shape": {
            "users_per_team": USERS_PER_TEAM,
            "teams_per_department": TEAMS_PER_DEPARTMENT,
            "departments": DEPARTMENTS,
            "folder_depth_of_documents": 4,
            "folder_fanout": FOLDER_FANOUT,
            "documents_per_folder": DOCUMENTS_PER_FOLDER,
            "group_nesting": 2,
        },
        "generator_commit": _commit(),
        "files": files,
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--tuples", type=int, required=True, help="about how many tuples the base holds")
    parser.add_argument("--seed", type=int, default=1, help="the seed of every random choice (default 1)")
    parser.add_argument("--out", type=Path, required=True, help="the dataset directory")
    args = parser.parse_args()
    manifest = generate(args.tuples, args.seed, args.out)
    print(json.dumps({name: f["lines"] for name, f in manifest["files"].items()}, indent=2))


if __name__ == "__main__":
    main()
