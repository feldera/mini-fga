"""The tests of a store file, run on Feldera, as `fga model test` runs them on OpenFGA.

Each test of a store file lists tuples, which join the store file's own, and
assertions about the result. The runner compiles the model once, without
connectors, into a temporary pipeline. For each test it brings the pipeline's
tuples to the test's set and runs the test's checks against the view
`permissions`, the same view that feeds the Redis index. The pipeline is
deleted at the end.

Assertions that the index cannot answer are skipped and counted: list-objects
and list-users queries, and checks whose user is a userset, such as
`group:eng#member`.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from dataclasses import dataclass, field

from feldera import FelderaClient, Pipeline, PipelineBuilder
from feldera.enums import CompilationProfile

from minifga.compiler import compile_model
from minifga.index import permission_key
from minifga.store import push_tuples
from minifga.tuples import StoreFile, StoreTest, TupleError, TupleKey, parse_individual_user, parse_object

# The largest number of keys in one query's IN list.
_KEYS_PER_QUERY = 1_000


@dataclass(frozen=True)
class AssertionResult:
    """One assertion: what it asks, what the store file expects, and what the views hold."""

    query: str
    expected: object
    actual: object

    @property
    def passed(self) -> bool:
        return self.expected == self.actual


@dataclass
class TestResult:
    """The results of one test."""

    __test__ = False  # Not a pytest test class, despite its name.

    name: str
    checks: list[AssertionResult] = field(default_factory=list)
    skipped: int = 0

    @property
    def passed(self) -> bool:
        return all(r.passed for r in self.checks)


def run_tests(
    client: FelderaClient,
    store_file: StoreFile,
    profile: CompilationProfile = CompilationProfile.UNOPTIMIZED,
) -> list[TestResult]:
    """Run the tests of a store file in a temporary pipeline.

    Args:
        client: the Feldera instance.
        store_file: the store file.
        profile: how Feldera compiles the program; the unoptimized profile
            compiles fastest.

    Returns:
        The results, one per test, in the file's order.

    Raises:
        ModelError: the model is invalid.
        FelderaAPIError: Feldera failed to run the pipeline.
    """
    sql = compile_model(store_file.model)
    name = f"mini-fga-test-{uuid.uuid4().hex[:8]}"
    pipeline = PipelineBuilder(client, name=name, sql=sql, compilation_profile=profile).create()
    try:
        pipeline.start()
        loaded: set[TupleKey] = set()
        results = []
        for test in store_file.tests:
            wanted = set(store_file.tuples) | set(test.tuples)
            push_tuples(pipeline, sorted(wanted - loaded), sorted(loaded - wanted))
            loaded = wanted
            results.append(_run_test(pipeline, test))
        return results
    finally:
        pipeline.stop(force=True)
        pipeline.delete(clear_storage=True)


def _sql_string(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _select_keys(pipeline: Pipeline, view: str, key_column: str, keys: Iterable[str], columns: str) -> list[dict]:
    """Select the rows of a view whose key is one of `keys`."""
    keys = sorted(set(keys))
    rows: list[dict] = []
    for start in range(0, len(keys), _KEYS_PER_QUERY):
        in_list = ", ".join(_sql_string(k) for k in keys[start : start + _KEYS_PER_QUERY])
        rows += pipeline.query(f"SELECT {columns} FROM {view} WHERE {key_column} IN ({in_list})")
    return rows


def _supported_user(user: str) -> bool:
    """Report whether the index can answer a query about `user`: an individual subject."""
    try:
        parse_individual_user(user)
    except TupleError:
        return False
    return True


def _run_test(pipeline: Pipeline, test: StoreTest) -> TestResult:
    """Run one test's assertions against the pipeline's views."""
    result = TestResult(test.name, skipped=test.skipped_count)
    checks = [
        (check.user, relation, check.object, expected)
        for check in test.checks
        for relation, expected in check.assertions.items()
    ]
    supported = [c for c in checks if _supported_user(c[0])]
    result.skipped += len(checks) - len(supported)
    for _, _, obj, _ in supported:
        parse_object(obj)
    present = {
        row["tuple_key"]
        for row in _select_keys(
            pipeline, "permissions", "tuple_key", (permission_key(u, r, o) for u, r, o, _ in supported), "tuple_key"
        )
    }
    for user, relation, obj, expected in supported:
        result.checks.append(
            AssertionResult(
                f"Check(user={user}, relation={relation}, object={obj})",
                expected,
                permission_key(user, relation, obj) in present,
            )
        )
    return result


def _count(results: list[AssertionResult]) -> str:
    return f"{sum(r.passed for r in results)}/{len(results)} passing"


def format_results(results: list[TestResult]) -> str:
    """Render test results as `fga model test` does: one line per test, failures, then a summary.

    Args:
        results: the results, as `run_tests` returns them.

    Returns:
        The report, without a final newline.
    """
    lines = []
    for result in results:
        status = "PASSING" if result.passed else "FAILING"
        summary = f"Checks ({_count(result.checks)})" if result.checks else "no assertions"
        lines.append(f"({status}) {result.name}: {summary}")
        for assertion in result.checks:
            if not assertion.passed:
                lines.append(f"  FAILED {assertion.query}: expected={assertion.expected}, got={assertion.actual}")
    checks = [r for result in results for r in result.checks]
    skipped = sum(result.skipped for result in results)
    lines += [
        "---",
        "# Test Summary #",
        f"Tests {sum(r.passed for r in results)}/{len(results)} passing",
        f"Checks {_count(checks)}",
    ]
    if skipped:
        lines.append(
            f"Skipped {skipped} assertions that mini-fga cannot run (list-objects, list-users, usersets as users)"
        )
    return "\n".join(lines)
