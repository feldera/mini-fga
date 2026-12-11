"""Tests of how a store sends tuples to its pipeline, against a fake pipeline."""

from __future__ import annotations

import pytest
import requests
from feldera.rest.errors import FelderaAPIError

from minifga import store
from minifga.store import StoreError, push_tuples
from minifga.tuples import TupleKey, make_tuple


class FakeClient:
    """The pipeline's client: answers whether a completion token is processed, and records the question.

    A token is processed once it has been asked about `polls_until_done` times.
    """

    def __init__(self, calls: list[tuple], polls_until_done: int) -> None:
        self.calls = calls
        self.polls_until_done = polls_until_done
        self.polls: dict[str, int] = {}

    def completion_token_processed(self, pipeline_name: str, token: str) -> bool:
        assert pipeline_name == "drive"
        self.polls[token] = self.polls.get(token, 0) + 1
        self.calls.append(("wait", token))
        return self.polls[token] >= self.polls_until_done


class FakePipeline:
    """Records the calls that `push_tuples` makes, in order.

    `fail_on_input` makes that input request (counted from 0) raise,
    `start_error` makes `start_transaction_response` raise the API error with
    that code, and each completion token is processed on the
    `polls_until_done`-th question.
    """

    name = "drive"

    def __init__(
        self, fail_on_input: int | None = None, start_error: str | None = None, polls_until_done: int = 1
    ) -> None:
        self.calls: list[tuple] = []
        self.fail_on_input = fail_on_input
        self.start_error = start_error
        self.inputs = 0
        self.client = FakeClient(self.calls, polls_until_done)

    def start_transaction_response(self) -> dict:
        if self.start_error is not None:
            raise _api_error(409, self.start_error)
        self.calls.append(("start",))
        return {"transaction_id": 7, "incarnation_uuid": "u-1"}

    def input_json(self, table: str, data: list[dict], update_format: str, wait: bool) -> str:
        assert (table, update_format, wait) == ("tuples", "insert_delete", False)
        if self.inputs == self.fail_on_input:
            raise _api_error(500, "Unknown")
        self.inputs += 1
        self.calls.append(("input", [next(iter(update)) for update in data]))
        return f"token-{self.inputs}"

    def commit_transaction(self, transaction_id: int, wait: bool, incarnation_uuid: str) -> None:
        self.calls.append(("commit", transaction_id, wait, incarnation_uuid))


def _api_error(status: int, error_code: str) -> FelderaAPIError:
    response = requests.Response()
    response.status_code = status
    response._content = f'{{"error_code": "{error_code}", "message": "m"}}'.encode()
    return FelderaAPIError("error", response)


def _tuples(count: int) -> list[TupleKey]:
    return [make_tuple(f"user:u{i}", "viewer", "document:d") for i in range(count)]


def test_one_transaction_holds_every_request() -> None:
    pipeline = FakePipeline()
    push_tuples(pipeline, _tuples(3), _tuples(2), max_per_write=2)
    assert pipeline.calls == [
        ("start",),
        ("input", ["delete", "delete"]),
        ("input", ["insert", "insert"]),
        ("input", ["insert"]),
        # The commit comes before the waits: the tokens complete only once the
        # transaction commits.
        ("commit", 7, False, "u-1"),
        ("wait", "token-1"),
        ("wait", "token-2"),
        ("wait", "token-3"),
    ]


def test_write_asks_again_until_processed_with_short_bounded_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(store.time, "sleep", sleeps.append)
    pipeline = FakePipeline(polls_until_done=8)
    push_tuples(pipeline, _tuples(1), [])
    assert pipeline.calls[-8:] == [("wait", "token-1")] * 8
    # The first question comes within milliseconds, and the waits double
    # until they reach the bound.
    assert sleeps == [0.002, 0.004, 0.008, 0.016, 0.032, 0.05, 0.05]


def test_nothing_to_write_starts_no_transaction() -> None:
    pipeline = FakePipeline()
    push_tuples(pipeline, [], [])
    assert pipeline.calls == []


def test_failed_request_still_commits() -> None:
    pipeline = FakePipeline(fail_on_input=1)
    with pytest.raises(FelderaAPIError):
        push_tuples(pipeline, _tuples(3), max_per_write=1)
    assert pipeline.calls == [("start",), ("input", ["insert"]), ("commit", 7, False, "u-1")]


def test_open_transaction_is_a_store_error() -> None:
    pipeline = FakePipeline(start_error="TransactionInProgress")
    with pytest.raises(StoreError, match="another write to store 'drive' is in progress.*fda commit-transaction drive"):
        push_tuples(pipeline, _tuples(1))
    assert pipeline.calls == []


def test_other_start_errors_pass_through() -> None:
    pipeline = FakePipeline(start_error="PipelineNotRunning")
    with pytest.raises(FelderaAPIError) as raised:
        push_tuples(pipeline, _tuples(1))
    assert raised.value.error_code == "PipelineNotRunning"
    assert pipeline.calls == []
