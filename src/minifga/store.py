"""A mini-fga store: a Feldera pipeline that computes the permissions index of one model.

The pipeline's program is the model compiled to SQL, and its table `tuples`
holds the store's relationship tuples. Its output connectors write the
permissions index to a Redis database, which the store owns, and the changes
to the relationships to a Kafka topic, if the store has one. Each write, of
one tuple or of a whole file, is one Feldera transaction, so the index and
the topic never show part of a write.

A store's model cannot change. Changing the program of a running pipeline
while keeping its state needs Feldera Enterprise, which bootstraps the new
program from a checkpoint.
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from dataclasses import dataclass

from feldera import FelderaClient, Pipeline, PipelineBuilder
from feldera.enums import CompilationProfile, PipelineFieldSelector
from feldera.rest.errors import FelderaAPIError
from feldera.runtime_config import RuntimeConfig

from minifga.compiler import HEADER, KafkaTopic, compile_model
from minifga.index import Index
from minifga.tuples import TupleKey

DEFAULT_MAX_TUPLES_PER_WRITE = 10_000
"""How many tuples one HTTP request sends to the pipeline, by default."""

FIRST_TOKEN_POLL_S = 0.002
"""How long a write waits before it first asks again whether the pipeline has processed it."""

MAX_TOKEN_POLL_S = 0.05
"""The longest a write waits between two such questions."""


class StoreError(Exception):
    """A store that does not exist, already exists, or failed to change."""


@dataclass(frozen=True)
class Sinks:
    """Where the pipeline sends its output.

    `redis_url` is the Redis database as the pipeline reaches it, which may
    differ from the URL that the CLI uses, for example when Feldera runs in a
    container.
    """

    redis_url: str
    kafka: KafkaTopic | None = None


def push_tuples(
    pipeline: Pipeline,
    inserts: Iterable[TupleKey],
    deletes: Iterable[TupleKey] = (),
    max_per_write: int = DEFAULT_MAX_TUPLES_PER_WRITE,
) -> None:
    """Insert and delete tuples in one transaction, and wait until every output connector has the result.

    The tuples go in requests of at most `max_per_write` tuples each, deletes
    first, all inside one Feldera transaction. The pipeline computes the
    output only when the transaction commits, and sends it to each connector
    as one batch, so the index and the change feed go from the state before
    the whole change to the state after it. Without the transaction, a reader
    could see part of the change, such as a permission that a later tuple,
    still in flight, revokes.

    The pipeline ignores an insert of a tuple it holds, and a delete of one it
    does not hold.

    Feldera cannot abort a transaction, so if a request fails or the caller is
    interrupted, the transaction still commits, with the requests that the
    pipeline received: an open transaction would block every later write.

    Args:
        pipeline: the running pipeline.
        inserts: the tuples to insert.
        deletes: the tuples to delete.
        max_per_write: the most tuples in one request.

    Raises:
        TupleError: a tuple is malformed.
        StoreError: another transaction is open on the pipeline.
        FelderaAPIError: the pipeline rejected a request.
    """
    updates = [{"delete": key.row()} for key in deletes] + [{"insert": key.row()} for key in inserts]
    if not updates:
        return
    transaction = _start_transaction(pipeline)
    tokens = []
    try:
        for start in range(0, len(updates), max_per_write):
            chunk = updates[start : start + max_per_write]
            tokens.append(pipeline.input_json("tuples", chunk, update_format="insert_delete", wait=False))
    finally:
        pipeline.commit_transaction(
            transaction["transaction_id"], wait=False, incarnation_uuid=transaction["incarnation_uuid"]
        )
    # A completion token completes once the pipeline has processed its
    # request's input, which happens at the commit, and written the output
    # to every connector.
    for token in tokens:
        _wait_for_token(pipeline, token)


def _wait_for_token(pipeline: Pipeline, token: str) -> None:
    """Block until the pipeline has processed the input of a completion token.

    The SDK's `Pipeline.wait_for_token` asks first after 100 ms and then
    waits longer each time, up to 5 s, which delays a write by up to a
    second. This asks after a few milliseconds, and then at least every
    `MAX_TOKEN_POLL_S`.

    Args:
        pipeline: the running pipeline.
        token: the completion token of one input request.
    """
    delay = FIRST_TOKEN_POLL_S
    while not pipeline.client.completion_token_processed(pipeline.name, token):
        time.sleep(delay)
        delay = min(delay * 2, MAX_TOKEN_POLL_S)


def _start_transaction(pipeline: Pipeline) -> dict:
    """Start a transaction on the pipeline.

    Args:
        pipeline: the running pipeline.

    Returns:
        The pipeline's answer, with the `transaction_id` and the
        `incarnation_uuid` to commit the transaction with.

    Raises:
        StoreError: another transaction is open on the pipeline.
        FelderaAPIError: the pipeline failed to start a transaction.
    """
    try:
        return pipeline.start_transaction_response()
    except FelderaAPIError as error:
        if error.error_code != "TransactionInProgress":
            raise
        raise StoreError(
            f"another write to store '{pipeline.name}' is in progress; try again once it finishes. "
            f"If no write is running, one was killed before it committed its transaction; "
            f"commit it with `fda commit-transaction {pipeline.name}`."
        ) from error


class Store:
    """A store: its pipeline and the Redis database that holds its index."""

    def __init__(self, pipeline: Pipeline, index: Index | None) -> None:
        """Wrap an existing store's pipeline; use `create` or `open` to get one.

        Args:
            pipeline: the store's pipeline.
            index: the store's Redis database; None if only tuples will be
                read or written.
        """
        self.pipeline = pipeline
        self._index = index

    @staticmethod
    def create(
        client: FelderaClient,
        name: str,
        model: str,
        index: Index,
        sinks: Sinks,
        profile: CompilationProfile = CompilationProfile.OPTIMIZED,
        workers: int | None = None,
    ) -> Store:
        """Create a store with a model and no tuples, and start its pipeline.

        The pipeline keeps its state in storage, so that the state can grow
        beyond memory.

        Args:
            client: the Feldera instance.
            name: the store's name, which is also its pipeline's name.
            model: the authorization model.
            index: the Redis database for the index; this empties it.
            sinks: where the pipeline sends its output.
            profile: how Feldera compiles the program.
            workers: the pipeline's worker threads; None for Feldera's default.

        Returns:
            The store, with its pipeline running.

        Raises:
            ModelError: the model is invalid.
            StoreError: the store already exists.
            FelderaAPIError: Feldera failed to create or start the pipeline.
        """
        sql = compile_model(model, sinks.redis_url, sinks.kafka)
        if _get_pipeline(client, name) is not None:
            raise StoreError(
                f"store '{name}' already exists; a store's model cannot change, so delete the store to start over"
            )
        builder = PipelineBuilder(
            client,
            name=name,
            sql=sql,
            description=HEADER,
            compilation_profile=profile,
            runtime_config=RuntimeConfig(workers=workers, storage=True),
        )
        try:
            pipeline = builder.create()
            index.clear()
            pipeline.start()
        except BaseException:
            # Leave no half-made store behind, such as one whose program failed to compile.
            failed = _get_pipeline(client, name)
            if failed is not None:
                failed.stop(force=True)
                failed.delete(clear_storage=True)
            raise
        return Store(pipeline, index)

    @staticmethod
    def exists(client: FelderaClient, name: str) -> bool:
        """Report whether Feldera has a pipeline with a name, mini-fga's or not.

        Args:
            client: the Feldera instance.
            name: the pipeline's name.

        Returns:
            True if the pipeline exists.
        """
        return _get_pipeline(client, name) is not None

    @staticmethod
    def open(client: FelderaClient, name: str, index: Index | None = None) -> Store:
        """Open an existing store.

        Args:
            client: the Feldera instance.
            name: the store's name.
            index: the store's Redis database; None if only tuples will be
                read or written.

        Returns:
            The store.

        Raises:
            StoreError: no store has this name, or its pipeline was not
                created by mini-fga.
        """
        pipeline = _get_pipeline(client, name)
        if pipeline is None:
            raise StoreError(f"store '{name}' does not exist")
        if not pipeline.program_code().startswith(HEADER):
            raise StoreError(f"pipeline '{name}' is not a mini-fga store")
        return Store(pipeline, index)

    @property
    def name(self) -> str:
        return self.pipeline.name

    @property
    def index(self) -> Index:
        """The store's Redis database, which deleting the store empties."""
        if self._index is None:
            raise StoreError(f"store '{self.name}' was opened without its Redis database")
        return self._index

    def write(self, tuples: Iterable[TupleKey], max_per_write: int = DEFAULT_MAX_TUPLES_PER_WRITE) -> None:
        """Insert tuples in one transaction and wait until the index reflects them.

        Args:
            tuples: the tuples; the pipeline ignores those it holds.
            max_per_write: the most tuples in one request.
        """
        push_tuples(self.pipeline, tuples, (), max_per_write)

    def delete_tuples(self, tuples: Iterable[TupleKey], max_per_write: int = DEFAULT_MAX_TUPLES_PER_WRITE) -> None:
        """Delete tuples in one transaction and wait until the index reflects the change.

        Args:
            tuples: the tuples; the pipeline ignores those it does not hold.
            max_per_write: the most tuples in one request.
        """
        push_tuples(self.pipeline, (), tuples, max_per_write)

    def delete(self) -> None:
        """Stop and delete the pipeline, and empty the Redis database."""
        index = self.index
        self.pipeline.stop(force=True)
        self.pipeline.delete(clear_storage=True)
        index.clear()


def _get_pipeline(client: FelderaClient, name: str) -> Pipeline | None:
    """Return the pipeline with this name, or None if there is none."""
    # Pipeline.get returns None for any error but a missing pipeline, so ask
    # the client first, which raises every error.
    try:
        client.get_pipeline(name, PipelineFieldSelector.STATUS)
    except FelderaAPIError as error:
        if error.error_code == "UnknownPipelineName":
            return None
        raise
    return Pipeline.get(name, client)
