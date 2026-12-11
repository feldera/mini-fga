"""End-to-end tests on a Feldera instance, with the reference evaluator as the oracle.

The tests run when FELDERA_HOST names a Feldera instance. The tests of a
whole store also need a Redis database that they may empty, named by
MINIFGA_TEST_REDIS, such as redis://localhost:6379/15. When
MINIFGA_TEST_KAFKA names a Kafka broker, they also check the topic that
receives the changes to the relationships.
"""

from __future__ import annotations

import dataclasses
import json
import os
import random
import uuid
from collections import Counter
from pathlib import Path

import pytest
from feldera import FelderaClient, PipelineBuilder
from feldera.enums import CompilationProfile
from reference import Tuple, expected_permissions, random_tuples

from minifga import KafkaTopic, compile_model
from minifga.cli import main
from minifga.index import Index
from minifga.parser import parse_model
from minifga.store import Sinks, Store, StoreError
from minifga.storetest import run_tests
from minifga.tuples import TUPLE_COLUMNS, CheckTest, TupleKey, read_store_file

FELDERA_HOST = os.environ.get("FELDERA_HOST")
REDIS = os.environ.get("MINIFGA_TEST_REDIS")
KAFKA = os.environ.get("MINIFGA_TEST_KAFKA")
DATA = Path(__file__).parent / "data"
IDS = ["a", "b", "c", "d"]
ROUNDS = 6
INSERTS_PER_ROUND = 40

pytestmark = pytest.mark.skipif(not FELDERA_HOST, reason="FELDERA_HOST is not set")
needs_redis = pytest.mark.skipif(not REDIS, reason="MINIFGA_TEST_REDIS is not set")


def _key(row: Tuple) -> TupleKey:
    return TupleKey.from_row(dict(zip(TUPLE_COLUMNS, row, strict=True)))


def _rounds(model_text: str, seed: str):
    """Yield random rounds of tuple changes: (inserts, deletes, the tuples after the round)."""
    model = parse_model(model_text)
    rng = random.Random(seed)
    live: set[Tuple] = set()
    for _ in range(ROUNDS):
        deletes = set(rng.sample(sorted(live), len(live) // 3))
        inserts = random_tuples(model, IDS, INSERTS_PER_ROUND, rng) - live
        live = (live - deletes) | inserts
        yield inserts, deletes, live


@pytest.mark.parametrize("model_file", ["drive.fga", "projects.fga"])
def test_views_match_reference(model_file: str) -> None:
    text = (DATA / model_file).read_text()
    model = parse_model(text)
    pipeline = PipelineBuilder(
        FelderaClient(FELDERA_HOST),
        name=f"minifga-test-{Path(model_file).stem}",
        sql=compile_model(text),
        compilation_profile=CompilationProfile.UNOPTIMIZED,
    ).create_or_replace()
    pipeline.start()
    try:
        for number, (inserts, deletes, live) in enumerate(_rounds(text, model_file)):
            updates = [{"delete": _key(t).row()} for t in sorted(deletes)]
            updates += [{"insert": _key(t).row()} for t in sorted(inserts)]
            pipeline.input_json("tuples", updates, update_format="insert_delete")

            actual = {row["tuple_key"] for row in pipeline.query("SELECT tuple_key FROM permissions")}
            expected = expected_permissions(model, live, IDS)
            assert actual == expected, (
                f"round {number}: missing {sorted(expected - actual)[:10]}, unexpected {sorted(actual - expected)[:10]}"
            )
    finally:
        pipeline.stop(force=True)
        pipeline.delete(clear_storage=True)


def _assert_index_matches(index: Index, model_text: str, live: set[Tuple], label: str) -> None:
    """Compare the Redis database, key by key and through the lookups, with the reference."""
    model = parse_model(model_text)
    expected = expected_permissions(model, live, IDS)
    assert set(index.redis.keys("*")) == expected, label
    users = [f"{t}:{i}" for t in model.types for i in IDS]
    for user in users:
        for type_def in model.types.values():
            objects = [f"{type_def.name}:{i}" for i in IDS]
            for relation in type_def.relations:
                allowed = index.check(user, relation, objects)
                assert allowed == [f"{o}#{relation}@{user}" in expected for o in objects], label


def _read_topic(topic: str, start: int, count: int) -> list[dict]:
    """Read `count` messages of a one-partition topic, from offset `start`."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": f"minifga-test-{uuid.uuid4()}"})
    try:
        assert len(consumer.list_topics(topic, timeout=10).topics[topic].partitions) == 1
        consumer.assign([TopicPartition(topic, 0, start)])
        messages = []
        while len(messages) < count:
            message = consumer.poll(10)
            assert message is not None, f"read {len(messages)} of {count} messages"
            assert message.error() is None, message.error()
            messages.append(json.loads(message.value()))
        return messages
    finally:
        consumer.close()


def _topic_end(topic: str) -> int:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": f"minifga-test-{uuid.uuid4()}"})
    try:
        return consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)[1]
    finally:
        consumer.close()


def _change(message: dict) -> tuple[str, str]:
    """Decode a message of the topic into its operation, insert or delete, and its relationship's key."""
    (operation, row), *_ = message.items()
    obj = f"{row['object_type']}:{row['object_id']}"
    return operation, f"{obj}#{row['relation']}@{row['subject_type']}:{row['subject_id']}"


def _net_relationships(messages: list[dict]) -> set[str]:
    """Apply a list of changes to an empty set of relationships, as a consumer of the topic would."""
    weights: Counter[str] = Counter()
    for operation, key in map(_change, messages):
        weights[key] += 1 if operation == "insert" else -1
    assert set(weights.values()) <= {0, 1}, "a relationship was inserted twice or deleted before its insert"
    return {key for key, weight in weights.items() if weight == 1}


def _read_one_write(topic: str, offset: int, before: set[str], after: set[str], label: str) -> int:
    """Check that the topic, from `offset`, holds the change from `before` to `after` and nothing else.

    A write that the pipeline applied in several steps could also send a
    change and its reversal, such as a relationship that one request grants
    and a later one revokes; the next call, or the caller's check of the
    topic's end, sees the extra messages.

    Args:
        topic: the topic.
        offset: where the write's messages start.
        before: the relationships before the write.
        after: the relationships after it.
        label: names the write in a failure.

    Returns:
        The offset after the write's messages.
    """
    expected = sorted([("delete", key) for key in before - after] + [("insert", key) for key in after - before])
    if expected:
        assert sorted(map(_change, _read_topic(topic, offset, len(expected)))) == expected, label
    return offset + len(expected)


@needs_redis
def test_store_keeps_index_fresh() -> None:
    text = (DATA / "drive.fga").read_text()
    topic = f"minifga-test-{uuid.uuid4().hex[:8]}"
    kafka = KafkaTopic(KAFKA, topic) if KAFKA else None
    client = FelderaClient(FELDERA_HOST)
    index = Index(REDIS)
    name = "minifga-test-store"
    if Store.exists(client, name):
        Store.open(client, name, index).delete()
    store = Store.create(client, name, text, index, Sinks(REDIS, kafka), CompilationProfile.UNOPTIMIZED)
    try:
        assert store.pipeline.runtime_config().storage, "the pipeline keeps its state in storage"
        with pytest.raises(StoreError, match="model cannot change"):
            Store.create(client, name, text, index, Sinks(REDIS, kafka))
        model = parse_model(text)
        live: set[Tuple] = set()
        offset = 0
        for number, (inserts, deletes, after) in enumerate(_rounds(text, "store")):
            # Many small requests: each write still reaches the index and the
            # topic as one change.
            store.delete_tuples(sorted(_key(t) for t in deletes), max_per_write=7)
            store.write(sorted(_key(t) for t in inserts), max_per_write=7)
            _assert_index_matches(index, text, after, f"round {number}")
            if kafka:
                kept = live - deletes
                relationships = [expected_permissions(model, tuples, IDS) for tuples in (live, kept, after)]
                offset = _read_one_write(topic, offset, *relationships[0:2], f"round {number} delete")
                offset = _read_one_write(topic, offset, *relationships[1:3], f"round {number} write")
            live = after

        if kafka:
            assert _topic_end(topic) == offset, "the topic holds changes that the writes did not make"
            # A consumer that applies the whole topic holds the current relationships.
            assert _net_relationships(_read_topic(topic, 0, offset)) == expected_permissions(model, live, IDS)
    finally:
        store.delete()
    assert not Store.exists(client, name)
    assert index.redis.dbsize() == 0


def test_model_test_reports_passes_and_failures() -> None:
    store_file = read_store_file(DATA / "drive.fga.yaml")
    first = store_file.tests[0]
    check = first.checks[0]
    wrong = CheckTest(check.user, check.object, {"owner": True})
    broken = dataclasses.replace(first, name="broken", checks=[wrong])
    store_file = dataclasses.replace(store_file, tests=[*store_file.tests, broken])

    results = run_tests(FelderaClient(FELDERA_HOST), store_file)
    assert [r.passed for r in results] == [True, True, False]
    assert [len(r.checks) for r in results] == [17, 4, 1]
    assert results[2].checks[0].query == "Check(user=user:anne, relation=owner, object=document:roadmap)"


@needs_redis
def test_command_line(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    name = "minifga-test-cli"
    common = ["--feldera", FELDERA_HOST, "--store-id", name]

    def run(*argv: str, redis: bool = True) -> dict:
        assert main([*argv, *common, *(["--redis", REDIS] if redis else [])]) == 0
        return json.loads(capsys.readouterr().out)

    client = FelderaClient(FELDERA_HOST)
    if Store.exists(client, name):
        Store.open(client, name, Index(REDIS)).delete()
    assert run("store", "import", "--file", str(DATA / "drive.fga.yaml"))["total_count"] == 8
    try:
        check = ["query", "check", "agent:summarizer", "can_read", "document:roadmap", "document:budget"]
        assert main([*check, "--redis", REDIS]) == 0
        assert [r["allowed"] for r in json.loads(capsys.readouterr().out)["results"]] == [True, False]
        check_roadmap = ["query", "check", "agent:summarizer", "can_read", "document:roadmap", "--redis", REDIS]

        blocked = tmp_path / "blocked.csv"
        blocked.write_text(
            "user_type,user_id,relation,object_type,object_id\nagent,summarizer,blocked,folder,product\n"
        )
        written = run("tuple", "write", "--file", str(blocked), "--hide-imported-tuples", redis=False)
        assert (written["successful_count"], "successful" in written) == (1, False)
        assert main(check_roadmap) == 0
        assert json.loads(capsys.readouterr().out) == {"allowed": False}

        assert run("tuple", "delete", "agent:summarizer", "blocked", "folder:product", redis=False) == {
            "successful": [{"user": "agent:summarizer", "relation": "blocked", "object": "folder:product"}]
        }
        assert main(check_roadmap) == 0
        assert json.loads(capsys.readouterr().out) == {"allowed": True}
    finally:
        assert run("store", "delete") == {}
