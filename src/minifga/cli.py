"""The mini-fga command line, which follows the commands and arguments of OpenFGA's `fga` CLI.

Writes go to Feldera and reads go to Redis:

    mini-fga store create --name drive --model drive.fga
    mini-fga tuple write --store-id drive user:anne viewer document:roadmap
    mini-fga query check user:anne viewer document:roadmap

Commands print JSON, as `fga` does, except `model transform`, which prints
SQL, and `model test`, which prints a report.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import redis
from feldera import FelderaClient
from feldera.rest.errors import FelderaError

from minifga.compiler import KafkaTopic, compile_model
from minifga.index import Index
from minifga.model import ModelError
from minifga.store import DEFAULT_MAX_TUPLES_PER_WRITE, Sinks, Store, StoreError
from minifga.storetest import format_results, run_tests
from minifga.tuples import TupleError, TupleKey, make_tuple, read_store_file, read_tuple_file

DEFAULT_FELDERA = "http://localhost:8080"
DEFAULT_REDIS = "redis://localhost:6379/0"


def main(argv: list[str] | None = None) -> int:
    """Run one mini-fga command.

    Args:
        argv: the arguments after the program name; None for `sys.argv[1:]`.

    Returns:
        The exit status: 0 on success, 1 on an error or a failed test, 2 on
        invalid arguments.
    """
    parser = _build_parser()
    args = parser.parse_args(argv)
    if (getattr(args, "kafka_brokers", None) is None) != (getattr(args, "kafka_topic", None) is None):
        parser.error("--kafka-brokers and --kafka-topic go together")
    try:
        return args.handler(args)
    except (ModelError, TupleError, StoreError, FelderaError, redis.RedisError, OSError, RuntimeError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


def _print_json(value: Any) -> None:
    print(json.dumps(value, indent=2))


# Connections.


def _client(args: argparse.Namespace) -> FelderaClient:
    return FelderaClient(args.feldera, api_key=args.api_key)


def _store_id(args: argparse.Namespace) -> str:
    if not args.store_id:
        raise StoreError("no store given; pass --store-id or set MINIFGA_STORE_ID")
    return args.store_id


def _open_store(args: argparse.Namespace, with_index: bool = True) -> Store:
    name = _store_id(args)
    return Store.open(_client(args), name, Index(args.redis) if with_index else None)


def _sinks(args: argparse.Namespace) -> Sinks:
    kafka = None
    if args.kafka_topic is not None:
        kafka = KafkaTopic(args.kafka_brokers, args.kafka_topic)
    return Sinks(args.pipeline_redis or args.redis, kafka)


# Commands.


def _store_create(args: argparse.Namespace) -> int:
    model = Path(args.model).read_text()
    store = Store.create(_client(args), args.name, model, Index(args.redis), _sinks(args), workers=args.workers)
    _print_json({"store": {"id": store.name, "name": store.name}})
    return 0


def _store_import(args: argparse.Namespace) -> int:
    store_file = read_store_file(Path(args.file))
    name = args.store_id or store_file.name
    store = Store.create(_client(args), name, store_file.model, Index(args.redis), _sinks(args), workers=args.workers)
    store.write(store_file.tuples, args.max_tuples_per_write)
    _print_json({"store": {"id": store.name, "name": store.name}, "total_count": len(store_file.tuples)})
    return 0


def _store_delete(args: argparse.Namespace) -> int:
    _open_store(args).delete()
    _print_json({})
    return 0


def _model_validate(args: argparse.Namespace) -> int:
    try:
        compile_model(Path(args.file).read_text())
    except ModelError as error:
        _print_json({"is_valid": False, "error": str(error)})
        return 1
    _print_json({"is_valid": True})
    return 0


def _model_transform(args: argparse.Namespace) -> int:
    print(compile_model(Path(args.file).read_text()), end="")
    return 0


def _model_test(args: argparse.Namespace) -> int:
    results = run_tests(_client(args), read_store_file(Path(args.tests)))
    print(format_results(results))
    return 0 if all(r.passed for r in results) else 1


def _tuples_from_args(args: argparse.Namespace) -> list[TupleKey]:
    """Read the tuples that `tuple write` or `tuple delete` names: one on the command line, or a file."""
    given = [args.user, args.relation, args.object]
    if args.file is not None:
        if any(given):
            raise TupleError("pass either a tuple or --file, not both")
        return read_tuple_file(Path(args.file))
    if not all(given):
        raise TupleError("pass a tuple (user, relation and object) or --file")
    return [make_tuple(args.user, args.relation, args.object)]


def _tuple_command(args: argparse.Namespace, apply: Callable[[Store, list[TupleKey], int], None]) -> int:
    tuples = _tuples_from_args(args)
    store = _open_store(args, with_index=False)
    start = time.monotonic()
    apply(store, tuples, args.max_tuples_per_write)
    output: dict[str, Any] = {}
    if args.file is None or not args.hide_imported_tuples:
        output["successful"] = [key.as_dict() for key in tuples]
    if args.file is not None:
        output.update(
            total_count=len(tuples),
            successful_count=len(tuples),
            failed_count=0,
            time_spent=f"{time.monotonic() - start:.3f}s",
        )
    _print_json(output)
    return 0


def _tuple_write(args: argparse.Namespace) -> int:
    return _tuple_command(args, Store.write)


def _tuple_delete(args: argparse.Namespace) -> int:
    return _tuple_command(args, Store.delete_tuples)


def _query_check(args: argparse.Namespace) -> int:
    allowed = Index(args.redis).check(args.user, args.relation, args.objects)
    if len(args.objects) == 1:
        _print_json({"allowed": allowed[0]})
    else:
        _print_json({"results": [{"object": o, "allowed": a} for o, a in zip(args.objects, allowed, strict=True)]})
    return 0


# Arguments.


def _positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def _feldera_options() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(add_help=False)
    group = parser.add_argument_group("Feldera")
    group.add_argument(
        "--feldera",
        default=os.environ.get("FELDERA_HOST", DEFAULT_FELDERA),
        help="Feldera API URL (env FELDERA_HOST; default %(default)s)",
    )
    group.add_argument("--api-key", default=os.environ.get("FELDERA_API_KEY"), help="API key (env FELDERA_API_KEY)")
    return parser


def _redis_options() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument(
        "--redis",
        default=os.environ.get("MINIFGA_REDIS", DEFAULT_REDIS),
        help="the Redis database of the store's index (env MINIFGA_REDIS; default %(default)s); "
        "a store empties its database, so give each store its own",
    )
    return parser


def _store_id_options() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument(
        "--store-id",
        default=os.environ.get("MINIFGA_STORE_ID"),
        help="the store, which is the name of its Feldera pipeline (env MINIFGA_STORE_ID)",
    )
    return parser


def _sink_options() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(add_help=False)
    group = parser.add_argument_group("options of a new store")
    group.add_argument(
        "--pipeline-redis",
        metavar="URL",
        help="the Redis database as the Feldera pipeline reaches it, if not as --redis, "
        "such as redis://host.docker.internal:6379/0 for Feldera in Docker",
    )
    group.add_argument("--kafka-brokers", metavar="SERVERS", help="Kafka bootstrap servers for --kafka-topic")
    group.add_argument(
        "--kafka-topic",
        metavar="TOPIC",
        help="send every change to the relationships to this Kafka topic, one JSON message per change",
    )
    group.add_argument(
        "--workers",
        type=_positive_int,
        help="the pipeline's worker threads (default: Feldera's default)",
    )
    return parser


def _write_options() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument(
        "--max-tuples-per-write",
        type=_positive_int,
        default=DEFAULT_MAX_TUPLES_PER_WRITE,
        help="the most tuples in one request to Feldera (default %(default)s)",
    )
    return parser


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mini-fga",
        description="A fine-grained authorization system built with Feldera, with the commands of OpenFGA's fga CLI.",
    )
    groups = parser.add_subparsers(title="commands", required=True, metavar="{store,model,tuple,query}")
    feldera, redis_db, store_id, sinks, writes = (
        _feldera_options(),
        _redis_options(),
        _store_id_options(),
        _sink_options(),
        _write_options(),
    )

    store = groups.add_parser("store", help="create, import and delete stores").add_subparsers(
        title="commands", required=True
    )
    create = store.add_parser(
        "create",
        parents=[feldera, redis_db, sinks],
        help="create a store from a model and start its pipeline",
    )
    create.add_argument("--name", required=True, help="the store's name, which becomes its pipeline's name")
    create.add_argument("--model", required=True, help="the model file (.fga)")
    create.set_defaults(handler=_store_create)

    import_ = store.add_parser(
        "import",
        parents=[feldera, redis_db, store_id, sinks, writes],
        help="create a store from a store file (.fga.yaml) and write its tuples; the store is named "
        "--store-id, or else the file's name field",
    )
    import_.add_argument("--file", required=True, help="the store file")
    import_.set_defaults(handler=_store_import)

    delete = store.add_parser(
        "delete", parents=[feldera, redis_db, store_id], help="delete a store and empty its Redis database"
    )
    delete.set_defaults(handler=_store_delete)

    model = groups.add_parser("model", help="validate, transform and test models").add_subparsers(
        title="commands", required=True
    )

    validate = model.add_parser("validate", help="check that a model is valid and in the supported subset")
    validate.add_argument("--file", required=True, help="the model file (.fga)")
    validate.set_defaults(handler=_model_validate)

    transform = model.add_parser("transform", help="print the Feldera SQL program of a model, without connectors")
    transform.add_argument("--file", required=True, help="the model file (.fga)")
    transform.add_argument("--output-format", choices=["sql"], default="sql", help="the output format")
    transform.set_defaults(handler=_model_transform)

    test = model.add_parser(
        "test", parents=[feldera], help="run the tests of a store file on Feldera, in a temporary pipeline"
    )
    test.add_argument("--tests", required=True, help="the store file (.fga.yaml)")
    test.set_defaults(handler=_model_test)

    tuple_ = groups.add_parser("tuple", help="write and delete relationship tuples").add_subparsers(
        title="commands", required=True
    )
    for name, handler, verb in (("write", _tuple_write, "write"), ("delete", _tuple_delete, "delete")):
        command = tuple_.add_parser(
            name,
            parents=[feldera, store_id, writes],
            help=f"{verb} one tuple, or the tuples of a file, and wait until the index reflects the change",
        )
        command.add_argument("user", nargs="?", help="the user, such as user:anne or group:eng#member")
        command.add_argument("relation", nargs="?", help="the relation, such as viewer")
        command.add_argument("object", nargs="?", help="the object, such as document:roadmap")
        command.add_argument("--file", help="a tuple file: .json, .yaml, .yml, .jsonl or .csv")
        command.add_argument(
            "--hide-imported-tuples", action="store_true", help="with --file, do not list the tuples in the output"
        )
        command.set_defaults(handler=handler)

    query = groups.add_parser("query", help="look up permissions in the index").add_subparsers(
        title="commands", required=True
    )
    check = query.add_parser(
        "check", parents=[redis_db], help="check whether a user has a relation with each of one or more objects"
    )
    check.add_argument("user", help="an individual user, such as user:anne")
    check.add_argument("relation", help="the relation, such as viewer")
    check.add_argument("objects", nargs="+", metavar="object", help="the objects, such as document:roadmap")
    check.set_defaults(handler=_query_check)

    return parser
