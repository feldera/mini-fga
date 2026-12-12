# mini-fga

A small, end-to-end fine-grained authorization (FGA) system built with
[Feldera](https://www.feldera.com). It compiles an authorization model written
in a subset of the [OpenFGA](https://openfga.dev) modeling language to a
Feldera SQL program. The program computes every permission that the model
and the relationship tuples imply, and keeps an index of them in Redis up to
date as tuples change. A check is then a Redis lookup. Optionally, every change to the permissions also goes to a Kafka
topic, for systems that keep their own copy, such as a search index.

The `mini-fga` command line follows the commands of OpenFGA's `fga` CLI.

## Architecture

Feldera keeps the index fresh, and agents read only Redis. The application
writes tuples to a Feldera pipeline, which writes one Redis key per permission
and, optionally, every relationship change to a Kafka topic. An agent or a
search service checks permissions with one Redis `MGET`:

```text
┌───────────────────────────────┐            ┌───────────────────────────────────┐
│          Application          │            │      Agent or search service      │
└───────────────┬───────────────┘            └─────────────────┬─────────────────┘
                │ tuple writes                                 │ check: MGET
                ▼                                              ▼
┌───────────────────────────────┐            ┌───────────────────────────────────┐
│        Feldera pipeline       │  SET, DEL  │               Redis               │
│                               ├───────────►│                                   │
│ tuples table, relation views, │            │ one key per permission, such as   │
│ relationships, permissions    │            │ document:roadmap#viewer@user:anne │
└───────────────┬───────────────┘            └───────────────────────────────────┘
                │ relationship changes
                ▼
┌───────────────────────────────┐
│          Kafka topic          │
└───────────────────────────────┘
```

[docs/compiler.md](docs/compiler.md) describes how the compiler translates a
model to SQL.

## Quick start

You need a Feldera instance (see the
[Feldera docs](https://docs.feldera.com/get-started)), a Redis server, and
[uv](https://docs.astral.sh/uv/).

```sh
uv tool install .          # or prefix each command with `uv run`
export FELDERA_HOST=http://localhost:8080 MINIFGA_REDIS=redis://localhost:6379/0

# Create the store `drive` from a store file: its model and tuples.
mini-fga store import --file tests/data/drive.fga.yaml

# Which of these documents may the summarizer agent read?
mini-fga query check agent:summarizer can_read document:roadmap document:budget

# Block it from the whole product folder; the answer changes at once.
mini-fga tuple write --store-id drive agent:summarizer blocked folder:product
mini-fga query check agent:summarizer can_read document:roadmap
```

`tuple write` and `tuple delete` return once Redis reflects the change.

## Commands

Each command is similar to the `fga` command of the same name. U is a user,
R a relation, O an object, T a type, N a store name, M a model file, S a
store file and F a tuple file.

| Command | Notes |
|---|---|
| `store create --name N --model M` | Creates and starts the pipeline N; `--model` is required. |
| `store import --file S` | Creates the store, named by `--store-id` or by the file, and writes its tuples. |
| `store delete` | Also empties the store's Redis database. |
| `model validate --file M` | Also rejects constructs outside the subset. |
| `model transform --file M --output-format sql` | Prints the SQL program, without connectors. |
| `model test --tests S` | Runs on Feldera, in a temporary pipeline, so it takes tens of seconds. Skips list-objects and list-users assertions, and checks of usersets. |
| `tuple write U R O`, `--file F` | Reads the same file formats as `fga`: `.json`, `.yaml`, `.yml`, `.jsonl`, `.csv`. |
| `tuple delete U R O`, `--file F` | |
| `query check U R O [O ...]` | Checks several objects in one Redis round trip. |

mini-fga does not yet support these `fga` commands:

- `store get`, `store list` and `store export`;
- `model write`, `model get` and `model list` (see "Changing the model");
- `tuple read` and `tuple changes`;
- `query expand`, `query list-objects`, `query list-users` and
  `query list-relations`.

Options, each with an environment variable:

- `--feldera` (`FELDERA_HOST`, default `http://localhost:8080`) and
  `--api-key` (`FELDERA_API_KEY`): the Feldera instance.
- `--redis` (`MINIFGA_REDIS`, default `redis://localhost:6379/0`): the Redis
  database of the store's index. A store empties its database when it is
  created and when it is deleted, so give each store
  a database of its own.
- `--store-id` (`MINIFGA_STORE_ID`): the store, which is the name of its
  Feldera pipeline.

Options of `store create` and `store import` for a new store:

- `--pipeline-redis URL`: the Redis database as the pipeline reaches it, if
  not as `--redis`; for example, `redis://host.docker.internal:6379/0` when
  Feldera runs in Docker and Redis on the host.
- `--kafka-brokers SERVERS --kafka-topic TOPIC`: send the changes to the
  relationships to a Kafka topic (below).
- `--workers N`: the number of worker threads of the pipeline, which keeps
  its state in storage.

Differences from OpenFGA that follow from computing the answers in advance:

- There is no `--contextual-tuple` or `--consistency`.
- A store has one model; there are no model ids.
- Writing a tuple that exists, or deleting one that does not, does nothing,
  where `fga` reports an error for a single tuple.
- Tuples are checked for syntax only. A tuple that the model does not allow,
  such as one with a misspelled relation, is stored and ignored.
- A query about an undefined type or relation answers no, rather than
  reporting an error.

## The index

The index is the materialized view `permissions`, and Feldera's Redis
connector writes it to Redis, one key per row:

| Key | Value | Meaning |
|---|---|---|
| `document:roadmap#viewer@user:anne` | `{"tuple_key": "document:roadmap#viewer@user:anne"}` | user:anne is a viewer of document:roadmap. |

The index holds individual subjects only: a tuple that names a userset,
such as `group:eng#member`, is expanded to the members of the group.

Each write reaches Redis as one `MULTI`/`EXEC` transaction, so checks never
see half of it. Redis holds a transaction's commands in memory until `EXEC`,
and closes a client whose queued commands pass `client-query-buffer-limit`:
1 GB by default, about 7 million changed permissions. Feldera's connector
then drops the change and counts a transport error in the pipeline's
statistics, and the index is incomplete. Before a write that big, such as
the import of a large store, raise the limit:

```sh
redis-cli config set client-query-buffer-limit 32gb
```

## The change feed

With `--kafka-topic`, the view `relationships`, which holds every
relationship between an object and an individual subject, sends each change
to the topic as one JSON message:

```json
{"insert": {"object_type": "document", "object_id": "roadmap", "relation": "can_read", "subject_type": "agent", "subject_id": "summarizer"}}
{"delete": {"object_type": "document", "object_id": "roadmap", "relation": "can_read", "subject_type": "agent", "subject_id": "summarizer"}}
```

A consumer that applies the messages in order, from the start of the topic,
holds the current relationships.

## Changing the model

A store's model cannot change. Changing the program of a running pipeline
while keeping its state needs Feldera Enterprise, which bootstraps the new
program from a checkpoint and recomputes only the views that the change
affects. Feldera Enterprise also scales a pipeline out across several hosts,
for models and data too big for one, and makes it fault tolerant.

## Supported subset of OpenFGA

The compiler accepts models with `schema 1.1` that use:

- direct assignment of types and usersets: `[user, group#member]`;
- computed relations: `owner`;
- relations of related objects: `viewer from parent`;
- `or`, `and`, `but not`, and parentheses.

It rejects wildcards (`user:*`), conditions, and modules. Names must be
lower-case words joined by single underscores, and a relation must not
depend on itself through the right side of `but not`.

## Benchmarks

[`bench/`](bench) compares mini-fga with OpenFGA on one AWS c8g.12xlarge
host (48 Arm Neoverse-V2 cores). Each system ran alone on the same 16 cores:
mini-fga as a Feldera v0.396.0 pipeline with storage enabled, plus Redis 8.0
holding the index in memory only; OpenFGA 1.23.1 with PostgreSQL 18, with
and without its check caches. The load generator ran on 16 other cores of
the host.

The dataset follows the Drive model in
[`tests/data/drive.fga`](tests/data/drive.fga): 1,000,183 tuples across 138
organizations, with nested groups and documents four folders deep, from
which mini-fga derives 59,052,384 permissions. A check request asks whether
a user or agent can read 50 candidate documents: one `BatchCheck` call to
OpenFGA, one `MGET` to Redis. The two systems agreed on all 10,000 checks of
a correctness test.

Checks arrive at a constant rate, and latency counts from each request's
scheduled send time:

| | mini-fga | OpenFGA | OpenFGA, check cache on |
|---|---|---|---|
| latency at 1,000 checks/s, p50 (ms) | 0.08 | 43.9 | 12.0 |
| latency at 1,000 checks/s, p99 (ms) | 0.13 | 49.5 | 22.0 |
| highest throughput (checks/s) | 1,047,728 | 1,082 | 2,038 |

mini-fga pays for the index when the graph changes. Write times are medians
of 5 runs. The bulk load needs a higher `client-query-buffer-limit` in Redis
(see [The index](#the-index)):

| | mini-fga | OpenFGA |
|---|---|---|
| bulk load of 1,000,183 tuples (s) | 345 | 77 |

Batches of new tuples: 80% share a document with a user, 15% add a user to
a team, and 5% block an agent from a folder:

| tuples written | permissions changed | mini-fga (ms) | OpenFGA (ms) |
|---|---|---|---|
| 1 | 51 | 26 | 2.6 |
| 10 | 3,503 | 77 | 5.3 |
| 100 | 21,369 | 181 | 13.9 |
| 1,000 | 221,111 | 1,013 | 36.2 |
| 10,000 | 2,151,527 | 9,064 | 314 |
| 100,000 | 19,795,858 | 109,627 | 4,140 |

Single tuples with a growing fan-out:

| write of 1 tuple | permissions changed | mini-fga (ms) | OpenFGA (ms) |
|---|---|---|---|
| block an agent from a document | 1 | 26 | 3.1 |
| share a folder of 10 documents with a group of 5 users | 110 | 45 | 2.8 |
| share a folder of 100 documents with a group of 50 users | 10,100 | 76 | 3.1 |
| share a folder of 1,000 documents with a group of 500 users | 1,001,000 | 4,402 | 2.8 |

An OpenFGA write only stores its tuples. A mini-fga write returns once Redis
reflects every permission it changes: every write takes at least 25 ms, and
a large one about 4 to 6 µs per changed permission, whatever the number of
tuples. Deleting the tuples again takes about as long as writing them.

To reproduce the runs on an arm64 Ubuntu host:

```sh
python3 bench/generate.py --tuples 1000000 --seed 1 --out ~/fga-data
bench/host_setup.sh
bench/run_host.sh ~/fga-data ~/fga-results
python3 bench/report.py ~/fga-results
```

`run_host.sh` reads its CPU sets, request rates and repeat counts from
environment variables, with the defaults at the top of the script.

## Tests

```sh
uv run pytest
```

The tests in `tests/test_feldera.py` run on Feldera and compare the results
with a reference evaluator. They run when `FELDERA_HOST` names a Feldera
instance. The tests of whole stores also need a Redis database that they may
empty, in `MINIFGA_TEST_REDIS`, and check the Kafka topic when
`MINIFGA_TEST_KAFKA` names a broker:

```sh
FELDERA_HOST=http://localhost:8080 MINIFGA_TEST_REDIS=redis://localhost:6379/15 \
    MINIFGA_TEST_KAFKA=localhost:9092 uv run pytest
```

## License

MIT. See [LICENSE](LICENSE).
