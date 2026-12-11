"""Run the benchmark's load, correctness-gate and write experiments on mini-fga or OpenFGA.

Both engines read the same dataset, which `bench/generate.py` writes ahead of
time:

- `load` writes `base.jsonl` into a new store and measures the time, the
  CPU and the size of the result (experiment E1);
- `gate` answers the checks of `checks/gate.jsonl` and saves the answers, so
  that `compare` can check that the engines agree;
- `writes` writes and then deletes each file of `writes/` (E4a) and
  `fanout/` (E4b), several times in shuffled order, and measures how long
  each takes to reach the point where checks see it.

For mini-fga a write is done when the index in Redis reflects it, which is
when `Store.write` returns. For OpenFGA, checks see a write as soon as the
Write API returns, so its time is the time of the Write calls.

Results go to one JSON file per phase in the output directory.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import requests

REPO = Path(__file__).resolve().parent.parent
MODEL = REPO / "tests" / "data" / "drive.fga"
GATE_BATCH = 50
"""Checks per request when the gate asks OpenFGA, its default limit."""


def read_jsonl(path: Path) -> Iterator[dict]:
    """Yield the rows of a JSON-lines file."""
    with path.open() as rows:
        for line in rows:
            if line.strip():
                yield json.loads(line)


def process_cpu_seconds(pid: int) -> float:
    """Return the CPU time, user and system, that a process and its threads have used.

    Args:
        pid: the process.

    Returns:
        The CPU time (s).
    """
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    ticks = os.sysconf("SC_CLK_TCK")
    return (int(fields[11]) + int(fields[12])) / ticks


def thread_cpu_seconds(pid: int) -> dict[str, float]:
    """Return the CPU time that a Feldera pipeline's threads have used, by kind of thread.

    Foreground threads, named `dbsp-worker-N`, run the circuit's steps;
    background threads, named `merger-N`, merge the batches of its
    integrals; the rest do I/O and serve the HTTP API.

    Args:
        pid: the pipeline process.

    Returns:
        The CPU time (s) of each kind: foreground, background and other.
    """
    ticks = os.sysconf("SC_CLK_TCK")
    totals = {"foreground": 0.0, "background": 0.0, "other": 0.0}
    for task in Path(f"/proc/{pid}/task").iterdir():
        try:
            stat = (task / "stat").read_text()
        except FileNotFoundError:
            continue
        name = stat[stat.index("(") + 1 : stat.rindex(")")]
        fields = stat.rsplit(")", 1)[1].split()
        seconds = (int(fields[11]) + int(fields[12])) / ticks
        kind = (
            "foreground" if name.startswith("dbsp-worker") else "background" if name.startswith("merger") else "other"
        )
        totals[kind] += seconds
    return totals


def find_pipeline_process() -> int | None:
    """Return the process that runs a Feldera pipeline on this host, or None.

    The process is the one with a thread named `dbsp-worker-0`; the benchmark
    runs one pipeline at a time.
    """
    proc = Path("/proc")
    if not proc.exists():
        return None
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            names = [(task / "comm").read_text().strip() for task in (entry / "task").iterdir()]
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue
        if "dbsp-worker-0" in names:
            return int(entry.name)
    return None


def cgroup_cpu_seconds(cgroup: str) -> float:
    """Return the CPU time that every process of a cgroup has used.

    Args:
        cgroup: the cgroup's path under /sys/fs/cgroup, such as
            `system.slice/postgresql@18-main.service`.

    Returns:
        The CPU time (s).
    """
    for line in Path(f"/sys/fs/cgroup/{cgroup}/cpu.stat").read_text().splitlines():
        name, value = line.split()
        if name == "usage_usec":
            return int(value) / 1e6
    raise RuntimeError(f"no usage_usec in the cpu.stat of {cgroup}")


@dataclass
class Timing:
    """One timed operation: what it did, how long it took, and the CPU it used."""

    name: str
    seconds: float
    cpu: dict[str, float]
    extra: dict[str, Any]


class Engine:
    """What the experiments need from an engine."""

    name = ""

    def create(self) -> None:
        """Create an empty store with the `drive` model."""
        raise NotImplementedError

    def attach(self, out: Path) -> None:
        """Use the store that an earlier run, with `--keep`, left behind."""
        raise NotImplementedError

    def write(self, rows: list[dict]) -> None:
        """Insert tuples; return once checks see them."""
        raise NotImplementedError

    def delete(self, rows: list[dict]) -> None:
        """Delete tuples; return once checks see the change."""
        raise NotImplementedError

    def check(self, checks: list[dict]) -> list[bool]:
        """Answer single checks, each {user, relation, object}."""
        raise NotImplementedError

    def cpu(self) -> dict[str, float]:
        """Return the CPU seconds that each component has used so far."""
        raise NotImplementedError

    def size(self) -> dict[str, Any]:
        """Describe the size of the store and its index."""
        raise NotImplementedError

    def counters(self) -> dict[str, Any]:
        """Return counters whose change over an operation describes its work."""
        return {}

    def destroy(self) -> None:
        """Delete the store."""
        raise NotImplementedError


class MiniFga(Engine):
    """mini-fga: a Feldera pipeline that keeps the permissions index in Redis."""

    name = "minifga"

    def __init__(self, feldera: str, redis_url: str, workers: int, store: str) -> None:
        from feldera import FelderaClient

        from minifga.index import Index

        self.client = FelderaClient(feldera)
        self.index = Index(redis_url)
        self.redis_url = redis_url
        self.workers = workers
        self.store_name = store
        self.store = None

    def create(self) -> None:
        from minifga.store import Sinks, Store

        if Store.exists(self.client, self.store_name):
            Store.open(self.client, self.store_name, self.index).delete()
        self.store = Store.create(
            self.client,
            self.store_name,
            MODEL.read_text(),
            self.index,
            Sinks(self.redis_url),
            workers=self.workers,
        )

    def attach(self, out: Path) -> None:
        from minifga.store import Store

        self.store = Store.open(self.client, self.store_name, self.index)

    @staticmethod
    def _keys(rows: list[dict]) -> list:
        from minifga.tuples import make_tuple

        return [make_tuple(r["user"], r["relation"], r["object"]) for r in rows]

    def write(self, rows: list[dict]) -> None:
        self.store.write(self._keys(rows))

    def delete(self, rows: list[dict]) -> None:
        self.store.delete_tuples(self._keys(rows))

    def check(self, checks: list[dict]) -> list[bool]:
        pipe = self.index.redis.pipeline(transaction=False)
        for c in checks:
            pipe.exists(f"{c['object']}#{c['relation']}@{c['user']}")
        return [bool(found) for found in pipe.execute()]

    def _stats(self) -> dict:
        return self.client.get_pipeline_stats(self.store_name)

    def cpu(self) -> dict[str, float]:
        info = self.index.redis.info("cpu")
        cpu = {
            "feldera": self._stats()["global_metrics"]["cpu_msecs"] / 1000,
            "redis": info["used_cpu_user"] + info["used_cpu_sys"],
        }
        pid = find_pipeline_process()
        if pid is not None:
            for kind, seconds in thread_cpu_seconds(pid).items():
                cpu[f"feldera_{kind}"] = seconds
        return cpu

    def size(self) -> dict[str, Any]:
        metrics = self._stats()["global_metrics"]
        memory = self.index.redis.info("memory")
        return {
            "index_keys": self.index.redis.dbsize(),
            "redis_used_memory_bytes": memory["used_memory"],
            "feldera_rss_bytes": metrics["rss_bytes"],
            "feldera_storage_bytes": metrics["storage_bytes"],
        }

    def counters(self) -> dict[str, Any]:
        outputs = self._stats().get("outputs") or []
        index_outputs = [o for o in outputs if o["endpoint_name"].startswith("permissions")]
        written = sum(o["metrics"]["transmitted_records"] for o in index_outputs)
        errors = sum(o["metrics"]["num_transport_errors"] for o in index_outputs)
        return {"index_changes": written, "index_errors": errors}

    def destroy(self) -> None:
        from minifga.store import Store

        if self.store is None and Store.exists(self.client, self.store_name):
            self.store = Store.open(self.client, self.store_name, self.index)
        if self.store is not None:
            self.store.delete()
            self.store = None


class OpenFga(Engine):
    """OpenFGA, through its HTTP API, with Postgres as its datastore."""

    name = "openfga"

    def __init__(self, url: str, fga_cli: str, parallel: int, pid: int | None, postgres_cgroup: str | None) -> None:
        self.url = url.rstrip("/")
        self.fga_cli = fga_cli
        self.parallel = parallel
        self.pid = pid
        self.postgres_cgroup = postgres_cgroup
        self.session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=parallel, pool_maxsize=parallel)
        self.session.mount("http://", adapter)
        self.store_id = ""
        self.model_id = ""

    def _post(self, path: str, body: dict) -> dict:
        response = self.session.post(f"{self.url}{path}", json=body, timeout=600)
        if not response.ok:
            raise RuntimeError(f"OpenFGA {path}: {response.status_code} {response.text[:500]}")
        return response.json()

    def create(self) -> None:
        model = subprocess.run(
            [self.fga_cli, "model", "transform", "--file", str(MODEL)], capture_output=True, text=True, check=True
        ).stdout
        self.store_id = self._post("/stores", {"name": "bench"})["id"]
        self.model_id = self._post(f"/stores/{self.store_id}/authorization-models", json.loads(model))[
            "authorization_model_id"
        ]

    def attach(self, out: Path) -> None:
        ids = json.loads((out / "openfga-store.json").read_text())
        self.store_id, self.model_id = ids["store_id"], ids["model_id"]

    def _write_calls(self, rows: list[dict], key: str) -> None:
        # The Write API takes at most 100 tuples per call, by default.
        chunks = [rows[i : i + 100] for i in range(0, len(rows), 100)]
        body = lambda chunk: {key: {"tuple_keys": chunk}, "authorization_model_id": self.model_id}  # noqa: E731
        path = f"/stores/{self.store_id}/write"
        with ThreadPoolExecutor(self.parallel) as pool:
            for _ in pool.map(lambda chunk: self._post(path, body(chunk)), chunks):
                pass

    def write(self, rows: list[dict]) -> None:
        self._write_calls(rows, "writes")

    def delete(self, rows: list[dict]) -> None:
        self._write_calls(rows, "deletes")

    def check(self, checks: list[dict]) -> list[bool]:
        answers: list[bool] = []
        path = f"/stores/{self.store_id}/batch-check"
        for start in range(0, len(checks), GATE_BATCH):
            batch = checks[start : start + GATE_BATCH]
            body = {
                "authorization_model_id": self.model_id,
                "checks": [{"tuple_key": c, "correlation_id": str(i)} for i, c in enumerate(batch)],
            }
            result = self._post(path, body)["result"]
            for i in range(len(batch)):
                entry = result[str(i)]
                if "error" in entry:
                    raise RuntimeError(f"OpenFGA check {batch[i]}: {entry['error']}")
                answers.append(bool(entry.get("allowed")))
        return answers

    def cpu(self) -> dict[str, float]:
        cpu = {}
        if self.pid is not None:
            cpu["openfga"] = process_cpu_seconds(self.pid)
        if self.postgres_cgroup is not None:
            cpu["postgres"] = cgroup_cpu_seconds(self.postgres_cgroup)
        return cpu

    def size(self) -> dict[str, Any]:
        query = "SELECT pg_database_size('openfga'), (SELECT count(*) FROM tuple)"
        out = subprocess.run(["psql", "-At", "-d", "openfga", "-c", query], capture_output=True, text=True)
        if out.returncode != 0:
            return {"error": out.stderr.strip()}
        database, tuples = out.stdout.strip().split("|")
        return {"postgres_database_bytes": int(database), "tuples": int(tuples)}

    def destroy(self) -> None:
        if self.store_id:
            self.session.delete(f"{self.url}/stores/{self.store_id}", timeout=60)


def timed(engine: Engine, name: str, action: Callable[[], None], extra: dict | None = None) -> Timing:
    """Run an action and measure its wall time, the CPU of each component, and the engine's counters."""
    cpu_before, counters_before = engine.cpu(), engine.counters()
    start = time.monotonic()
    action()
    seconds = time.monotonic() - start
    cpu_after, counters_after = engine.cpu(), engine.counters()
    cpu = {k: round(cpu_after[k] - cpu_before[k], 3) for k in cpu_after if k in cpu_before}
    counted = {k: counters_after[k] - counters_before[k] for k in counters_after}
    if counted.get("index_errors"):
        # Feldera's Redis connector drops a batch that Redis refuses, so the
        # index no longer matches the tuples; nothing measured after is valid.
        raise RuntimeError(f"{name}: the Redis connector failed {counted['index_errors']} times; see Redis's log")
    return Timing(name, round(seconds, 6), cpu, {**(extra or {}), **counted})


def phase_load(engine: Engine, data: Path) -> dict:
    """Create the store and write the base tuples (E1)."""
    start = time.monotonic()
    engine.create()
    create_seconds = time.monotonic() - start
    rows = list(read_jsonl(data / "base.jsonl"))
    timing = timed(engine, "load", lambda: engine.write(rows), {"tuples": len(rows)})
    size = engine.size()
    # Into an empty store, every change the connector sent is a new key.
    if "index_keys" in size and size["index_keys"] != timing.extra["index_changes"]:
        raise RuntimeError(f"Redis holds {size['index_keys']} keys, but Feldera sent {timing.extra['index_changes']}")
    return {"create_seconds": round(create_seconds, 3), "load": timing.__dict__, "size": size}


def phase_gate(engine: Engine, data: Path, out: Path) -> dict:
    """Answer the gate's checks and save the answers, one per line."""
    checks = list(read_jsonl(data / "checks" / "gate.jsonl"))
    start = time.monotonic()
    answers = engine.check(checks)
    seconds = time.monotonic() - start
    (out / f"gate-{engine.name}.jsonl").write_text("".join(json.dumps(a) + "\n" for a in answers))
    return {"checks": len(checks), "allowed": sum(answers), "seconds": round(seconds, 3)}


def phase_writes(engine: Engine, data: Path, repeats: int, seed: int) -> dict:
    """Write and delete every change file, `repeats` times in shuffled order (E4a and E4b)."""
    manifest = json.loads((data / "manifest.json").read_text())
    names = sorted(n for n in manifest["files"] if n.startswith(("writes/", "fanout/")))
    files = {n: list(read_jsonl(data / n)) for n in names}
    rng = random.Random(seed)
    results = []
    for repeat in range(repeats):
        order = names[:]
        rng.shuffle(order)
        for name in order:
            rows = files[name]
            extra = {"file": name, "tuples": len(rows), "repeat": repeat}
            results.append(timed(engine, "write", lambda rows=rows: engine.write(rows), extra).__dict__)
            results.append(timed(engine, "delete", lambda rows=rows: engine.delete(rows), extra).__dict__)
            print(
                f"{engine.name} {name} repeat {repeat}: write {results[-2]['seconds']:.3f} s, "
                f"delete {results[-1]['seconds']:.3f} s",
                file=sys.stderr,
                flush=True,
            )
    return {"repeats": repeats, "operations": results}


def compare(out: Path) -> dict:
    """Compare the gate answers of the two engines, which must agree on every check."""
    first = (out / "gate-minifga.jsonl").read_text().split()
    second = (out / "gate-openfga.jsonl").read_text().split()
    if len(first) != len(second):
        raise SystemExit(f"the engines answered {len(first)} and {len(second)} checks")
    mismatches = [i for i, (a, b) in enumerate(zip(first, second, strict=True)) if a != b]
    return {"checks": len(first), "mismatches": len(mismatches), "first_mismatches": mismatches[:20]}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("engine", choices=["minifga", "openfga", "compare"])
    parser.add_argument("--data", type=Path, help="the dataset directory")
    parser.add_argument("--out", type=Path, required=True, help="the results directory")
    parser.add_argument(
        "--phases",
        default="load,gate,writes",
        help="comma-separated phases to run, in order: load, gate, writes, delete (of a store kept with --keep)",
    )
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--seed", type=int, default=1, help="the seed of the order of the change files")
    parser.add_argument("--keep", action="store_true", help="keep the store when done, for the check load test")
    group = parser.add_argument_group("mini-fga")
    group.add_argument("--feldera", default="http://127.0.0.1:8080")
    group.add_argument("--redis", default="redis://127.0.0.1:6379/0")
    group.add_argument("--workers", type=int, default=16)
    group.add_argument("--store", default="fga-bench")
    group = parser.add_argument_group("OpenFGA")
    group.add_argument("--openfga", default="http://127.0.0.1:8081")
    group.add_argument("--fga-cli", default="fga")
    group.add_argument("--parallel", type=int, default=16, help="concurrent Write calls")
    group.add_argument("--openfga-pid", type=int, help="the OpenFGA server process, for its CPU time")
    group.add_argument("--postgres-cgroup", help="the Postgres service's cgroup, for its CPU time")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    if args.engine == "compare":
        result = compare(args.out)
        (args.out / "compare.json").write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result))
        sys.exit(1 if result["mismatches"] else 0)

    if args.engine == "minifga":
        engine: Engine = MiniFga(args.feldera, args.redis, args.workers, args.store)
    else:
        engine = OpenFga(args.openfga, args.fga_cli, args.parallel, args.openfga_pid, args.postgres_cgroup)
    phases = {
        "load": lambda: phase_load(engine, args.data),
        "gate": lambda: phase_gate(engine, args.data, args.out),
        "writes": lambda: phase_writes(engine, args.data, args.repeats, args.seed),
        "delete": lambda: {"deleted": engine.destroy() is None},
    }
    phase_names = args.phases.split(",")
    if phase_names[0] != "load":
        engine.attach(args.out)
    try:
        for phase in phase_names:
            result = phases[phase]()
            (args.out / f"{engine.name}-{phase}.json").write_text(json.dumps(result, indent=2) + "\n")
            print(f"{engine.name} {phase}: done", file=sys.stderr, flush=True)
        if args.keep and isinstance(engine, OpenFga):
            ids = {"store_id": engine.store_id, "model_id": engine.model_id}
            (args.out / "openfga-store.json").write_text(json.dumps(ids) + "\n")
    finally:
        if not args.keep:
            engine.destroy()


if __name__ == "__main__":
    main()
