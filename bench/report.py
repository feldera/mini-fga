"""Summarize a results directory of `bench/run_host.sh` as Markdown tables.

Usage: `python bench/report.py RESULTS`.

Every time is the median of the repeats, with the minimum and maximum beside
it; the load generator's latency is a percentile of every request of the
measured window.
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
from collections import defaultdict
from pathlib import Path

ENGINES = {
    "minifga": ("mini-fga", ""),
    "openfga": ("OpenFGA", "openfga"),
    "openfga-cached": ("OpenFGA, check cache on", "openfga-cached"),
}


def _load(path: Path) -> dict | None:
    return json.loads(path.read_text()) if path.exists() else None


def _engine_dir(out: Path, engine: str) -> Path:
    return out / ENGINES[engine][1] if ENGINES[engine][1] else out


def _gib(value: float) -> str:
    return f"{value / 2**30:.2f}"


def cpu_cells(cpu: dict[str, float]) -> tuple[str, str]:
    """Split an operation's CPU time into the engine's share and its datastore's share.

    Args:
        cpu: CPU seconds by component, as `bench.py` records them.

    Returns:
        Two cells: the engine (Feldera, with its foreground and background
        threads, or OpenFGA) and the datastore (Redis or PostgreSQL).
    """
    if "feldera" in cpu:
        split = ""
        if "feldera_foreground" in cpu:
            split = f" ({cpu['feldera_foreground']:.2f} FG, {cpu['feldera_background']:.2f} BG)"
        return f"{cpu['feldera']:.2f}{split}", f"{cpu.get('redis', 0):.2f}"
    return f"{cpu.get('openfga', 0):.2f}", f"{cpu.get('postgres', 0):.2f}"


def load_table(out: Path) -> list[str]:
    """Return the table of E1: the time and the CPU of the bulk load, and the size of the result."""
    lines = [
        "| engine | tuples | load (s) | engine CPU (s) | datastore CPU (s) "
        "| index entries | memory (GiB) | storage (GiB) |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for engine, (label, _) in ENGINES.items():
        name = "minifga" if engine == "minifga" else "openfga"
        result = _load(_engine_dir(out, engine) / f"{name}-load.json")
        if result is None:
            continue
        load, size = result["load"], result["size"]
        engine_cpu, store_cpu = cpu_cells(load["cpu"])
        if engine == "minifga":
            entries = f"{size['index_keys']:,}"
            memory = f"{_gib(size['feldera_rss_bytes'])} Feldera + {_gib(size['redis_used_memory_bytes'])} Redis"
            storage = _gib(size["feldera_storage_bytes"])
        else:
            entries = "none"
            memory = "n/a"
            storage = _gib(size.get("postgres_database_bytes", 0))
        tuples = load["extra"]["tuples"]
        lines.append(
            f"| {label} | {tuples:,} | {load['seconds']:.1f} | {engine_cpu} | {store_cpu} "
            f"| {entries} | {memory} | {storage} |"
        )
    return lines


def writes_table(out: Path) -> list[str]:
    """Return the table of E4: the time of each write and delete, by file."""
    times: dict[tuple[str, str, str], list[float]] = defaultdict(list)
    changes: dict[str, int] = {}
    files: list[str] = []
    for engine in ENGINES:
        name = "minifga" if engine == "minifga" else "openfga"
        result = _load(_engine_dir(out, engine) / f"{name}-writes.json")
        if result is None:
            continue
        for op in result["operations"]:
            file = op["extra"]["file"]
            if file not in files:
                files.append(file)
            times[(engine, file, op["name"])].append(op["seconds"])
            if "index_changes" in op["extra"]:
                changes[file] = op["extra"]["index_changes"]

    present = [e for e in ENGINES if any(k[0] == e for k in times)]
    header = "| change | tuples | permissions changed | " + " | ".join(
        f"{ENGINES[e][0]} write / delete, median (s)" for e in present
    )
    lines = [header + " |", "|---|---|---|" + "---|" * len(present)]
    for file in sorted(files, key=_file_order):
        tuples = 1 if file.startswith("fanout/") else int(re.search(r"(\d+)\.jsonl$", file)[1])
        cells = []
        for engine in present:
            write = times.get((engine, file, "write"), [])
            delete = times.get((engine, file, "delete"), [])
            if write and delete:
                cells.append(f"{statistics.median(write):.3f} / {statistics.median(delete):.3f}")
            else:
                cells.append("n/a")
        lines.append(f"| {file} | {tuples:,} | {changes.get(file, 0):,} | " + " | ".join(cells) + " |")
    return lines


def writes_cpu_table(out: Path) -> list[str]:
    """Return the CPU time of each write, the median of the repeats, for each engine."""
    lines = [
        "| engine | change | write: engine CPU (s) | write: datastore CPU (s) "
        "| delete: engine CPU (s) | delete: datastore CPU (s) |",
        "|---|---|---|---|---|---|",
    ]
    for engine, (label, _) in ENGINES.items():
        name = "minifga" if engine == "minifga" else "openfga"
        result = _load(_engine_dir(out, engine) / f"{name}-writes.json")
        if result is None:
            continue
        runs: dict[tuple[str, str], list[dict]] = defaultdict(list)
        for op in result["operations"]:
            runs[(op["extra"]["file"], op["name"])].append(op["cpu"])
        files = sorted({file for file, _ in runs}, key=_file_order)
        for file in files:
            cells = []
            for op in ("write", "delete"):
                group = runs[(file, op)]
                median = {key: statistics.median(c.get(key, 0) for c in group) for key in group[0]}
                cells.extend(cpu_cells(median))
            lines.append(f"| {label} | {file} | " + " | ".join(cells) + " |")
    return lines


def _file_order(file: str) -> tuple[int, int]:
    number = int(re.search(r"(\d+)\.jsonl$", file)[1])
    return (0 if file.startswith("writes/") else 1, number)


def checks_table(out: Path) -> list[str]:
    """Return the table of E3: latency at each offered rate, the median of the repeats."""
    lines = [
        "| engine | offered (batches/s) | achieved (checks/s) | p50 (ms) | p99 (ms) | p99.9 (ms) | errors |",
        "|---|---|---|---|---|---|---|",
    ]
    for engine, (label, _) in ENGINES.items():
        runs: dict[float, list[dict]] = defaultdict(list)
        for path in sorted(out.glob(f"{engine}-checks-rate*-r*.json")):
            result = json.loads(path.read_text())
            runs[result["offered_batches_per_s"]].append(result)
        for rate in sorted(runs):
            group = runs[rate]
            p50, p99, p999 = (statistics.median(r["latency_ms"][q] for r in group) for q in ("p50", "p99", "p99_9"))
            achieved = statistics.median(r["achieved_checks_per_s"] for r in group)
            errors = sum(r["errors"] for r in group)
            lines.append(f"| {label} | {rate:,.0f} | {achieved:,.0f} | {p50:.2f} | {p99:.2f} | {p999:.2f} | {errors} |")
    return lines


def gate_lines(out: Path) -> list[str]:
    """Return a sentence on whether the engines agreed on the gate's checks."""
    result = _load(out / "compare.json")
    if result is None:
        return ["The gate's answers were not compared."]
    return [f"The engines disagreed on {result['mismatches']} of {result['checks']:,} gate checks."]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    sections = [
        ("Correctness gate", gate_lines(args.results)),
        ("E1: bulk load", load_table(args.results)),
        ("E3: checks under load", checks_table(args.results)),
        ("E4: writes and deletes", writes_table(args.results)),
        ("E5: CPU of writes and deletes", writes_cpu_table(args.results)),
    ]
    for title, lines in sections:
        print(f"## {title}\n")
        print("\n".join(lines))
        print()


if __name__ == "__main__":
    main()
