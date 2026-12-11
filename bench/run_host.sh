#!/usr/bin/env bash
#
# Run the mini-fga vs OpenFGA benchmark on one Linux host.
#
#   bench/run_host.sh DATASET RESULTS [ENGINES]
#
# DATASET is a directory that bench/generate.py wrote; RESULTS receives one
# JSON file per experiment. ENGINES is a comma-separated subset of
# "minifga,openfga,openfga-cached" (default: all three).
#
# Each engine runs alone, on the same CPUs ($SUT_CPUS): mini-fga is a Feldera
# pipeline plus Redis; OpenFGA is the OpenFGA server plus PostgreSQL. The load
# generator runs on other CPUs ($GEN_CPUS) of the same host. Software comes
# from bench/host_setup.sh, under $BENCH_HOME.
#
set -euo pipefail

DATA="$(realpath "${1:?usage: run_host.sh DATASET RESULTS [ENGINES]}")"
OUT="$(realpath -m "${2:?usage: run_host.sh DATASET RESULTS [ENGINES]}")"
ENGINES="${3:-minifga,openfga,openfga-cached}"

BENCH_HOME="${BENCH_HOME:-$HOME/fga-bench}"
SUT_CPUS="${SUT_CPUS:-0-15}"
SUT_THREADS="${SUT_THREADS:-16}"
GEN_CPUS="${GEN_CPUS:-32-47}"
RATES="${RATES:-10 20 50 100 200 500 1000 2000 5000 10000 20000 50000}"
RATE_REPEATS="${RATE_REPEATS:-3}"
REPEATS="${REPEATS:-5}"
# The phases of bench.py before the check sweep; "load" alone measures checks only.
PHASES="${PHASES:-load,gate,writes}"
DURATION="${DURATION:-30s}"
# A rate that the engine cannot keep up with, or whose p99 latency exceeds
# this, ends the sweep: the engine is saturated.
SATURATED_MS="${SATURATED_MS:-1000}"

REPO="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$BENCH_HOME/bin"
STATE="$BENCH_HOME/state"
FELDERA_API=8780
REDIS_PORT=6390
OPENFGA_HTTP=8781
PG_SOCKET=/var/run/postgresql
PG_CGROUP="${PG_CGROUP:-system.slice/system-postgresql.slice/postgresql@18-main.service}"
mkdir -p "$OUT" "$STATE"
# A pipeline with storage holds many files open.
ulimit -n "$(ulimit -Hn)"

log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$OUT/run.log" >&2; }

record_environment() {
  {
    uname -a
    lscpu | grep -E 'Model name|^CPU\(s\)|Thread|Core'
    free -g | head -2
    echo "SUT_CPUS=$SUT_CPUS SUT_THREADS=$SUT_THREADS GEN_CPUS=$GEN_CPUS RATES=$RATES"
    echo "RATE_REPEATS=$RATE_REPEATS REPEATS=$REPEATS DURATION=$DURATION PHASES=$PHASES"
    "$BIN/openfga" version 2>&1 | tail -1
    git -C "$BENCH_HOME/feldera" describe --tags
    redis-server --version
    psql --version
    go version
  } > "$OUT/env.txt" 2>&1
  cp "$DATA/manifest.json" "$OUT/dataset-manifest.json"
  { git -C "$REPO" rev-parse HEAD; git -C "$REPO" log -1 --oneline; } > "$OUT/commit.txt" 2>/dev/null || true
  git -C "$REPO" diff HEAD > "$OUT/changes.patch" 2>/dev/null || true
}

verify_dataset() {
  log "verifying the dataset against its manifest"
  python3 - "$DATA" <<'EOF'
import hashlib, json, sys
from pathlib import Path
data = Path(sys.argv[1])
manifest = json.loads((data / "manifest.json").read_text())
for name, entry in manifest["files"].items():
    digest = hashlib.sha256((data / name).read_bytes()).hexdigest()
    if digest != entry["sha256"]:
        sys.exit(f"{name}: checksum mismatch")
print(f"{len(manifest['files'])} files match")
EOF
}

# The load generator replays checks/batches.jsonl at each rate, $RATE_REPEATS
# times, and stops raising the rate once p99 latency passes $SATURATED_MS.
sweep() {
  local name="$1"; shift
  for rate in $RATES; do
    local saturated=0
    for repeat in $(seq "$RATE_REPEATS"); do
      local file="$OUT/$name-checks-rate$rate-r$repeat.json"
      log "$name: checks at $rate batches/s, repeat $repeat"
      taskset -c "$GEN_CPUS" "$BIN/loadgen" -batches "$DATA/checks/batches.jsonl" -rate "$rate" \
        -duration "$DURATION" -warmup 5s -out "$file" "$@" > /dev/null || saturated=1
      # Saturated: more than 1% of the requests could not be sent on time, or p99 latency is too high.
      python3 - "$file" "$SATURATED_MS" <<'PY' || saturated=1
import json, sys
r = json.load(open(sys.argv[1]))
behind = r["unsent"] > 0.01 * r["offered_batches_per_s"] * r["duration_s"]
sys.exit(1 if behind or r["latency_ms"]["p99"] > float(sys.argv[2]) else 0)
PY
    done
    if [ "$saturated" = 1 ]; then log "$name: saturated at $rate batches/s"; break; fi
  done
}

run_minifga() {
  log "mini-fga: starting Redis and the Feldera manager on CPUs $SUT_CPUS"
  # The compiler's directory is a build cache, kept across runs; the runner's is not.
  rm -rf "$STATE/redis" "$STATE/feldera/runner"
  mkdir -p "$STATE/redis" "$STATE/feldera/compiler"
  # The index lives in memory only, as Redis keeps everything; no snapshots or AOF.
  # Each write reaches Redis as one MULTI/EXEC, and the bulk load queues about
  # 8 GB of commands, past the default 1 GB client-query-buffer-limit.
  taskset -c "$SUT_CPUS" redis-server --port "$REDIS_PORT" --bind 127.0.0.1 --save "" --appendonly no \
    --client-query-buffer-limit 32gb \
    --dir "$STATE/redis" --logfile "$STATE/redis/redis.log" --daemonize yes
  dropdb --if-exists feldera_fga && createdb feldera_fga
  (cd "$BENCH_HOME/feldera" && exec taskset -c "$SUT_CPUS" "$BIN/pipeline-manager" \
    --bind-address 127.0.0.1 --api-port "$FELDERA_API" --compiler-port 8782 --runner-port 8783 \
    --db-connection-string "postgresql://$(id -un)@/feldera_fga?host=$PG_SOCKET" \
    --compiler-working-directory "$STATE/feldera/compiler" \
    --runner-working-directory "$STATE/feldera/runner" \
    --sql-compiler-path "$BIN/sql2dbsp.jar" \
    --dbsp-override-path "$BENCH_HOME/feldera" \
    --compilation-cargo-lock-path "$BENCH_HOME/feldera/Cargo.lock" \
    > "$OUT/feldera-manager.log" 2>&1) &
  local manager=$!
  for _ in $(seq 120); do curl -fsS -m 2 "http://127.0.0.1:$FELDERA_API/healthz" > /dev/null 2>&1 && break; sleep 2; done

  log "mini-fga: $PHASES"
  (cd "$REPO" && uv run -q python bench/bench.py minifga --data "$DATA" --out "$OUT" \
    --feldera "http://127.0.0.1:$FELDERA_API" --redis "redis://127.0.0.1:$REDIS_PORT/0" \
    --workers "$SUT_THREADS" --phases "$PHASES" --repeats "$REPEATS" --keep) 2>&1 | tee -a "$OUT/run.log"
  sweep minifga -engine redis -redis "127.0.0.1:$REDIS_PORT" -redis-db 0 -conns 64

  log "mini-fga: stopping"
  (cd "$REPO" && uv run -q python bench/bench.py minifga --out "$OUT" --phases delete \
    --feldera "http://127.0.0.1:$FELDERA_API" --redis "redis://127.0.0.1:$REDIS_PORT/0" --keep) || true
  kill "$manager" 2>/dev/null || true
  wait "$manager" 2>/dev/null || true
  redis-cli -p "$REDIS_PORT" shutdown nosave > /dev/null 2>&1 || true
}

run_openfga() {
  local name="$1"; shift
  log "$name: migrating a fresh OpenFGA database"
  dropdb --if-exists openfga && createdb openfga
  local uri="postgres://$(id -un)@/openfga?host=$PG_SOCKET"
  "$BIN/openfga" migrate --datastore-engine postgres --datastore-uri "$uri" > "$OUT/$name-migrate.log" 2>&1
  # PostgreSQL runs as a service: pin its processes, and the backends they
  # fork, to the same CPUs as OpenFGA.
  for pid in $(pgrep -f 'postgres'); do sudo -n taskset -a -cp "$SUT_CPUS" "$pid" > /dev/null 2>&1 || true; done
  log "$name: starting OpenFGA on CPUs $SUT_CPUS ($*)"
  taskset -c "$SUT_CPUS" "$BIN/openfga" run --datastore-engine postgres --datastore-uri "$uri" \
    --http-addr "127.0.0.1:$OPENFGA_HTTP" --grpc-addr 127.0.0.1:8784 --playground-enabled=false \
    --metrics-enabled=false --log-level warn --request-timeout 60s "$@" > "$OUT/$name-server.log" 2>&1 &
  local server=$!
  for _ in $(seq 60); do curl -fsS -m 2 "http://127.0.0.1:$OPENFGA_HTTP/healthz" > /dev/null 2>&1 && break; sleep 1; done

  log "$name: $PHASES"
  (cd "$REPO" && uv run -q python bench/bench.py openfga --data "$DATA" --out "$OUT/$name" \
    --openfga "http://127.0.0.1:$OPENFGA_HTTP" --fga-cli "$BIN/fga" --parallel "$SUT_THREADS" \
    --openfga-pid "$server" --postgres-cgroup "$PG_CGROUP" --phases "$PHASES" --repeats "$REPEATS" --keep) \
    2>&1 | tee -a "$OUT/run.log"
  local store model
  store="$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['store_id'])" "$OUT/$name/openfga-store.json")"
  model="$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['model_id'])" "$OUT/$name/openfga-store.json")"
  sweep "$name" -engine openfga -openfga "http://127.0.0.1:$OPENFGA_HTTP" -store "$store" -model "$model" -conns 64

  log "$name: stopping"
  kill "$server" 2>/dev/null || true
  wait "$server" 2>/dev/null || true
}

record_environment
verify_dataset
(cd "$REPO/bench/loadgen" && go build -o "$BIN/loadgen" .)

IFS=, read -r -a engines <<< "$ENGINES"
for engine in "${engines[@]}"; do
  case "$engine" in
    minifga) run_minifga ;;
    openfga) run_openfga openfga ;;
    # The check cache makes checks eventually consistent: a change can take
    # up to the cache's TTL (10 s by default) to show.
    openfga-cached) run_openfga openfga-cached --check-query-cache-enabled --check-iterator-cache-enabled \
      --check-cache-limit 1000000 ;;
    *) echo "unknown engine $engine" >&2; exit 1 ;;
  esac
done

if [ -f "$OUT/gate-minifga.jsonl" ] && [ -f "$OUT/openfga/gate-openfga.jsonl" ]; then
  cp "$OUT/openfga/gate-openfga.jsonl" "$OUT/gate-openfga.jsonl"
  (cd "$REPO" && uv run -q python bench/bench.py compare --out "$OUT") | tee -a "$OUT/run.log"
fi
log "done"
