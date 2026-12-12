#!/usr/bin/env bash
#
# Install the software of the mini-fga benchmark under $BENCH_HOME (default
# ~/fga-bench), on an arm64 Ubuntu host.
#
#   bench/host_setup.sh
#
# Needs curl, unzip, git, Java (Feldera's SQL compiler), a Rust toolchain
# (the pipeline manager compiles each pipeline), Go (run_host.sh builds the
# load generator), uv, and a PostgreSQL server in which the current user can
# create databases. Installs Redis with apt, through sudo, if it is missing.
#
set -euo pipefail

B="${BENCH_HOME:-$HOME/fga-bench}"
FELDERA=v0.396.0
OPENFGA=1.23.1
FGA_CLI=0.9.0
mkdir -p "$B/bin" "$B/dl"
cd "$B/dl"
fetch() { [ -s "$(basename "$1")" ] || curl -fsSLO "$1"; }
fetch "https://github.com/feldera/feldera/releases/download/$FELDERA/pipeline-manager-aarch64-unknown-linux-gnu.zip"
fetch "https://github.com/feldera/feldera/releases/download/$FELDERA/sql2dbsp-jar-with-dependencies-$FELDERA.jar"
fetch "https://github.com/openfga/openfga/releases/download/v$OPENFGA/openfga_${OPENFGA}_linux_arm64.tar.gz"
fetch "https://github.com/openfga/cli/releases/download/v$FGA_CLI/fga_${FGA_CLI}_linux_arm64.tar.gz"
unzip -o -q pipeline-manager-aarch64-unknown-linux-gnu.zip -d "$B/bin"
tar xzf "openfga_${OPENFGA}_linux_arm64.tar.gz" -C "$B/bin" openfga
tar xzf "fga_${FGA_CLI}_linux_arm64.tar.gz" -C "$B/bin" fga
cp "sql2dbsp-jar-with-dependencies-$FELDERA.jar" "$B/bin/sql2dbsp.jar"
chmod +x "$B/bin/"*

# The manager compiles each pipeline against the Feldera crates of its own version.
if [ ! -d "$B/feldera" ]; then
  git clone -q --depth 1 --branch "$FELDERA" https://github.com/feldera/feldera.git "$B/feldera"
fi

# Redis, run by the benchmark with its own configuration, not as a service.
if ! command -v redis-server >/dev/null; then
  sudo -n apt-get update -qq
  sudo -n DEBIAN_FRONTEND=noninteractive apt-get install -y -qq redis-server
  sudo -n systemctl disable --now redis-server || true
fi

# Databases on the host's PostgreSQL: one for the Feldera manager, one for OpenFGA.
createdb feldera_fga 2>/dev/null || true
createdb openfga 2>/dev/null || true

echo "--- versions"
"$B/bin/pipeline-manager" --version 2>&1 | head -1 || true
"$B/bin/openfga" version 2>&1 | head -1
"$B/bin/fga" version 2>&1 | head -1
redis-server --version
psql --version
java -version 2>&1 | head -1
git -C "$B/feldera" describe --tags
echo "setup done"
