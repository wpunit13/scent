#!/usr/bin/env bash
# Read benchmark: Parquet vs Vortex over the same generated slice, full and projected scans.
# Usage: bench/read-bench.sh [rows-millions]   (default 2 = the pilot files)
#
# Compares, on the same JVM and schema:
#   - Parquet via the production ParquetSliceReader (file -> Trino Page) — the real hit path
#   - Vortex via vortex-reader (file -> Chunk -> rows consumed)
# Metrics per leg: wall time, rows/s, decode CPU share, peak RSS.
set -euo pipefail
cd "$(dirname "$0")"
JAVA_HOME="${JAVA_HOME:-/Library/Java/JavaVirtualMachines/temurin-25.jdk/Contents/Home}"
ROWS_M=${1:-2}

if [ "$ROWS_M" = 2 ]; then
  PARQUET=data/pilot.parquet
  VORTEX=data/pilot.vortex
else
  PARQUET=data/slice.parquet
  VORTEX=data/slice.vortex
fi

# Compile the harness against the plugin classes + the vortex fat jar.
CP="../target/classes:$(ls ../target/dependency/*.jar 2>/dev/null | tr '\n' ':')vortex-cli-0.20.0-all.jar"
if [ ! -d ../target/classes ]; then
  echo "error: mvn package target/classes missing; run mvn -o clean package in the repo root first" >&2
  exit 1
fi

$JAVA_HOME/bin/javac -cp "$CP" -d bench-classes ReadBench.java
$JAVA_HOME/bin/java --enable-native-access=ALL-UNNAMED \
  -Xmx4g \
  -cp "$CP:bench-classes" \
  ReadBench "$PARQUET" "$VORTEX"
