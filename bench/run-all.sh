#!/usr/bin/env bash
# One-command reproducible Parquet-vs-Vortex benchmark for the SCENT slice format.
#
#   ./run-all.sh          # pilot (2M rows) — fast sanity pass
#   ./run-all.sh full     # full slice (100M rows, ~2.8 GB CSV, ~6 min generation)
#
# Recreates everything from scratch: deletes data/, regenerates the CSV, converts to Vortex
# (vortex-cli) and Parquet (production ParquetSliceWriter), compiles the legs, runs both read
# legs with the identical per-row sink, and prints the comparative table.
# Requires: JDK 25 at /Library/Java/JavaVirtualMachines/temurin-25.jdk (or JAVA_HOME set),
# the vortex-cli jar in this directory (vortex-cli-0.20.0-all.jar), and ../target/classes
# plus ../e2e/plugin/scent jars from a prior `mvn -o clean package` (the legs bind the
# production reader/writer, which is the point).
set -euo pipefail
cd "$(dirname "$0")"
# vortex-java needs JDK 25 (class file 69). Ignore any inherited JAVA_HOME that is not 25.
if [ -z "${JAVA_HOME:-}" ] || ! "$JAVA_HOME/bin/java" -version 2>&1 | grep -q 'version "25'; then
  JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-25.jdk/Contents/Home
fi
PILOT=1
[ "${1:-}" = "full" ] && PILOT=0

CSV=data/pilot.csv
PARQUET=data/pilot-prod.parquet
VORTEX=data/pilot.vortex
ROWS=2000000
if [ "$PILOT" = 0 ]; then
  CSV=data/slice.csv
  PARQUET=data/slice-prod.parquet
  VORTEX=data/slice.vortex
  ROWS=100000000
fi

echo "== 1/5 generating CSV ($ROWS rows)"
rm -rf data && mkdir -p data
python3 gen_csv.py "$ROWS" "$CSV"

echo "== 2/5 converting to Vortex (vortex-cli, cascading depth 3)"
$JAVA_HOME/bin/java --enable-native-access=ALL-UNNAMED -Xmx6g \
  -jar vortex-cli-0.20.0-all.jar import "$CSV" "$VORTEX" --compact | tail -1

echo "== 3/5 writing Parquet (production ParquetSliceWriter)"
CP="$(cat bench-cp.txt)"
$JAVA_HOME/bin/java --enable-native-access=ALL-UNNAMED -Xmx6g \
  -cp "$CP:bench-classes" com.scent.trino.cache.ParquetWriteLeg "$CSV" "$PARQUET"

echo "== 4/5 compiling legs"
mkdir -p bench-classes
$JAVA_HOME/bin/javac -cp vortex-cli-0.20.0-all.jar -d bench-classes ReadBench.java
$JAVA_HOME/bin/javac -cp "$CP" -d bench-classes ParquetLeg.java

echo "== 5/5 running read benchmark (3 passes each)"
echo "== PARQUET (production reader, file -> Trino Page)"
$JAVA_HOME/bin/java --enable-native-access=ALL-UNNAMED --add-modules jdk.incubator.vector \
  -Xmx6g -cp "$CP:bench-classes" com.scent.trino.cache.ParquetLeg "$PARQUET" 3
echo "== VORTEX (vortex-reader 0.20.0, file -> chunk -> rows)"
$JAVA_HOME/bin/java --enable-native-access=ALL-UNNAMED -Xmx6g \
  -cp "$CP:bench-classes" ReadBench "$VORTEX" 3

echo
echo "== sizes"
ls -lh "$PARQUET" "$VORTEX" "$CSV"
