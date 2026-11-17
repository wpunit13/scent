#!/usr/bin/env bash
# Rebuild, redeploy, and verify the SCENT e2e stack.
# Usage: e2e/e2e.sh [skip-build] [--no-clean] [--keep-running]
#   skip-build     : reuse existing plugin jars, skip mvn package
#   --no-clean     : keep e2e/cache contents (default: wipe for a deterministic run)
#   --keep-running : leave infra up after the checks (default: tear down)
#
# Default run: mvn package -> refresh plugin jars -> clean cache -> build a fresh
# image (--no-cache) -> start -> verify -> tear down.
set -euo pipefail
cd "$(dirname "$0")"
ROOT="$(cd .. && pwd)"
# Pick a JDK 25: a valid JAVA_HOME wins, else macOS discovery, else fail.
if [ -n "${JAVA_HOME:-}" ] && "$JAVA_HOME/bin/javac" -version 2>&1 | grep -q 'javac 25'; then
  : # JAVA_HOME already points at a JDK 25
elif [ -x /usr/libexec/java_home ]; then
  JAVA_HOME="$(/usr/libexec/java_home -v 25 2>/dev/null || true)"
else
  JAVA_HOME=""
fi
if [ -z "${JAVA_HOME:-}" ] || ! "$JAVA_HOME/bin/javac" -version 2>&1 | grep -q 'javac 25'; then
  echo "error: JDK 25 required; set JAVA_HOME to a JDK 25 install" >&2
  exit 1
fi
export JAVA_HOME

SKIP_BUILD=0
NO_CLEAN=0
KEEP_RUNNING=0
for arg in "$@"; do
  case "$arg" in
    skip-build) SKIP_BUILD=1 ;;
    --no-clean) NO_CLEAN=1 ;;
    --keep-running) KEEP_RUNNING=1 ;;
    *) echo "unknown argument: $arg" >&2; exit 1 ;;
  esac
done

if [ "$SKIP_BUILD" != 1 ]; then
  echo "== mvn package (includes unit tests)"
  (cd "$ROOT" && mvn -o clean package)
  echo "== refresh e2e/plugin from zip"
  rm -rf plugin && mkdir -p plugin/scent
  unzip -q "$ROOT"/target/scent-trino-plugin-0.1.0-SNAPSHOT.zip -d plugin
  mv plugin/scent-trino-plugin-0.1.0-SNAPSHOT/* plugin/scent/
  rmdir plugin/scent-trino-plugin-0.1.0-SNAPSHOT
fi

if [ "$NO_CLEAN" != 1 ]; then
  echo "== cleaning cache directory"
  rm -rf cache && mkdir -p cache
fi

echo "== docker build (fresh image) + up"
docker compose build --no-cache 2>&1 | tail -1
docker compose up -d --force-recreate

echo "== verifying shared cache volume mount"
worker_ids=$(docker compose ps -q trino-worker)
[ -n "$worker_ids" ] || { echo "FAIL: no worker container found"; exit 1; }
shared_cache_source=""
while IFS= read -r worker_id; do
  [ -n "$worker_id" ] || continue
  mount_info=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/tmp/scent-cache"}}{{.Type}} {{.Source}}{{end}}{{end}}' "$worker_id")
  echo "worker $worker_id cache mount: $mount_info"
  [ "${mount_info%% *}" = "bind" ] || { echo "FAIL: /tmp/scent-cache is not a bind mount"; exit 1; }
  cache_source=${mount_info#* }
  if [ -z "$shared_cache_source" ]; then
    shared_cache_source="$cache_source"
  elif [ "$cache_source" != "$shared_cache_source" ]; then
    echo "FAIL: workers are mounted to different cache directories"
    exit 1
  fi
done <<EOF
$worker_ids
EOF
echo "all workers share host cache directory: $shared_cache_source"

echo "== waiting for coordinator"
ready=0
for _ in $(seq 1 60); do
  if curl -sf http://localhost:8080/v1/info 2>/dev/null | grep -q '"starting":false'; then ready=1; break; fi
  sleep 5
done
[ "$ready" = 1 ] || { echo "FAIL: coordinator not ready"; exit 1; }

echo "== ensuring join tables exist in postgres"
docker compose exec -T postgres psql -U test -d test -v ON_ERROR_STOP=1 < postgres-init.sql

echo "== waiting for worker (first query)"
worker=0
for _ in $(seq 1 30); do
  # Two probes 2s apart: a node mid-boot can answer one query and 503 the next.
  if python3 run-query.py "SELECT count(*) FROM scent.public.metrics" >/dev/null 2>&1 \
     && sleep 2 \
     && python3 run-query.py "SELECT count(*) FROM scent.public.metrics" >/dev/null 2>&1; then worker=1; break; fi
  sleep 5
done
[ "$worker" = 1 ] || { echo "FAIL: worker did not come up"; exit 1; }

pass=0; fail=0
check() { # desc expected actual
  if [ "$2" = "$3" ]; then echo "PASS: $1"; pass=$((pass+1)); else echo "FAIL: $1 (want '$2' got '$3')"; fail=$((fail+1)); fi
}
scalar() { python3 run-query.py "$1" 2>/dev/null | sed -n '2p'; }

echo "== verification"
check "passthrough count(*)=300"  300     "$(scalar 'SELECT count(*) FROM scent.public.metrics')"

check "populate us-west partition" 100 "$(scalar "SELECT count(*) FROM scent.public.metrics WHERE region='us-west'")"
west_parquet_files=$(docker compose exec -T trino-worker sh -c "find /tmp/scent-cache -type f -path '*us-west*' -name '*.parquet' -print | grep -c . || true" | tr -d '\r')
[ "${west_parquet_files:-0}" -ge 1 ] && west_parquet_files=1 || west_parquet_files=0
check "us-west Parquet slice created" 1 "$west_parquet_files"

masked_query="SELECT region,
  day,
  CASE WHEN value IS NULL THEN NULL ELSE 0.0 END AS masked_value
FROM scent.public.metrics
WHERE region = 'us-west'
LIMIT 10"
masked_result=$(
  python3 run-query.py "$masked_query" |
    awk -F '\t' '
      NR == 1 { next }
      substr($0, 1, 3) == "-- " { next }
      {
        rows++
        if ($3 == "" || $3 + 0) invalid++
      }
      END { print (rows == 10 && invalid == 0) ? 1 : 0 }
    '
)
check "mask query returns ten zero values" 1 "$masked_result"

join_query="SELECT m.region,
  m.day,
  r.market,
  r.manager,
  m.value,
  t.target,
  m.value - t.target AS variance
FROM scent.public.metrics AS m
JOIN scent.public.regions AS r ON r.region = m.region
JOIN scent.public.daily_targets AS t ON t.region = m.region AND t.day = m.day
WHERE m.region = 'us-east'
ORDER BY m.day
LIMIT 5"
check "3-table join returns five rows" 5 "$(python3 run-query.py "$join_query" | awk 'NR > 1 && $0 !~ /^-- / {count++} END {print count+0}')"

parquet_files=$(docker compose exec -T trino-worker sh -c "find /tmp/scent-cache -type f -name '*.parquet' -print | grep -c . || true" | tr -d '\r')
[ "${parquet_files:-0}" -ge 1 ] && parquet_files=1 || parquet_files=0
check "join creates Parquet slice" 1 "$parquet_files"

check "populate sum us-east"      7425.0  "$(scalar "SELECT sum(value) FROM scent.public.metrics WHERE region='us-east'")"
pub=$(docker compose logs trino-worker 2>/dev/null | grep -c 'published slice' || true); [ "$pub" -ge 1 ] && pub=1; check "slice published" 1 "$pub"

check "hit: sum us-east again"    7425.0  "$(scalar "SELECT sum(value) FROM scent.public.metrics WHERE region='us-east'")"
hits=$(docker compose logs trino-worker 2>/dev/null | grep -c 'cache hit' || true); [ "$hits" -ge 1 ] && hits=1; check "cache hit logged" 1 "$hits"

check "TopN day limit 3 rows"     3       "$(python3 run-query.py "SELECT day FROM scent.public.metrics WHERE region='us-east' ORDER BY day LIMIT 3" 2>/dev/null | grep -c '^2024-01-0')"
check "0-col count(*)=100"        100     "$(scalar "SELECT count(*) FROM scent.public.metrics WHERE region='us-east'")"

check "no-partition passthrough"  300     "$(scalar 'SELECT count(*) FROM scent.public.metrics')"
pt=$(docker compose logs trino-coordinator 2>/dev/null | grep -c 'getSplits passthrough'); [ "$pt" -ge 1 ] && pt=1; check "passthrough logged" 1 "$pt"

check "unconfigured table query"  hello    "$(scalar 'SELECT payload FROM scent.public.notes WHERE id=1')"
notes_files=$(docker compose exec -T trino-worker sh -c "find /tmp/scent-cache -type f -name '*.parquet' -path '*notes*' | grep -c . || true" | tr -d '\r')
[ "${notes_files:-0}" = 0 ] && notes_uncached=1 || notes_uncached=0
check "unconfigured table not cached" 1 "$notes_uncached"

echo "== restart survival (ADR-011: persist, do not wipe)"
before_misses=$(docker compose logs trino-worker 2>/dev/null | grep -c 'cache miss' || true)
docker compose restart trino-worker > /dev/null 2>&1
for _ in $(seq 1 40); do
  # Double probe: the same mid-boot 503 race as the startup wait.
  if python3 run-query.py "SELECT count(*) FROM scent.public.metrics" >/dev/null 2>&1 \
     && sleep 2 \
     && python3 run-query.py "SELECT count(*) FROM scent.public.metrics" >/dev/null 2>&1; then break; fi
  sleep 5
done
check "restart: slice still served" 7425.0 "$(scalar "SELECT sum(value) FROM scent.public.metrics WHERE region='us-east'")"
after_misses=$(docker compose logs trino-worker 2>/dev/null | grep -c 'cache miss' || true)
[ "$after_misses" = "$before_misses" ] && no_new=1 || no_new=0
check "restart: no source read" 1 "$no_new"
disk_loads=$(docker compose logs trino-worker 2>/dev/null | grep -c 'loaded slice.*from Parquet' || true); [ "$disk_loads" -ge 1 ] && disk_loads=1 || disk_loads=0
check "restart: slice loaded from disk" 1 "$disk_loads"

echo "== coordinator restart (planning notes must carry metadata across restarts)"
docker compose restart trino-coordinator > /dev/null 2>&1
for _ in $(seq 1 60); do
  # /v1/info can flip to starting:false before the plugin stack is fully settled.
  if curl -sf http://localhost:8080/v1/info 2>/dev/null | grep -q '"starting":false' \
     && python3 run-query.py "SELECT count(*) FROM scent.public.metrics" >/dev/null 2>&1; then break; fi
  sleep 5
done

echo "== source outage (cache-first: fresh planning entries ride out a stopped source)"
# Scoped to getTableHandle: the planning-refresh claim. An untrusted note-rebuilt handle may
# still attempt one fast-failing applyFilter verify-pushdown during the outage; the query
# itself stays cache-served. See todo.md follow-ups.
planning_calls() { docker compose logs trino-coordinator 2>/dev/null | grep -c 'Forwarding ConnectorMetadata.getTableHandle' || true; }
docker compose stop postgres > /dev/null 2>&1
calls_before=$(planning_calls)
check "outage: cached sum served without source" 7425.0 "$(scalar "SELECT sum(value) FROM scent.public.metrics WHERE region='us-east'")"
calls_after=$(planning_calls)
[ "$calls_after" = "$calls_before" ] && outage_no_contact=1 || outage_no_contact=0
check "outage: planning made no delegate call" 1 "$outage_no_contact"
outage_misses=$(docker compose logs trino-worker 2>/dev/null | grep -c 'cache miss' || true)
[ "$outage_misses" = "$after_misses" ] && outage_no_new=1 || outage_no_new=0
check "outage: no new cache miss" 1 "$outage_no_new"
docker compose start postgres > /dev/null 2>&1
for _ in $(seq 1 30); do
  docker compose exec -T postgres psql -U test -d test -c 'SELECT 1' > /dev/null 2>&1 && break
  sleep 2
done
# Entries stay fresh for the refresh window, so the delegate stays untouched until a query
# lands after expiry. Success means a query that finally forwarded getTableHandle to the
# delegate: the TTL expired and the live source answered (cache-first, no grace window).
refresh_ok=0
for _ in $(seq 1 70); do
  scalar "SELECT sum(value) FROM scent.public.metrics WHERE region='us-east'" > /dev/null || true
  calls_now=$(planning_calls)
  if [ "$calls_now" -gt "$calls_after" ]; then refresh_ok=1; break; fi
  sleep 5
done
check "postgres back: expired entry refreshes from source" 1 "$refresh_ok"
check "postgres back: cached sum still correct" 7425.0 "$(scalar "SELECT sum(value) FROM scent.public.metrics WHERE region='us-east'")"

echo "== Parquet files in the shared cache mount"
find ./cache -type f -name '*.parquet' -exec ls -lh {} \;
while IFS= read -r worker_id; do
  [ -n "$worker_id" ] || continue
  echo "worker $worker_id:"
  docker exec "$worker_id" sh -c 'find /tmp/scent-cache -type f -name "*.parquet" -exec ls -lh {} \;'
done <<EOF
$worker_ids
EOF

if [ "$KEEP_RUNNING" = 1 ]; then
  echo
  echo "== infra is up. Query with:"
  echo "   python3 run-query.py \"SELECT count(*) FROM scent.public.metrics\""
else
  echo "== tearing down"
  docker compose down
fi

echo
echo "== $pass passed, $fail failed"
exit $([ "$fail" = 0 ] && echo 0 || echo 1)
