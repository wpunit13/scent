#!/usr/bin/env bash
# Build the plugin, bring the e2e stack up, run the Python verification, tear the stack down.
# Usage: e2e/e2e.sh [skip-build]  (skip-build skips Maven and plugin refresh; Docker image is still built)
# Env:   E2E_KEEP_STACK=1   leave the containers running afterwards (debugging)
#        PYTHON=python      interpreter to use (default python3)
set -euo pipefail
cd "$(dirname "$0")"
ROOT="$(cd .. && pwd)"
PYTHON="${PYTHON:-python3}"

SKIP_BUILD=0
if [ "${1:-}" = "skip-build" ]; then SKIP_BUILD=1; shift; fi

# Check the daemon before starting the Maven build.
if ! docker_info="$(docker info 2>&1)"; then
  echo "error: Docker is not available; start Docker and try again" >&2
  exit 1
fi

# Fail early on a bad catalog config. The plugin rejects a malformed cache.partition-column.* value
# only when Trino creates the catalog, i.e. after the Maven build, the docker build and the stack
# start (minutes of work). This reads etc/*/catalog/scent.properties on the host and takes
# milliseconds, so it runs first. It sits above the teardown trap on purpose, nothing is running
# yet, so there is nothing to tear down.
echo "== validating catalog config"
"$PYTHON" verify.py --validate-config

teardown() {
  status=$?
  if [ "${E2E_KEEP_STACK:-0}" = 1 ]; then
    echo "== leaving the stack up (E2E_KEEP_STACK=1)"
  else
    echo "== docker compose down"
    docker compose down --remove-orphans > /dev/null 2>&1 || true
  fi
  exit "$status"
}
trap teardown EXIT

if [ "$SKIP_BUILD" = 0 ]; then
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

  echo "== mvn package (includes unit tests)"
  (cd "$ROOT" && mvn -o clean package)
  echo "== refresh e2e/plugin from zip"
  rm -rf plugin && mkdir -p plugin/scent
  unzip -q "$ROOT"/target/scent-trino-plugin-0.1.0-SNAPSHOT.zip -d plugin
  mv plugin/scent-trino-plugin-0.1.0-SNAPSHOT/* plugin/scent/
  rmdir plugin/scent-trino-plugin-0.1.0-SNAPSHOT
fi

echo "== docker build"
docker compose build 2>&1 | tail -1

# Stop any previous stack before clearing the shared bind mount, so it cannot repopulate
# the cache while this run is building and starting its containers.
echo "== stopping any previous stack"
docker compose down --remove-orphans

# Start verification from an empty slice cache.
echo "== clearing cache"
rm -rf cache
mkdir -p cache

echo "== docker compose up"
docker compose up -d --force-recreate --scale trino-worker=2

echo "== verification"
"$PYTHON" verify.py
