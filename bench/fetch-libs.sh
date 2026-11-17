#!/usr/bin/env bash
# Download the pinned benchmark dependencies into bench/libs/ from Maven Central.
# Run once before ./run-all.sh; everything is version-pinned to keep the ladder
# reproducible. 16 jars, ~15 MB total.
set -euo pipefail
cd "$(dirname "$0")"
REPO=https://repo.maven.apache.org/maven2
JDK25_OK() {
  [ -n "${JAVA_HOME:-}" ] && "$JAVA_HOME/bin/java" -version 2>&1 | grep -q 'version "25'
}
if ! JDK25_OK; then
  # vortex-java compiled with class file 69; any JDK 25 works, this is the Temurin path used on this machine.
  export JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-25.jdk/Contents/Home
fi

mkdir -p libs
fetch() { # groupId/artifactId/version [filename]
  local path="libs/$4"
  local url="$REPO/$1/$2/$3/${2//$./\/}-$3.jar"  # not used; explicit URLs below
  true
}
# Explicit artifact paths (groupId dir != artifactId dir for some of these, so no cleverness):
JARS=(
  "io/github/dfa1/vortex/vortex-core/0.20.0/vortex-core-0.20.0.jar"
  "io/github/dfa1/vortex/vortex-reader/0.20.0/vortex-reader-0.20.0.jar"
  "io/github/dfa1/vortex/vortex-fsst/0.20.0/vortex-fsst-0.20.0.jar"
  "io/github/dfa1/vortex/vortex-writer/0.20.0/vortex-writer-0.20.0.jar"
  "io/github/dfa1/zstd/zstd/0.15/zstd-0.15.jar"
  "io/github/dfa1/zstd/zstd-native-osx-aarch64/0.15/zstd-native-osx-aarch64-0.15.jar"
  "dev/hardwood/hardwood-core/1.1.0.Beta3/hardwood-core-1.1.0.Beta3.jar"
  "org/xerial/snappy/snappy-java/1.1.10.8/snappy-java-1.1.10.8.jar"
  "com/github/luben/zstd-jni/1.5.7-9/zstd-jni-1.5.7-9.jar"
  "org/openjdk/jmh/jmh-core/1.37/jmh-core-1.37.jar"
  "org/openjdk/jmh/jmh-generator-annprocess/1.37/jmh-generator-annprocess-1.37.jar"
  "org/openjdk/jmh/jmh-generator-bytecode/1.37/jmh-generator-bytecode-1.37.jar"
  "org/openjdk/jmh/jmh-generator-reflection/1.37/jmh-generator-reflection-1.37.jar"
  "net/sf/jopt-simple/jopt-simple/5.0.4/jopt-simple-5.0.4.jar"
  "org/apache/commons/commons-math3/3.6.1/commons-math3-3.6.1.jar"
)
# vortex zstd platform jar (bundled natives): pulls the right one per platform, fallback osx-aarch64 committed too
PLATFORM_JAR="io/github/dfa1/zstd/zstd-platform/0.15/zstd-platform-0.15.jar"

count=0
for rel in "${JARS[@]}"; do
  dest="libs/$(basename "$rel")"
  if [ -f "$dest" ]; then echo "have  $dest"; count=$((count+1)); continue; fi
  curl -sfL --retry 3 -o "$dest" "$REPO/$rel" && echo "got   $dest" && count=$((count+1)) \
    || { echo "FAIL  $rel" >&2; exit 1; }
done
# zstd-platform is optional (it is an empty convenience pom-jar); natives come from the explicit platform jar above.
curl -sfL --retry 3 -o "libs/zstd-platform-0.15.jar" "$REPO/$PLATFORM_JAR" 2>/dev/null || echo "note: zstd-platform optional, skipped"
echo "$count jars present in libs/"
