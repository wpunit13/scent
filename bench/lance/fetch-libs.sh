#!/usr/bin/env bash
# Download the pinned Lance benchmark dependencies from Maven Central.
# lance-core-9.1.0-beta.8 bundles the Rust JNI native (jar-jni loader) + shaded Arrow;
# Arrow runtime + netty buffer-patch + flatbuffers shade jar are pulled separately.
# Total ~200 MB (lance-core is 190 MB, JNI natives for 3 platforms included).
set -euo pipefail
cd "$(dirname "$0")"
REPO=https://repo.maven.apache.org/maven2
mkdir -p libs

JARS=(
  "org/lance/lance-core/9.1.0-beta.8/lance-core-9.1.0-beta.8.jar"
  "org/questdb/jar-jni/1.1.1/jar-jni-1.1.1.jar"
  "org/apache/arrow/arrow-vector/18.3.0/arrow-vector-18.3.0.jar"
  "org/apache/arrow/arrow-vector/18.3.0/arrow-vector-18.3.0-shade-format-flatbuffers.jar"
  "org/apache/arrow/arrow-memory-core/18.3.0/arrow-memory-core-18.3.0.jar"
  "org/apache/arrow/arrow-memory-netty/18.3.0/arrow-memory-netty-18.3.0.jar"
  "org/apache/arrow/arrow-memory-netty-buffer-patch/18.3.0/arrow-memory-netty-buffer-patch-18.3.0.jar"
  "org/apache/arrow/arrow-c-data/18.3.0/arrow-c-data-18.3.0.jar"
  "io/netty/netty-buffer/4.1.118.Final/netty-buffer-4.1.118.Final.jar"
  "io/netty/netty-common/4.1.118.Final/netty-common-4.1.118.Final.jar"
  "com/google/guava/guava/33.4.0-jre/guava-33.4.0-jre.jar"
  "org/apache/commons/commons-lang3/3.17.0/commons-lang3-3.17.0.jar"
  "com/google/protobuf/protobuf-java/4.29.3/protobuf-java-4.29.3.jar"
  "com/google/flatbuffers/flatbuffers-java/23.5.26/flatbuffers-java-23.5.26.jar"
  "org/slf4j/slf4j-api/2.0.16/slf4j-api-2.0.16.jar"
  "org/slf4j/slf4j-simple/2.0.16/slf4j-simple-2.0.16.jar"
  "org/apache/arrow/arrow-dataset/18.3.0/arrow-dataset-18.3.0.jar"
)

count=0
for rel in "${JARS[@]}"; do
  dest="libs/$(basename "$rel")"
  if [ -f "$dest" ]; then echo "have  $dest"; count=$((count+1)); continue; fi
  curl -sfL --retry 3 -o "$dest" "$REPO/$rel" && echo "got   $dest" && count=$((count+1)) \
    || { echo "FAIL  $rel" >&2; exit 1; }
done
echo "$count jars present in libs/"
