# Lance benchmark lab — Lance vs Parquet for the SCENT slice format

Independent from the Vortex evaluation (`bench/`): same discipline, same data generators,
self-contained folder, no cross-contamination. Everything here is Lance-vs-Parquet only.

## Status

**Done and rejected.** Write + read legs ran on 100M rows (synthetic slice and
real-shape), filters compared against Parquet engine-side. Results in
`NOTES.md` → "Benchmark results". Verdict: scan speed parity with Parquet, 3.1x file
size, 190 MB JNI dep, wrong access-pattern fit — evaluated and rejected, no upstream
issue filed.

Note: the earlier "silent 0-fragment write blocker" was our repro's bug (drained
reader), retracted in `NOTES.md`.

## What Lance is here

Org **`org.lance`**, artifact `lance-core` 9.1.0-beta.8 — the Lance file format's Java
binding. JNI into the Rust core (jar-jni loader, natives for darwin/linux x86-64 and
aarch64 bundled), Arrow-centric API: writes go through Arrow `VectorSchemaRoot`s
(via `Dataset.write()`), reads come back as Arrow batches (`scanner.scanBatches()`).

## The one structural caveat (disclosure for any Lance result)

Lance's Java surface is **JNI + Arrow-mediated**. Unlike vortex-java's pure-Java FFM
stack, every Lance read lands as Arrow `VectorSchemaRoot` batches; a Trino Block
adapter would go **Arrow → Block**, an extra conversion layer. Interpret absolute
numbers with that in mind, and any Lance-vs-Vortex-FFM comparison as API-shape-weighted.

Also: `lance-core` is **190 MB** (natives bundled), pulls Arrow + netty + guava into a
Trino plugin — the same deployment-tax class as `vortex-jni` had.

## Files

| Path | What |
|---|---|
| `fetch-libs.sh` | One-shot pinned jars fetch (Maven Central, ~200 MB) |
| `LanceSmoke.java` | Working feasibility spike: create → write → scan round-trip |
| `NOTES.md` | API findings, dependency graph, gotchas discovered so far |

## Reproduce

```sh
cd bench/lance
./fetch-libs.sh
export JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-25.jdk/Contents/Home
CP="$(ls libs/*.jar | tr '\n' ':')"
$JAVA_HOME/bin/javac -cp "$CP" -d bench-classes LanceSmoke.java
$JAVA_HOME/bin/java --enable-native-access=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED \
  -Xmx6g -cp "bench-classes:$CP" LanceSmoke data/smoke.lance data/smoke-stage.arrow
```
