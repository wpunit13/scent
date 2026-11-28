# Lance integration notes — API surface, dependency graph, gotchas

Findings from the feasibility spike (lance-core 9.1.0-beta.8), recorded so the next
session doesn't rediscover them.

## Dependency graph (what actually needed fetching)

- `org.lance:lance-core:9.1.0-beta.8` — 190 MB fat jar: Java API + shaded or referenced
  Arrow + bundled Rust natives (`nativelib/{darwin-aarch64,linux-x86-64,linux-aarch64}/
  liblance_jni.{dylib,so}`) loaded via `org.questdb:jar-jni:1.1.1`.
- **Arrow runtime is NOT fully shaded in**: the pom declares `arrow-vector` 18.3.0 and
  friends as real dependencies; we fetched `arrow-vector`, `arrow-memory-core`,
  `arrow-memory-netty`, `arrow-c-data`, `arrow-dataset`.
- **Two non-obvious jars were required and are easy to miss:**
  - `org.apache.arrow:arrow-memory-netty-buffer-patch:18.3.0` — provides
    `io.netty.buffer.PooledByteBufAllocatorL` (referenced by arrow-memory-netty but NOT
    inside any netty-buffer release jar; it's an Arrow-side patch artifact).
  - `org.apache.arrow:arrow-vector-18.3.0-shade-format-flatbuffers.jar` — the
    flatbuf classes (`org.apache.arrow.flatbuf.*`) are only present in this
    classified jar, not in the main arrow-vector jar.
- Plus: netty-buffer/netty-common 4.1.118, guava, commons-lang3, protobuf-java,
  flatbuffers-java, slf4j-api + slf4j-simple (Arrow's allocator logs at class-init).

## API surface used

Write:
```java
Dataset.write()                          // static factory → WriteDatasetBuilder
    .allocator(alloc)
    .reader(ArrowFileReader)             // only reader/stream — NO VectorSchemaRoot entry point
    .uri(dir)
    .schema(schema)
    .execute();                          // → Dataset
```
Read:
```java
Dataset.open(uri, allocator) → dataset.newScan() → scanner.scanBatches()
// ArrowReader.loadNextBatch() → VectorSchemaRoot batches
```

## "Write-path blocker" — RETRACTED (was our bug, 2026-11-21)

The silent 0-fragment write was **our repro's bug**, not Lance's. `LanceWriteLeg`
drained the `ArrowFileReader` with `while (arrowReader.loadNextBatch()) { }` before
handing it to `Dataset.write()` — the comment claimed this put the pointer "at start"
but it advances to the end, so Lance received zero batches and dutifully created a
dataset with the schema and zero fragments. `LanceSmoke` worked because it passed a
fresh, unread reader. After removing the pre-consume: 100M rows, 4 columns, 1000
batches, `countRows=100000000`, full read-back checksum verified (`ProbeScan`).
Every previously "broke" variant kept that line, which is why they all failed
identically.

No upstream issue is warranted for this. Two small, honest integrator observations
remain (optional to raise later, neither claims a bug):
- A drained input reader produces a **silent 0-row dataset** instead of an error —
  an exception here would have saved us a day.
- `WriteDatasetBuilder` only accepts an `ArrowReader`/stream, so batch-shaped
  producers must stage into an Arrow file/stream first (bench cost of that round
  trip: ~1-2 s over the whole 100M-row populate).

Other write-path gotchas found during the working reruns:
- `Dataset.write()` fails with `Dataset already exists` on an existing directory
  (no overwrite default; bench legs delete the dir first).
- 190 MB fat jar + the Arrow jars listed above; natives load via jar-jni.
- Java bindings live in the Lance monorepo `java/` dir: github.com/lancedb/lance
  (there is no `lance-format/lance-java` or `lancedb/lance-java` repo).

## Smoke run facts

- `--enable-native-access=ALL-UNNAMED` required (JNI loader).
- `--add-opens java.base/java.nio=ALL-UNNAMED` required (Arrow's MemoryUtil reflection).
- Arrow allocates via netty `PooledByteBufAllocatorL` (patch jar) — works on JDK 25.
- Scanner supports projection (`columns`), filter string (`getFilter()` — SQL-ish,
  stringly-typed), limit, fragment ids. Substrait filter also available as an option.
- Schema mismatch / round-trip correctness verified manually in smoke (3 rows, values match).

## Benchmark results (100M rows, warm page cache, Temurin 25, same JVM as Parquet legs)

All legs use identical predicate semantics and verified match counts; the projected
read-back checksum matches the Parquet leg exactly (`679615db4d22862c`). Lance legs:
`LanceReadLeg.java` (scan) and `LanceRealLeg.java` (filters, `app` = Java-side filter
like Trino, `push` = ScanOptions.filter through Lance's own Rust engine).

Synthetic slice (region/day/value/id; 5-key dict, gaussian double):

| Leg | Parquet (prod reader) | Lance (JNI) | Ratio |
|---|---|---|---|
| Full scan (4 cols) | 1898-1977 ms | 1784-1912 ms | parity |
| Projected (region+value) | 1105-1208 ms | 1046-1151 ms | parity |
| File size | 386 MB (GZIP) | 1.2 GB | Lance 3.1x bigger |
| Write (incl. CSV staging) | - | 41 s | - |

Real-shape (gen_real_csv.py: 1200-key dict, 8% nulls, `customer_id` varbin,
`flag` bool) — filter query shapes:

| Query | Parquet engine-side | Lance app | Lance push | Push vs Parquet |
|---|---|---|---|---|
| eq `region='r022'` | 5292 ms | 2432 ms | 859 ms | 6.2x |
| in3 region IN | 7039 ms | 4624 ms | 1607 ms | 4.4x |
| range day BETWEEN | 2991 ms | 989 ms | 1153 ms | 2.6x |
| combo eq+range | 6078 ms | 4713 ms | 923 ms | 6.6x |
| eqproj + sum | 5304 ms | 2405 ms | 729 ms | 7.3x |

- Match counts identical across Parquet / Lance-app / Lance-push for every query.

### Symmetry rerun: Parquet written for prunability (2026-11-21)

Fairness fix after review: the table above pits Parquet-in-production-layout (1 row
group, random keys) against Lance's native push. The rerun gives Parquet the same
courtesy: real-shape CSV externally sorted by (region, day), written through the
production writer with 100k-row groups + region bloom filter
(`data/real-shape-sorted-prunable.parquet`, 784 MB, `SortedParquetWriteLeg`
+ `RealPushdownLeg`, 784 MB vs 841 MB unsorted — sorted+GZIP compresses better).

| Query | Parquet sorted+pushdown | Lance push | rows-read (Parquet) |
|---|---|---|---|
| eq | 84 ms | 859 ms | 1.30M of 100M |
| in3 | 162 ms | 1607 ms | 3.80M of 100M |
| range | 769 ms | 1153 ms | 98.1M of 100M (no prune, correct) |
| combo | 89 ms | 923 ms | 1.20M |
| eqproj | 48 ms | 729 ms | 200k |

Now Parquet wins every shape by 2.7x-15x. Note the range leg: row-group pruning
rightly declines on a 50%-selectivity range (98.1M read) yet is still faster than
 Lance's push. Unsorted-Parquet engine-side numbers (5292-7039 ms eq/in3) are
the price of the LAYOUT, not the format; a slice store that sorts/sizes itself
gets the pruning for free. Also disclosed: region skew means eq row-groups read
(1.3M) slightly overshoot matches (1.199M) — that is bloom+minmax granularity, normal.

Revised verdict: Lance's push multiple was mostly the Parquet layout's absence of
pruning, not Lance's own strength. In a symmetric comparison Parquet is strictly
better (smaller, faster, no JNI).
- eqproj sink differs from Parquet (Parquet skips NaN, Lance skips null) — sink not
  comparable for that query, times valid.
- Lance push numbers are NOT comparable to Vortex's `withFilter` pruning wins
  (0.25-0.30 s eq): pruning mechanics differ and Lance's exact behavior (statistics
  use, threading) is undisclosed; recorded as measured, interpreted cautiously.
- Lance push `range` is slower than app-side: pushdown re-materializes both columns
  after filtering, our app leg skips the value column reads for non-matching rows.

### Known bench-side defects fixed before these numbers
- Rows-only full-scan counting rode Arrow's lazy decode (fantasy 42 ms); full mode
  now consumes all four columns with a checksum.
- `LanceWriteLeg` lost 1 row per batch at the boundary (row carried fixed;
  99,999,000 -> 100,000,000).

### Verdict for SCENT
Lance ties Parquet on scan speed, loses badly on size (3.1x), adds a 190 MB JNI
dependency, and its headline wins (random access, vector search, deletion,
time-travel) target access patterns a slice cache does not have. The filter-push
multiple (4-7x) measured earlier was mostly the Parquet side's missing layout
(superseded by the symmetric rerun above). Recommendation: keep Parquet as the
slice format; Lance is logged as evaluated and rejected, no upstream issue filed
(no bug exists).
