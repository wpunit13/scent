# Proposal: documented lifetime/validity contract for decoded segments (Trino cache connector case study)

## 1. Question

We use vortex-java 0.20.0 as the slice format in a Trino cache connector. Today the only supported path from decoded segments to Trino column types is `segment.toArray(...)`, which copies from mmap to heap. We'd like to know which of these you would accept:

1. **Docs only (smallest).** A per-layout statement of which `Array` families are mmap-backed views and which are materialized copies. It would also say whether a segment may be held after `chunk.close()` while the `VortexReader` stays open. No new public API.
2. **A small accessor.** A supported replacement for what `segmentIfPresent()` does today, e.g. `asFixedWidthSegment()` per primitive family. It would be no-copy when segment-backed and a materialized copy otherwise, with the same lifetime statement.
3. **An explicit no.** If byte-level access is out of scope, one sentence in `docs/explanation.md` would send integrators to `toArray`.

We would implement (1) or (2) as a PR. We also want to know which parts of the API you consider stable before 1.0.

## 2. Why we're asking

- **Copy at the boundary.** Adapter v2 (`materialize()` + bulk `toArray`) and v3 (`VortexReader.decodeChunk`) have similar projected-scan cost (see 5.2 for variance). That points to the mmap-to-heap `toArray` crossing and Block construction, not scan or lifecycle overhead, as the residual versus raw `fold()`. **Profiled share of wall time in `toArray` + Block construction: `[TBD - async-profiler/JFR, % and absolute]`.** This number bounds the benefit, so we are measuring it before asking you to commit to anything.
- **Allocation pressure.** Under a concurrent engine, heap copies cost GC time and allocation rate as well as CPU. `[TBD - allocation rate (MB/s) and GC time for v2 vs a no-copy prototype, at N scan threads]`.
- **Pruning is separate context.** `ScanOptions.withFilter` zone-map pruning gave large gains on cache-key lookups (5.4). It is independent of this ask and works today.

## 3. API sketch (hypothetical, for discussion)

```java
// Option 2: sketch only, names are placeholders
public sealed interface FixedWidthSegment permits ... {
    MemorySegment segment();   // read-only; byte order documented
    PType ptype();
    long length();
    boolean isView();          // true: backed by reader mmap; false: materialized copy
}

// On the primitive array families:
FixedWidthSegment asFixedWidthSegment(SegmentAllocator fallback);
// Contract: valid until the owning VortexReader is closed (isView == true),
//           or until `fallback`'s lifetime ends (isView == false).
// Validity bitmaps: exposed separately, same lifetime rule.
```

Option 1 needs no code. It needs a table like this in the docs:

| Array family | Backing | Valid after `chunk.close()`? | Valid after `reader.close()`? |
|---|---|---|---|
| `[TBD]` | `[view / copy]` | `[yes/no]` | no |

## 4. Lifetime and safety plan (integrator side)

We understand a zero-copy Trino Block is a custom Block over `MemorySegment`, not a `LongArrayBlock`. That brings risks which we own and which should not become obligations for vortex-java:

- **Page lifetime.** Trino Blocks have no release hook, and Pages can outlive the scan (exchange buffers, spill, operator state). We would tie segment lifetime to Page reachability with a shared `Arena` plus a `Cleaner` or ref-count. The reader is closed only after all derived Blocks are unreachable. `[TBD - verify against Trino's Block lifecycle on the target version]`.
- **Use after unmap.** A Block read after its arena closes must fail with an exception, not a crash. FFM gives this for confined and shared arenas. We would test it explicitly.
- **Exchange and spill.** A custom Block needs a `BlockEncoding`. Our plan is to copy to a standard heap-backed encoding at serialization time. The copy is then paid only for pages that leave the fragment. The expected win is limited to scan -> filter/aggregate within one fragment.
- **Memory accounting.** Mapped memory is off-heap and invisible to the memory pool unless `getRetainedSizeInBytes()` reports it. We would define what it reports and measure the effect.
- **Operator fast paths.** Some operators may specialize on concrete Block types, so a custom Block could lose them. `[TBD - benchmark downstream operators (filter, hash agg, join build) over custom Block vs LongArrayBlock]`.
- **Doubles.** Trino 483 has no `DoubleArrayBlock`, so `f64` goes through `long` bits. A view-based Block can reinterpret bits without a copy. `[TBD - share of adapter cost from double columns]`.
- **mmap faults.** Page faults can block operator threads. Cold-cache behavior is in 5.3.
- **JDK.** vortex-java requires pure FFM on JDK 25. `[TBD - confirm Trino version's JDK baseline; otherwise describe the bridge]`.

If a Trino-side prototype shows these costs outweigh the gain, we will report that and withdraw option 2.

## 5. Evidence

### 5.1 Environment and method

- Hardware: `[TBD - CPU model, cores, RAM]`, macOS aarch64, Temurin JDK 25, heap `[TBD]`, GC `[TBD]`.
- Harness: JMH, forks `[TBD]`, warmup/measurement iterations `[TBD]`. Scan threads: `[TBD - single-threaded?]`.
- Cache state: warm page cache for all tables below. Cold: 5.3.
- Reported as median (min-max), n=`[TBD]`.
- Data: 100M rows each. **Synthetic:** 5-key dict utf8, I64, F64 (gaussian), I64. **Adversarial:** 1200-key skewed dict, I64, F64 (8% null), 35%-distinct varbin, boolean.
- Vortex: CLI-written default encodings (`[TBD - list encodings actually chosen per column]`). Parquet: Trino native writer, **GZIP**, row-group size `[TBD]`. `[TBD - repeat with ZSTD/Snappy; GZIP is CPU-heavy and may disadvantage Parquet]`.
- "Fingerprinted sinks": every leg writes a checksum of the values it reads, so all legs are verified to see identical data.

### 5.2 Scan ladder, synthetic data

| Leg | Full | Projected |
|---|---|---|
| Vortex raw (`fold()` loops, no engine objects) | 0.69 s | 0.44 s |
| Parquet (trino-parquet, vectorized) | 1.58 s | 1.08 s |
| Adapter v1 (per-row getters -> builder) | 3.25 s | 2.95 s |
| Adapter v2 (`materialize()` + bulk `toArray`, direct `LongArrayBlock`, bulk `DictionaryBlock` codes) | 2.61 s | 1.56 s |
| Adapter v3 (`decodeChunk`, reader held open) | 2.09-3.76 s | 2.23-3.96 s |

- Raw `fold()` vs Parquet: 2.29x full, 2.45x projected.
- Adapter v2 vs Parquet: 1.65x slower full, 1.44x slower projected.
- **v3 variance is wide.** `[TBD - cause (GC? page cache? JIT?) or re-run with tighter variance]`. Until then we only claim that v2 and v3 are in the same range, not that they are equal.
- Raw `fold()` builds no engine objects, so it is a lower bound, not a target.

### 5.3 Real-shape (adversarial) data

| Axis | Parquet | Vortex |
|---|---|---|
| File size | 841 MB | 1.1 GB |
| Projected (region + value) | 4.10 s | 2.51 s (1.63x) |
| Full (5 columns) | 8.78 s | 9.34 s (parity) |

Parquet is smaller on this data; the read-path gain is in projected scans. Cold-cache numbers: `[TBD]`.

Engine-side filters (applied to returned pages, no pruning; warm):

| Query | Parquet | Vortex | Ratio |
|---|---|---|---|
| `region = 'r022'` | 7.0 s | 5.4 s | 1.30x |
| `region IN (r001,r002,r003)` | 7.9 s | 5.9 s | 1.34x |
| `day BETWEEN 18300 AND 18664` (~90% selectivity) | 3.2 s | 2.1 s | 1.52x |
| eq + range | 5.9 s | 4.8 s | 1.23x |
| eq + `sum(value)` | 6.1 s | 5.1 s | 1.20x |

`[TBD - state exactly what evaluates the filter: our adapter's page filter vs a Trino operator]`.

### 5.4 Zone-map pruning (context only)

| Query | Parquet (**no predicate pushdown**) | Vortex `withFilter` |
|---|---|---|
| eq | 7.0 s | 0.25-0.30 s |
| IN-3 | 7.9 s | 0.71 s |
| combo | 5.9 s | 0.39-0.47 s |
| range | 3.2 s | 0.85 s |

- Match counts are identical to the unpruned legs.
- Data layout: `[TBD - is region clustered/sorted, or random across 1200 keys?]`.
- **`[TBD - re-run Parquet with TupleDomain pushdown (row-group stats, dictionary filtering) and restate]`.** The multiples above compare against Parquet with no pushdown and should not be read as a Parquet-vs-Vortex pruning comparison.

## 6. Why this fits vortex-java

`docs/explanation.md` lists "zero-copy" and "no virtual dispatch in hot loops" as principles. The consumer boundary is where this currently stops. The `performance` module already has a Parquet-batch comparison, and an "engine-vector materialization" leg would apply to any JVM engine, not just Trino. `[TBD - name other candidate consumers, if any]`.

## 7. Reproducer

`[TBD - repo/gist link]`. It contains the benchmark folder (`./run-all.sh full` regenerates every table), the three adapter generations, and raw JMH output.
