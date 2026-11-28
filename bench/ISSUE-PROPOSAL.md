# Segment lifetime/validity contract — would you bless one? (Trino cache connector, benchmarks included)

## The question

We use vortex-java 0.20.0 as the slice format in a Trino cache connector. The only supported path from your decoded segments to Trino's column types is `segment.toArray(...)` — a copy from mmap to heap on every read. Which of these would you accept?

1. **Docs only.** A per-layout statement of which `Array` families are mmap-backed views and which are arena copies, and whether a segment may outlive `chunk.close()` while the reader stays open.
2. **A small accessor.** A supported replacement for what `segmentIfPresent()` does today (it's marked Vortex-internal), e.g. `asFixedWidthSegment()` per primitive family — no-copy when segment-backed, materialized copy otherwise, same lifetime statement.
3. **An explicit no.** One line in `docs/explanation.md` ("byte-level access is out of scope; use `materialize()`") and we stop asking.

We'd implement (1) or (2) as a PR, and we'd like to know which parts of the API you consider stable before 1.0.

## Why we're asking

We built the Trino adapter two ways and measured both. The short version: your formats and kernels are fast — raw consumption beats our Parquet path at every filtered/projected shape, and zone-map pruning is spectacular on our workload. The one thing we can't cross is the copy at the boundary:

- Every read pays `materialize()` → `toArray` → heap, then either per-position builder writes or `LongArrayBlock` construction. Instrumented on the projected path: **segment/toArray is only ~2% of wall time (35 ms), Block construction ~8% (179 ms), allocation is 5.7 GB per 100M-row scan**, and the rest is per-row consumption of the returned heap-backed pages. A zero-copy Block reading your segments directly removes the copy *and* changes what the per-row consumption costs — but building it against the current API means depending on a method your docs call Vortex-internal, with undocumented lifetime.
- What we do **not** claim anymore: that `toArray` alone explains the adapter-vs-raw gap. The 90% bucket dominates, and profiling that split further is our job, not yours. The ask is about the copy, the allocation, and giving integrators a sanctioned way to build engine views.

Pattern we observed in the source (your confirmation is the ask): **views are reader-anchored; decode output is chunk-arena-anchored.** If that's right and blessed, an integrator can hold the reader open, keep pages valid for the engine's lifetime, and build engine Blocks straight over the segments.

## What we measured

Everything reproduces from one folder (`./run-all.sh full`, branch link in 6). 100M rows per dataset, sinks checksummed across legs. Warm page cache; JMH 3 forks × 5 iters for library legs, min–max of warm passes for the adapter legs.

**Synthetic slice** (5-key dict utf8, I64, F64, I64; one Parquet row group; GZIP — our production codec):

| Leg | Full | Projected |
|---|---|---|
| Vortex raw (`fold()` loops, no engine objects) | 0.69 s | 0.44 s |
| Parquet (trino-parquet, vectorized) | 1.58 s | 1.08 s |
| Adapter v1 (per-row getters → builders) | 3.25 s | 2.95 s |
| Adapter v2 (`materialize()` + bulk `toArray`, `LongArrayBlock`, bulk `DictionaryBlock`) | 2.61 s | 1.56 s |
| Adapter v3 (`decodeChunk`, reader held open, 6 passes) | 2.06-2.76 s | 1.49-2.10 s |

v3 ≈ v2 within variance — so the residual vs raw is the segment→heap crossing plus Block construction, not scan or lifecycle overhead. (An earlier 3.76 s outlier was a 3-pass artifact; retracted.)

**Adversarial slice** (1200-key skewed dict, 8% nulls, 35%-distinct varbin, boolean):

| Axis | Parquet | Vortex |
|---|---|---|
| File size | **841 MB** | 1.1 GB |
| Projected (region+value) | 4.10 s | **2.51 s** (1.63×) |
| Full (5 cols) | **8.78 s** | 9.34 s (parity) |

**Pointed queries, filters applied engine-side** (warm; no pruning engaged — both formats scan and decode everything, and filter):

| Query | Parquet | Vortex | Speedup |
|---|---|---|---|
| `region = 'r022'` | 7.0 s | **5.4 s** | 1.30× |
| `region IN (r001,r002,r003)` | 7.9 s | **5.9 s** | 1.34× |
| `day BETWEEN 18300 AND 18664` (~90% sel.) | 3.2 s | **2.1 s** | 1.52× |
| eq + range | 5.9 s | **4.8 s** | 1.23× |
| eq + projected `sum(value)` | 6.1 s | **5.1 s** | 1.20× |

**Zone-map pruning** (`ScanOptions.withFilter`; match counts identical to the unpruned legs). Disclosure: `region` is uniformly random over 1200 keys, so min/max stats can't prune this — the gains come from the dictionary-aware zone path (`DictFilter`), visible in the reader source. Parquet side has no pushdown wired through our (single-row-group) files, so this table is Vortex-pruned vs both-unpruned, not Parquet-pruned vs Vortex-pruned:

| Query | Parquet (unpruned) | Vortex `withFilter` |
|---|---|---|
| eq | 7.0 s | **0.25-0.30 s** (~26×) |
| IN-3 | 7.9 s | **0.71 s** (~11×) |
| eq + range | 5.9 s | **0.39-0.47 s** (~14×) |
| range | 3.2 s | **0.85 s** (~3.7×) |

Pruning works today and is independent of this ask — mentioning it because it's the same zero-copy question at a different layer: the pruned path returns tiny row counts per zone, where per-position copies hurt proportionally the most.

## If you bless it, what we take on

A zero-copy Trino Block is a custom `Block` over `MemorySegment` — our risk, our work, not yours. Sketch of what we'd own:

- **Page lifetime:** build Blocks only from reader-anchored segments; hold the reader open until all derived Blocks are unreachable; copy any chunk-arena segment to heap before its chunk closes. Use-after-unmap must throw, not crash — FFM gives that, we'd test it.
- **Spill/exchange:** custom Blocks need a `BlockEncoding`; we'd copy to a standard heap encoding at serialization, paying only for pages that leave the fragment.
- **Memory accounting:** report the reader's mapped size as retained so the engine's memory pools see it.
- **Operator fast paths:** known risk — some operators specialize on concrete Block types. If we proceed, we'll benchmark filter/hash-agg/join-build vs `LongArrayBlock` before adopting, and report honestly either way.
- **Doubles:** Trino 483 lacks `DoubleArrayBlock`; view-based long-bits reinterpretation removes the per-position writes for the `f64` column (cost split per column type not yet profiled).
- If the prototype shows the costs outweigh the gain, we report that and withdraw.

More detail on the integration plan than any reviewer should read in an issue lives in our notes; happy to share.

## Why this fits vortex-java

`docs/explanation.md` already states "zero-copy" and "no virtual dispatch in hot loops" as principles — the consumer boundary is where that currently stops. An "engine-vector materialization" leg in the `performance` module (it already has the Parquet-batch comparison) would make this first-class for any JVM engine that keeps decoded vectors per chunk while operators consume them.

## Reproducer

Branch `bench/vortex-vs-parquet` on `github.com/wpunit13/scent` — committed folder `bench/` containing the harness, data generators, three adapter generations (optimization trail included for audit), `run-all.sh` (regenerates every table from scratch), consolidated results (`RESULTS.md`), and the integration notes (`ADAPTER-NOTES.md`). JDK 25, macOS aarch64 (Apple M1 Pro, 16 GB, G1). Raw JMH output available on request.
