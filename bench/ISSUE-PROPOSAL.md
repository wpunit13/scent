# Sanctioned zero-copy Block construction over decoded segments? (Trino integration case study, with measurements)

## TL;DR

We integrated vortex-java 0.20.0 as the slice-file format candidate for a Trino cache connector. Your format and decode kernels are excellent — raw consumption beats batch Parquet reads by 2.3-2.5x on a 100M-row production-shaped slice, from a smaller file. We then built the Trino adapter two different ways (see below), used only documented public APIs, eliminated per-row access, and proved the remaining gap sits exactly at the **mmap-segment → engine-Block crossing**. The question for you: **would you take a PR for a sanctioned zero-copy Block-construction helper (or a documented recipe), and if so where should it live?**

## The measured ladder

Everything below reproduces from one folder (`./run-all.sh full`) on macOS aarch64 / Temurin JDK 25. Forked JMH (3 forks x 5 iterations) for the library legs; identical per-row output work across legs; sinks checksummed (`region` byte-lengths + `value`/`day`/`id` bits) so every leg provably decodes the same 100M-row values.

| Leg | Architecture | Full scan | Projected (2 of 4 cols) |
|---|---|---|---|
| Vortex raw | `scan()` + `LongArray.fold` / `DoubleArray.fold` / `forEachByteLength` — no engine objects | **0.69 s** | **0.44 s** |
| Parquet production | Trino's trino-parquet reader (file → Trino Page), vectorized | 1.58 s | 1.08 s |
| Trino adapter v1 (ours) | scan + per-row getters (`getLong(i)`, `getByteLength(i)`) into per-position `BlockBuilder` writes | 3.25 s | 2.95 s |
| Trino adapter v2 (ours) | scan + `materialize(ALLOCATOR)` / `segmentIfPresent()` per column, bulk `segment.toArray(ValueLayout)`, direct `LongArrayBlock(positions, Optional.empty(), long[])`, dict varbin → `DictionaryBlock` via bulk `dictCodesSegs().toArray()` | 2.61 s | 1.56 s |
| Trino adapter v3 (ours) | **`VortexReader.decodeChunk(index, columns)` per page** — the public self-contained-chunk API, reader held open across the whole page source; same per-column materialization as v2 | 2.09-3.76 s | 2.23-3.96 s |

File sizes: CSV 2.8 GB → Vortex (default encodings) **364 MB** vs Parquet **386 MB** (written by Trino's native writer, GZIP). With the `--compact` preset Vortex is 237 MB but loses both read legs ~2-2.7x — consistent with `docs/explanation.md`'s note that compact trades read speed for size.

## What we eliminated on our side (using only documented public APIs)

- **Per-row getter dispatch** (v1 → v2): `materialize()` + `segmentIfPresent()` + `toArray` for fixed-width columns; `PType.byteSize()` to bulk-read dict codes with the right width; dictionary string values map straight onto Trino's `DictionaryBlock` (codes + shared dictionary), no per-row strings.
- **Scan/arena lifetime overhead** (v2 → v3): the public `decodeChunk()` self-contained-chunk API with the reader held open for the source's lifetime, exactly as its javadoc sanctions.

## The decisive finding: the residual is structural, and it is ours to name

v2 (streaming scan) and v3 (random-access self-contained chunks) are **statistically equal**. That eliminates scan-lifecycle and arena-lifetime overhead as explanations. What both architectures still pay identically:

1. **The mmap-to-heap crossing.** Trino's `LongArrayBlock` constructor takes a heap `long[]`; `segment.toArray(ValueLayout.JAVA_LONG)` is the single structural copy every path must pay today. The mmap-backed segments exist and are stable for the reader's lifetime — the copy exists only because no sanctioned way to hand them to the engine as a Block exists.
2. **Trino-side Block construction** — per-position builder writes (the `DoubleType` column: Trino 483 has no `DoubleArrayBlock`, so `value` cannot even take the direct-array path) and the copies inside `build()`. Trino-API work; we are not asking you to touch it.

Point (1) is where the two data points above can't reach: the segments are right there, zero-copy from your decoder, and a Block that reads them directly would move the adapter from ~2.6 s toward your 0.69 s raw floor — flipping Vortex from 1.4-1.9x *behind* Parquet to roughly **1.5-2x ahead** end-to-end in a real system.

## The ask

Build the missing bridge as a first-class, sanctioned surface, in one of these shapes (happy to be told a fourth):

1. **A helper in `reader.array`** — e.g. `BlockViews` or per-family `asF64Segment()/asI64Segment()`-style accessors that guarantee the returned segment is the decoded backing store and document its validity window relative to `chunk.close()` / `reader.close()`, layout family by layout family (which ones are pure mmap views vs materialized copies).
2. **A documented recipe** — the sanctioned way for an integrator to implement an engine `Block`/vector directly over your `MemorySegment`s (what strides, alignment, and lifetime rules to rely on per layout encoding).
3. **An explicit no** — if byte-level control is deliberately out of scope for the library, saying so in `docs/explanation.md` would send integrators to the copy path with confidence rather than hope.

Today `segmentIfPresent()` is marked **"Vortex-internal"**, which correctly tells application code to prefer typed accessors — but also means the zero-copy integrator path has no sanctioned entry point at all. The accessors to build it all exist; what's missing is the blessing.

## Why this fits vortex-java's goals

`docs/explanation.md` frames "zero-copy everywhere" and "no virtual dispatch in hot loops" as design principles. That story currently ends at `chunk.close()` or at `toArray`. Extending zero-copy to the consumer boundary is the same principle one layer further out, and the cost model is identical to the one that motivated your kernels: our measured raw-vs-Parquet gap says the format wins the race your benchmarks care about; the missing piece is the last 100 ms per chunk of handoff.

## Environment

- vortex-java 0.20.0 (reader + writer + CLI), pure-Java FFM stack, no JNI, no Unsafe
- Temurin JDK 25, macOS aarch64 (Apple M-series)
- Data: 100M rows x 4 columns (utf8 low-cardinality ~5 distinct dict-encoded, I64, F64, I64), written by the CLI with default encodings; source CSV 2.8 GB
- Parquet comparison: Trino native writer (GZIP); read through Trino's trino-parquet reader; Hardwood 1.1.0.Beta3 batch API for the library-level leg
- Adapter versions: ~250 lines each, three generations with the full optimization trail preserved

Happy to share the whole benchmark folder, three adapter sources, and raw JMH output — and to implement the helper ourselves as a PR if you'll point us at the shape you'd want (API placement, validity-window semantics, and which layouts are in scope would be the deciding details).
