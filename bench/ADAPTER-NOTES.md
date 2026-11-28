# ADAPTER NOTES — what the final SCENT Vortex integration must know

Implementation-first notes distilled from three adapter generations, the upstream source
audit, and every measured result here. If someone builds `VortexSliceReader` for production,
this is the field manual.

## Verified upstream API facts (0.20.0, source-audited)

- `VortexReader.open(path)` mmaps the whole file into a confined arena owned by the reader;
  all Array buffers are zero-copy slices of it until `reader.close()`. Holding the reader
  open is the sanctioned lifetime anchor for pages.
- `VortexReader.decodeChunk(index, columns)` — PUBLIC, documented self-contained chunk,
  valid until closed while the reader stays open. Alternative to streaming `scan()`;
  measured statistically equal — pick either. Streaming `scan()` + `chunk.close()` per
  iteration remains fine.
- `Array.materialize(SegmentAllocator)` returns the primary backing segment **no-copy** for
  `Materialized*`/`VarBin/Open-types`; lazy (ALP/FoR/zigzag) variants decode into the given
  allocator in a vectorizable loop; chunked/dict gather children (copy). This is the one
  materialization contract.
- `segmentIfPresent()` exists on every Array but is javadoc-marked **"Vortex-internal"** —
  the production adapter should either use `materialize()` everywhere or ask upstream to
  promote it (ISSUE-PROPOSAL.md asks for a documented zero-copy contract).
- Masked arrays: nullability is `MaskedArray(inner, BoolArray validity)`; test nulls via
  `validity.getBoolean(i)` (trailing bit layout, NOT an `isValid(i)` method).
- Dictionary varbin: `VarBinDictArray` exposes `values()` (zero-copy `VarBinOffsetArray`
  over dictionary entries), `dictCodesSegs()`, `dictCodesPType().byteSize()` (codes may be
  U8..I64 — bulk `toArray(ValueLayout)` then widen), `dictValOffsets()` with its own PType.
  The STRING cache inside `getString` is per-array; never per-row `getString` in hot paths.
- `PType.byteSize()` is the widths oracle for segment walks.
- Zone statistics for pruning: use `ScanOptions.withFilter(ScanFilter...)` — eq/in/range/
  isNull factories; zone maps prune at 8192-row granularity. No `or()` factory exists:
  express IN as multiple filtered scans and sum (equivalent work zone-wise).

## Adapter architecture (what we measured)

- **v1 (reject):** per-row getters + `BlockBuilder` per-position writes — worst path, 2-4×
  slower than Parquet production.
- **v2 (current baseline):** streaming `scan()`, per column: `materialize()`;
  fixed-width → `segment.toArray(ValueLayout)` → direct Trino array Block
  (`LongArrayBlock(positions, Optional.empty(), long[])`); dict varbin → `DictionaryBlock`
  with bulk-widened int[] codes; masked columns → pre-sized builder + `getBoolean` validity
  walk with `appendNull`; double column → per-position `writeDouble` into a builder (Trino
  483 SPI has **no DoubleArrayBlock** — biggest remaining per-position cost we found).
- **v3 (equal, keep as option):** `decodeChunk()`-driven, reader held open; same per-column
  work. Statistically equal to v2 — the residual is the mmap→heap copy + Block construction,
  not lifecycle. The production choice can be either; v3's random access may matter for
  per-split cache-key workloads later.

## Numbers (full ladder, gate, pointed, pruned)

See `RESULTS.md`. Headline for the production implementation: post-v2, expect ~1.4-1.9×
behind Parquet WITHOUT any of the below levers; the levers are where Vortex wins.

## The known optimization ladder (in order of measured impact)

1. **Zone-map pruning via predicate pushdown** (biggest, unlevered in the adapter yet):
   `CachingPageSourceProvider` already holds the per-slice `TupleDomain`; translate it to
   `ScanFilter` at hit time and push into `scan(options)`. Measured: eq hits → >10×
   (0.25-0.30 s vs 7.0 s Parquet). This is the single biggest lever and SCENT's shape is
   exactly the prunable one (slice identity = region/domain).
2. **Zero-copy Block over segments** (the only remaining structural gap, ours not theirs):
   custom `Block` implementation reading directly from `MemorySegment` for fixed-width
   null-free columns (LongArrayBlock-equivalent over the segment), sidestepping
   `toArray` + builder. trino-parquet-class effort (est. 3-6 weeks): retained-size
   accounting (`getRetainedSizeInBytes` / `retainedBytesForEachPart` must be correct for
   the engine's memory manager), region/slice semantics, lifetime proof vs engine page
   retention. Requires the upstream zero-copy contract (ISSUE-PROPOSAL.md) for the pages
   that outlive chunk.close(). Until that exists, the copied path is the only correct one —
   never hand Trino segments from a closed arena.
3. **Double columns:** SPI 483 lacks `DoubleArrayBlock`. Options: per-position writes into
   a pre-sized builder (current, correct), or ask Trino (not vortex) — or represent as
   fixed-width via `DoubleType` long-bits view if a future SPI adds the array block.
   Flagged, not blocked.
4. **Nullability fast path:** masked columns currently go through the per-position builder
   walk. A null-free column takes the direct-array path; a null-bearing one cannot use
   `LongArrayBlock(positions, Optional.empty(), ...)` — construct with the present-Optional
   variant (`Optional.of(nullMask)`) if building custom, or keep builder walk (correct,
   slower) today.

## Connector-side integration checklist (SCENT-specific, in build order)

- [ ] `VortexSliceStore`: mirror `FileSliceStore` (TTL/expiry/publish-rename) with
      `.vortex` extension; keys/identical layout via `CacheKey` — no identity change.
- [ ] `VortexSliceWriter`: use `vortex-writer` (public, chunk-streaming) in the
      `PopulatingPageSource` tee; default encodings, `--compact`-equivalent OFF (measured:
      compact trades speed for size and loses the read race in SCENT's shapes).
- [ ] `VortexSliceReader`: v2 architecture above + `ScanFilter` pushdown (lever 1).
- [ ] e2e: `find ... '*.parquet'` assertions in `e2e.sh` need the extension-aware variant.
      Config: `cache.format=vortex|parquet` property gate for parallel-run comparison.
- [ ] Rollout: parallel-run both formats on one worker cohort; compare hit-path latency
      and twice-populate cost with real partitions; only then flip.

## Pitfalls proven by experiment (do not rediscover)

- `--compact` encoding: 2-2.7× slower reads in our shapes — avoid for slices.
- Per-row `getString`/`getByteLength(i)` loops: 3-5× slowdown vs segment folds — never in
  hot paths; bulk `toArray`/`fold` only.
- Holding pages backed by closed-chunk arenas = IllegalStateException (FFM scope check)
  under load; only reader-anchored or copied memory may escape the chunk loop.
- `ParquetSliceReader` (production) enforces schema-match on `(int64 INTEGER(64,true))`
  etc. — whatever `VortexSliceWriter` signs into the file must be mirrored exactly when
  reading back (extent of our `ParquetSchemaMismatchException` equivalent).
