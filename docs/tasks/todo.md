# SCENT implementation todo

Queue order: T18 (per-split cache keys, next) → T11 (bucket subdivision) → T12–T14 (Phase 6 hardening).

## Phase 1 — Baseline & measurement
- [x] T1: Success criteria + benchmark harness
- [x] T2: Align config keys to ADR-006 (`cache.root`; dropped `cache.shared.memory`)
- [x] T3: Align README scope to ADRs (drop partial cache-hit)

### Checkpoint: Phase 1
- [x] Success criteria measurable; config consistent; README scope aligned

## Phase 2 — Content-addressable cache key (ADR-004)
- [x] T4: Structured `CacheKey(table, partition, version)`, default `version:none`
- [x] T5: Version in slice identity + parquet filename

### Checkpoint: Phase 2
- [x] Key structured and versioned, no behavior change

## Phase 3 — Durable storage (ADR-006 + ADR-011)
- [x] T6: Parquet read path — serve hits from disk
- [x] T7: Startup index — scan, validate, do not wipe
- [x] T7b: Hierarchical layout root/table/partition/version.parquet (ADR-006, flat-dir scaling fix)

### Checkpoint: Phase 3
- [x] Cache survives worker restart; parquet actually read

## Phase 4 — Source-outage resilience (S7)
- [x] T8: Connector-level metadata cache (outage-safe planning)

## Phase 4.5 — Durable planning notes (S7 follow-on)
- [x] T17: Lazy file sidecars for planning metadata — table note (handle, columns, types,
      schema shape) and slice note (the delegate's filtered handle) written next to the data
      they describe, on change only; read on in-memory miss at the existing fallback points.
      No boot-time preload (zero startup cost); no store interface (files are the only tier);
      note trust follows Phase 5 freshness; unreadable note degrades to in-memory fallback.
      Deviation from the original sketch: the slice note does NOT carry the split batch.
      Delegate split objects embed engine-owned serdes (Block, Type) that a plugin-side
      mapper cannot round trip, so the batch stays in-JVM; split generation after a restart
      leans on the delegate's own getSplits being source-free (true for postgres).

## Phase 5 — Freshness (ADR-007)
- [x] T9: `version:none` + refresh TTL
- [ ] T10: `version:max_updated_at` + `immutable`/`versioned` modes

> Design update (2026-10-18, revised same day per decision 8, landed 2026-10-19): TTL governs
> planning metadata as well as data slices. Cache becomes the first path tried for planning:
> fresh entries plan with zero source contact, expired entries refresh from the source, and a
> failed refresh fails the query — there is no grace window, because the cache is an accelerator,
> not a delegate replacement. Outage resilience for fresh entries comes free from the TTL bound.
> The T8 fallback machinery was deleted when cache-first landed. T17 notes carry fresh entries
> across a restart. Implementation notes: `cache.refresh.<schema>.<table>` per-table duration
> (airlift Duration); CachingTableHandle now carries a delegateHandleTrusted flag — a handle
> rebuilt from a planning note has lost the delegate-side predicate, so it may serve a cache hit
> but the page source refuses to drive a delegate read with it (the T9 e2e caught a poisoned
> slice: an expired repopulation with a note-rebuilt handle wrote the full 300-row table into the
> us-east slice, sum 22275 instead of 7425). The flag must survive the coordinator-worker wire:
> CachingTableHandle has exactly one @JsonCreator (the 6-arg form) — two annotated creators made
> the engine's typed Jackson module fail every TaskUpdateRequest with conflicting-creator errors.

## Phase 6 — Local-mode production hardening
- [ ] T18: Per-split cache keys for multi-split delegates (ADR-015) — restores ADR-004's `bucket` dimension and ADR-008 scope; prerequisite for T11
- [ ] T11: Bucket subdivision of coarse JDBC splits (ADR-012)
- [ ] T12: Affinity via `getAffinityKey` (ADR-005)
- [ ] T13: SIEVE eviction (ADR-010)
- [ ] T14: Single-flight populate (D3) — lock-file design agreed (empty = claimable, timestamp = heartbeat, takeover by atomic rename, losers continue uncached). Also collapse concurrent note rewrites (carry-over; see plan.md). Full flow and edge cases in plan.md.
- [ ] T15: Disk-only store — FileSliceStore replaces the memory tier; populate streams to Parquet (ADR-014)
- [x] T16: Per-table partition columns (CRITICAL — supersedes README out-of-scope entry; ADR-013)

### Checkpoint: Complete
- [ ] e2e covers restart survival, source outage, staleness, parallelism, reuse

## Later — storage evolution
- [ ] Migrate slice format parquet-avro → trino-parquet + trino-filesystem (drops ~68MB hadoop, keeps Parquet files)
- [ ] Format-version marker in filename/directory for deliberate old-file handling
- [ ] Evaluate Vortex file format as a production evolution of Parquet. Production slices are
      ~140M records per partition — large, repeatedly scanned, column-projected — so decode and
      conversion costs are live, not theoretical, and the tiny-e2e-slice argument does not
      apply. The comparison unit is the END-TO-END hit read (file → Trino Page), not raw format
      throughput: Parquet also pays decode (dictionaries, levels) plus Block/Page
      materialization; Vortex only wins if its decode + Block conversion beats that whole
      pipeline — vortex-java's zero-copy FFM MemorySegment reads are the candidate for a
      near-zero-copy Flat-layout Block view (the integration decision that decides it).
      READER EXISTS (changes the calculus): io.github.dfa1.vortex:vortex-reader:0.20.0 — pure
      Java, FFM (JDK 25+), no JNI, ~800KB, writer in Java too, cross-validated against the
      Rust reference + 398 real-world datasets, Apache-2.0. Dependency risk recorded: young
      project (low stars, small bus factor, AI-assisted codebase) — mitigated by
      cross-validation and permissive license. Remaining adapter work is now days-to-weeks,
      not months: Chunk/Arena lifecycle → ConnectorPageSource mapping, nullability,
      per-column layout policy. Gating facts: (1) gate 0, cheapest first: profile the existing
      ParquetSliceReader hit path on a production-shaped 140M-row slab — split decode vs
      Page/Block materialization vs rest; if conversion share is small, Vortex has little room
      and the question resolves before any adapter work; (2) benchmark on a throwaway branch
      (bench/vortex-parquet): JMH, worker JVM settings, same disk, whole-slice and 3-of-N
      projected reads, wall/CPU/RSS, file → Page for BOTH formats (no more lower-bound-only
      caveat); decision rule agreed up front, adopt only if p95 hit latency improves >=25% or
      RSS drop buys materially bigger per-worker cache. e2e keeps Parquet regardless
      (1 KB slices).

## Follow-ups (2026-11-15 session)
- [ ] Pushdown-failure backoff (TableMetadataCache, ~15 lines: failure-stamp map per
      table+domain) — only if SCENT ever runs against a source that HANGS on connect
      (firewall drop, filtered network), to bound down-source probes to one per refresh
      window. Measured not-needed today: a refused connect is instant, and the outage
      phase is zero-contact because handles re-trust during restart-survival (postgres
      still up at that point).
- [x] Outage e2e grep decision measured out: an untrusted note-rebuilt handle attempts ONE
      opportunistic applyFilter verify-pushdown during the outage (fails fast, data still
      fully cache-served), so counting it makes "no delegate call" fail by design. The
      check stays scoped to getTableHandle (planning refresh). Follow-up if we want literal
      zero-contact outage: move the untrusted-handle verify to the actual-miss path (worker
      side, at repopulate time) instead of planning time.
- [ ] Cache-dir naming rotation (2026-11-15): canonicalPartition switched to
      `col=value` segments (`region=eu-west`). Directories written by a pre-change
      build are unreachable to new builds — keys rotate, files are not deleted. Only
      matters if cache dirs are hand-copied between builds.
