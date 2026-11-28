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
- [ ] Vortex format evaluation — PROPOSAL VALIDATED AGAINST UPSTREAM SOURCE: the drafted
      upstream issue was over-asking. Three findings from bench/vortex-java-upstream source
      audit: (1) decoded arrays are backed EITHER by the mmap region OR the chunk arena;
      mmap-backed layouts (Flat leaves, dict segments) live in the READER's file arena —
      VortexReader.open maps the whole file into its own arena and javadoc says buffers stay
      valid zero-copy slices until THAT arena closes; (2) VortexReader.decodeChunk(idx,
      columns) is ALREADY PUBLIC and documented as a self-contained Chunk valid until closed
      and while the reader stays open — caller-controlled lifetime exists today;
      (3) segmentIfPresent() is marked "Vortex-internal" — our v2 adapter uses it; promote
      or switch to materialize(). CONTENTION: a zero-copy Trino-Block adapter may be
      buildable TODAY (hold reader open, decodeChunk per chunk, LongArrayBlock/DictionaryBlock
      mmap-backed, no per-column copy) — UNTESTED, and it is the next experiment before any
      upstream issue. The issue ask narrows to: is mmap-backed backing guaranteed per
      layout/encoding, and is holding the reader arena to keep pages sanctioned? Do not file
      until that experiment runs; bench keeps the scripts and adapter v3 slots in cleanly.
      V3 MEASURED: decodeChunk-based architecture (reader-held-open, self-contained chunks,
      public API only) = full 2.09-3.76 s / proj 2.23-3.96 s — statistically equal to scan-
      based v2 (2.61/1.56). That equality is the decisive finding: the residual cost is NOT
      scan-lifecycle or arena-lifetime overhead; it is the mmap-to-heap crossing (Trino's
      LongArrayBlock needs heap long[]; segment.toArray is one structural copy both
      architectures pay identically) plus Block construction. True zero-copy needs a custom
      Trino Block reading directly from MemorySegment — trino-parquet-class engineering.
      UPSTREAM ISSUE: now legitimate and fully scoped, with a two-architecture data trail;
      ask = sanctioned zero-copy Block construction over decoded segments (recipe or helper);
      update bench/ISSUE-PROPOSAL.md with the v2+v3 cells before posting.
      REAL-SHAPE GATE (the adoption precondition, DONE — bench/RealGateLeg.java +
      gen_real_csv.py, adversarial shape: 1200 skewed regions, ~35%-distinct customer_id,
      8% nulls, boolean; 100M rows; sinks verified identical): sizes Parquet 841 MB vs
      Vortex 1.1 GB (Parquet 1.31x — synthetic size win inverted); projected (region+value)
      Vortex 2.51 s vs Parquet 4.10 s (Vortex 1.63x — win HOLDS but shrunk from 2.5x);
      full (5 cols) Parquet 8.78 s vs Vortex 9.34 s (parity, synthetic 2.3x gone).
      POINTED-QUERY extension (bench/PointedQueryLeg.java, filters evaluated engine-side —
      real Trino path): all five shapes go to Vortex 1.2-1.5x (eq 1.3x, in3 1.34x, range 1.5x,
      combo 1.2x, eqproj 1.2x; eqproj sink broken by null-handling asymmetry — times valid).
      ZONE-MAP PRUNING (bench/PrunedVortexLeg.java, ScanOptions.withFilter — the lever
      Parquet-through-our-reader lacks): eq 0.25-0.30 s (~26x vs Parquet), in3 0.71 s (~11x),
      combo 0.39-0.47 s (~14x), range 0.85 s (~3.7x); match counts identical to unpruned legs.
      PRUNING IS THE TRANSLATIVE FINDING: SCENT's hit pattern IS the cache-key query
      (WHERE region=X), so with Vortex a slice read costs proportional to the matching zones,
      not the 140M-row slice size — >10x on the cached-read path for hot-key hits, free from
      the library, no upstream issue needed for THIS part. Adoption work it adds: predicate
      pushdown into the adapter (Trino TupleDomain -> ScanFilter at CachingPageSourceProvider).
      ISSUE PROPOSAL remains scoped to the Block-boundary zero-copy ask; the pruning story
      strengthens the case for filing. Full gate verdict: projected 1.63x + pruning >10x vs
      full-scan parity and size -1.31x — adoption case is workload-shaped (projection-heavy
      hit patterns), exactly like SCENT's.
      GATE VERDICT: on realistic shapes Vortex is NOT strictly dominant — it wins the
      projected case 1.63x (the common analytic case), ties full scan, loses size 1.31x.
      DECISION: file the upstream issue with the real-shape caveat attached (honest and
      strengthens it: "projected win survives real data at 1.63x; full-scan and size do
      not") — the zero-copy payoff then applies where it matters, projections. ADOPTION
      still gated on the post-blessing zero-copy build AND a real production partition
      (genuine data, not adversarial simulation) before any rollout.

## Follow-ups (2026-11-15 session)
- [ ] File the upstream vortex-java issue from bench/ISSUE-PROPOSAL.md (zero-copy Block
      construction over decoded segments; ask = which helper shape they'd bless, helper built
      via our PR). After blessing: build any shape they choose; then the deep side is ours —
      custom zero-copy Trino Block over MemorySegment + memory accounting + lifetime proof,
      trino-parquet-class complexity (3-6 focused weeks, bench/ is the regression harness).
      Adoption gate BEFORE any build: re-run bench/gen_csv.py against real production column
      distributions — the 2.3-2.5x may compress toward par on messier data, and then the
      weeks-long build never pays for itself. Full context and the four-rung measured ladder
      live ONLY in bench/ (self-contained by design); see bench/README.md for why it exists.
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
