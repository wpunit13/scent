# BENCHMARK RESULTS — Parquet vs Vortex in SCENT (consolidated)

One page for every measured number in this evaluation. Reproduce with `./run-all.sh full`;
real-shape and pointed/pruned legs via the commands under each section. JDK 25, macOS
aarch64. Sinks checksum-verified across formats except where noted; methodology per the
proposal summary (`ISSUE-PROPOSAL.md`).

## 1. Format ladder — synthetic slice (100M rows, region×5 keys, gaussian value)

| Leg | Full | Projected (2 of 4) |
|---|---|---|
| Vortex raw (`fold()` loops) | **0.69 s** | **0.44 s** |
| Parquet production (trino-parquet) | 1.58 s | 1.08 s |
| Adapter v1 (per-row getters) | 3.25 s | 2.95 s |
| Adapter v2 (materialize + bulk) | 2.61 s | 1.56 s |
| Adapter v3 (`decodeChunk`, reader held open) | 2.09-3.76 s | 2.23-3.96 s |

Sizes: CSV 2.8 GB → Vortex-default 364 MB vs Parquet 386 MB. `--compact` Vortex 237 MB but
2-2.7× slower reads (read-speed-for-size dial; consistent with upstream docs/explanation.md).

Key findings from this phase:
- v2 ≈ v3 ⇒ residual adapter cost is **not** lifetime/scan overhead; it is the mmap→heap
  crossing (`LongArrayBlock` needs heap `long[]`) + Block construction. Structural.
- Upstream `decodeChunk()` public API already provides caller-controlled chunk lifetime.
- `segmentIfPresent()` exists but is documented "Vortex-internal".

## 2. Real-shape gate (adversarial: 1200 skewed regions, ~35%-distinct ids, 8% nulls, bool)

| Axis | Parquet | Vortex | Winner |
|---|---|---|---|
| File size (100M rows) | **841 MB** | 1.1 GB | Parquet 1.31× |
| Projected (region+value) | 4.10 s | **2.51 s** | Vortex 1.63× |
| Full (5 cols) | **8.78 s** | 9.34 s | parity |

Verdict: advantages compress on real data; size inverts. Projected win survives.

## 3. Pointed queries (filters evaluated engine-side — the real Trino path)

Warm passes, 100M real-shape rows (`PointedQueryLeg`):

| Query | Parquet | Vortex | Winner |
|---|---|---|---|
| eq (region='r022') | 7.0 s | **5.4 s** | Vortex 1.3× |
| in3 (IN 3 keys) | 7.9 s | **5.9 s** | Vortex 1.34× |
| range (day between) | 3.2 s | **2.1 s** | Vortex 1.5× |
| combo (eq+range) | 5.9 s | **4.8 s** | Vortex 1.2× |
| eqproj (eq, sum value) | 6.1 s | **5.1 s** | Vortex 1.2×* |

*eqproj: times valid, matching counts (34,992) identical; sums differ due to a sink asymmetry
(Parquet `isNull` vs Vortex NaN path) — sink not citable for this row.

## 4. Vortex zone-map pruning (`ScanOptions.withFilter`) — the lever Parquet lacks

| Query | Parquet (engine filter) | Vortex pruned | Pruned vs Parquet |
|---|---|---|---|
| eq | 7.0 s | **0.25-0.30 s** | **~26×** |
| in3 | 7.9 s | **0.71-0.74 s** | **~11×** |
| combo | 5.9 s | **0.39-0.47 s** | **~14×** |
| range (90% sel.) | 3.2 s | **0.85 s** | ~3.7× |

Match counts identical to unpruned legs (semantics correct). **Translative finding:** a
SCENT cache hit IS the cache-key query (`WHERE region=X`), so with Vortex a 140M-row
partition's read costs proportional to matching zones — >10× on the cached-hot-read path,
available from the library today (no upstream issue needed for this part).

## 5. Overall verdict

- Projected-heavy, filter-heavy workloads (SCENT's): Vortex wins 1.2-1.6× unpruned, >10× pruned.
- Full-scan parity; size loss 1.31×. Strict dominance: none.
- Path forward logged in `ADAPTER-NOTES.md` (what to build) and `docs/tasks/todo.md`
  (decision ledger). Upstream ask: zero-copy Block contract — see `ISSUE-PROPOSAL.md`.

## 6. Parquet pushdown symmetry + bloom/sort experiments (real-shape 100M, 2026-11-23)

Closes the "is Parquet just layout-starved" objection. Parquet written for prunability
(sorted by region/day, 100k row-groups, region bloom filter — `SortedParquetWriteLeg`),
pushdown via ParquetSliceReader.openWithPredicate:

| Query | Parquet prod layout | Parquet sorted+push | rows pruned (sorted) |
|---|---|---|---|
| eq region | 5292 ms | **84 ms** | 130M → 1.3M read |
| in3 | 7039 ms | **162 ms** | 3.8M read |
| range (50% sel.) | 2991 ms | **769 ms** | 98.1M (correctly unpruned) |
| combo | 6078 ms | **89 ms** | 1.2M read |
| eqproj | 5304 ms | **48 ms** | 200k read |

- Bloom filter on **unsorted** data pruned **nothing** (`rows-read=100M` for all three
  queries) — trino-parquet's TupleDomain path does not consult Parquet bloom filters in
  Trino 483; only row-group min/max prunes. 100k row-groups alone: a wash.
- **Sort is rejected for SCENT**: cache hydration cannot predict access patterns; a
  layout tuned to one key shape bets against the workload. The 84 ms row stays logged
  as an upper bound only.

## 7. High-cardinality point lookups (customer_id eq, 30M distinct, 6 matches) — 2026-11-24

| Leg | Time | Prunes? |
|---|---|---|
| Vortex withFilter | 5038 ms | no (dict/zone-map can't help varbin @ 30M distinct) |
| Parquet prod layout | 7319 ms (100M read) | no |
| Parquet sorted+push | 5911 ms (100M read) | no (sorted by region/day, not customer) |
| Lance native push | **661 ms** | fastest, mechanism undisclosed (native scan/filter) |

Vortex's pruning lead is strictly a low-cardinality phenomenon. High-card point
lookups need an index layer in ANY format — future work, format-independent.

## 8. Lance — evaluated, removed from contenders

Full data in `bench/lance/NOTES.md`. 100M-row legs on both schemas: scan speed parity
with Parquet (full + projected), 3.1×/2.6× file size, 190 MB JNI dep. Filter push won
4-7× only against unprunable Parquet layout (superseded by section 6, where sorted
Parquet beats Lance push 10-15×). Sole residual claim: section 7's high-card push.
The "silent 0-fragment write blocker" was our repro bug (drained reader), retracted;
no upstream Lance issue warranted.

## 9. Net verdict (mixed workload: low-card group-bys + high-card lookups)

- Under "no predictable layout" (SCENT reality): Vortex wins the low-card half ~20×
  measured; all formats tie at "no prune" on high-card; Vortex additionally wins
  raw projected scans only IF the upstream zero-copy contract lands (option 2 of 3
  in `ISSUE-PROPOSAL.md`; options 1/3 are information, not performance).
- Paid by Vortex: 1.31× size, 1.44× slower unpruned projected scans, dict-only
  pruning reach.
- Either way: keep Parquet slices working; file the upstream issue; real-partition
  benchmark is the final gate before any switch.

## Caveats pinned to every table above

Synthetic/adversarial data, not a genuine production partition. macOS-only, single machine.
Hardwood Beta3 + Trino 483 SPI. eqproj sink asymmetry as noted. No pruning engaged in the
unfiltered legs (full-file decode both formats).
