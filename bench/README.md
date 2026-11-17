# SCENT format benchmark lab — Parquet vs Vortex, adapter prototypes, upstream evidence

Self-contained by design: everything needed to regenerate, re-run, and extend the
Parquet-vs-Vortex format evaluation lives here and touches nothing else in the repo.

## Why this folder exists

The connector's hit-path storage format (today: Parquet via `ParquetSliceReader`/
`ParquetSliceWriter`) is a core architectural choice. This folder is the measured evidence
base for that choice — and the regression harness that keeps the answer honest:

- **Measured ladder** (100M-row production-shaped slice, sinks checksum-verified across legs):
  raw Vortex fold 0.69 s full / 0.44 s projected → production Parquet 1.58 / 1.08 →
  Trino adapters v1 3.25/2.95, v2 (vectorized) 2.61/1.56, v3 (decodeChunk) ≈ v2. Verdict:
  the format wins at the raw level; the residual gap is the mmap-to-heap Block crossing,
  a trino-parquet-class integration problem, documented in `ISSUE-PROPOSAL.md`.
- **Re-test instrument.** If the upstream zero-copy helper is ever built (or Trino gains a
  double Block), re-run `./run-all.sh full` and these legs answer instantly whether Vortex
  beats the Parquet path in SCENT. The decision lives in `docs/tasks/todo.md`, Follow-ups.
- **Isolation.** The three adapter generations, the JMH benchmarks, and this whole
  evaluation do not touch connector source, e2e, or docs — deliberately. If the format
  question is ever dropped, deleting `bench/` removes every trace.

## Layout

| Path | What |
|---|---|
| `ISSUE-PROPOSAL.md` | Ready-to-file upstream issue (zero-copy Block construction ask) |
| `run-all.sh` | One-command reproducible pipeline: generate data, write both formats, run two read legs. `./run-all.sh` = 2M-row pilot, `./run-all.sh full` = 100M rows |
| `gen_csv.py` / `gen_taxi_csv.py` | Production-shaped and taxi-shaped slice generators |
| `ReadBench.java`, `ParquetLeg.java`, `ParquetWriteLeg.java` | Hand-rolled legs: Vortex reader, production Parquet reader/writer (`com.scent.trino.cache` package — binds the real connector classes) |
| `VortexSliceReader.java` | Adapter v2: scan + `materialize()`/bulk-segment vectorized fill into Trino Blocks (dict varbin → `DictionaryBlock`) |
| `VortexSliceReaderV3.java` | Adapter v3: public `decodeChunk()` self-contained chunks, reader held open |
| `VortexAdapterLeg.java` / `VortexAdapterLegV3.java` | Adapters measured through the file → Page → per-row-Block-read path |
| `FormatBench.java` | Forked JMH: batch-vs-batch (Hardwood Parquet batch API vs vortex `fold()`), 3 forks × 5 iterations |
| `fetch-libs.sh` | One-shot download of the 16 pinned dependency jars from Maven Central (run once; requires network). Only sdks needed before `run-all.sh` |
| `README.md` | This file |
| `bench-cp.txt` | The classpath manifest the harness legs need (plugin jars + SPI + airflow slice) |
| `vortex-java-upstream/` | Shallow clone of dfa1/vortex-java (methodology reference; source audit target) |
| `data/` | Regenerable; ~3.5 GB at full scale. Deleting is safe — `run-all.sh` rebuilds |

## Reproduce

```sh
cd bench
export JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-25.jdk/Contents/Home  # JDK 25 required (vortex-java needs class file 69)
./fetch-libs.sh                 # once; downloads 16 pinned jars (~15 MB) from Maven Central
mvn -o clean package            # from repo root, once (provides target/classes + e2e/plugin jars)
./run-all.sh full               # ~10 min: regenerates data, runs everything, prints the table
# Faster sanity pass:
./run-all.sh                    # 2M-row pilot, ~1 min
```

## Notes

- Only `zstd-native-osx-aarch64` is fetched: other-platform contributors add their platform's `zstd-native-<os>-<arch>` jar line in `fetch-libs.sh` (the artifact exists for linux/windows, x86/aarch64).
- `bench-cp.txt` references absolute `~/.m2` paths for the SPI/slice/jts jars (Trino 483 SPI, airlift slice, jts-io-common); a fresh machine resolves them after any `mvn package` of the repo, or edit the paths.
- The upstream JMH `performance` module is not a published Maven artifact — running *their* benchmarks verbatim needs the `vortex-java-upstream/` clone (fetchable, not committed) plus a reactor `./mvnw package` on a networked machine. Our `FormatBench.java` ports their methodology with the published vortex jars, which is what the ladder numbers come from.
- The upstream JMH performance module also runs against our data if rebuilt separately; see
`ISSUE-PROPOSAL.md` for the published numbers we cross-checked ours against.
