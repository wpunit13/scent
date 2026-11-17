package bench;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;
import io.github.dfa1.vortex.core.model.ColumnName;
import io.github.dfa1.vortex.reader.Chunk;
import io.github.dfa1.vortex.reader.ScanIterator;
import io.github.dfa1.vortex.reader.ScanOptions;
import io.github.dfa1.vortex.reader.VortexReader;
import io.github.dfa1.vortex.reader.array.DoubleArray;
import io.github.dfa1.vortex.reader.array.IntArray;
import io.github.dfa1.vortex.reader.array.VarBinArray;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/**
 * Same-data, same-JVM, batch-vs-batch format comparison for the SCENT slice, ported from the
 * upstream ParquetVsVortexReadBenchmark methodology: Parquet via Hardwood's batch column API
 * (one-thread pool, like-for-like with Vortex's calling-thread scan), Vortex via chunk-level
 * fold loops. Files come from -Dbench.parquet / -Dbench.vortex. The sink sums match the
 * upstream benchmark's sums so results are comparable to their published table.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 3)
@Measurement(iterations = 5, time = 5)
@Fork(value = 3, jvmArgsAppend = {
        "--add-opens", "java.base/java.nio=ALL-UNNAMED",
        "--enable-native-access=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow"
})
public class FormatBench {
    private static final ColumnName REGION = ColumnName.of("region");
    private static final ColumnName VALUE = ColumnName.of("value");

    private Path parquetFile = Path.of(System.getProperty("bench.parquet", "data/pilot-prod.parquet"));
    private Path vortexFile = Path.of(System.getProperty("bench.vortex", "data/pilot.vortex"));
    private HardwoodContext singleThread = HardwoodContext.create(1);

    // ── Parquet: Hardwood batch API, one-thread decode pool ──────────────────

    /// Sum the projected columns' region lengths + value doubles, batch-wise.
    @Benchmark
    public double parquetProjected() throws IOException {
        double sink = 0.0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(parquetFile), singleThread);
             ColumnReaders crs = reader.columnReaders(ColumnProjection.columns("region", "value"))) {
            while (crs.nextBatch()) {
                int n = crs.getRecordCount();
                byte[][] regions = crs.getColumnReader("region").getBinaries();
                double[] values = crs.getColumnReader("value").getDoubles();
                for (int i = 0; i < n; i++) {
                    sink += regions[i].length + values[i];
                }
            }
        }
        return sink;
    }

    /// Full scan: all four columns decoded batch-wise, folded into one sink.
    @Benchmark
    public double parquetFull() throws IOException {
        double sink = 0.0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(parquetFile), singleThread);
             ColumnReaders crs = reader.columnReaders(
                     ColumnProjection.columns("region", "day", "value", "id"))) {
            while (crs.nextBatch()) {
                int n = crs.getRecordCount();
                byte[][] regions = crs.getColumnReader("region").getBinaries();
                long[] days = crs.getColumnReader("day").getLongs();
                double[] values = crs.getColumnReader("value").getDoubles();
                long[] ids = crs.getColumnReader("id").getLongs();
                for (int i = 0; i < n; i++) {
                    sink += regions[i].length + days[i] + values[i] + ids[i];
                }
            }
        }
        return sink;
    }

    // ── Vortex: chunk fold loops, calling thread ─────────────────────────────

    @Benchmark
    public double vortexProjected() throws IOException {
        double sink = 0.0;
        try (VortexReader reader = VortexReader.open(vortexFile);
             ScanIterator chunks = reader.scan(ScanOptions.columns(REGION, VALUE))) {
            while (chunks.hasNext()) {
                try (Chunk chunk = chunks.next()) {
                    VarBinArray region = (VarBinArray) chunk.columns().get(REGION).array();
                    DoubleArray value = (DoubleArray) chunk.columns().get(VALUE).array();
                    // Batch-style consumption like upstream: folds decode in tight loops
                    // instead of per-row virtual calls. Region: sum of byte-lengths via
                    // forEachByteLength (no per-row dispatch); value: fold.
                    double[] regionLen = {0};
                    region.forEachByteLength(len -> regionLen[0] += len);
                    sink += regionLen[0] + value.fold(0.0, Double::sum);
                }
            }
        }
        return sink;
    }

    @Benchmark
    public double vortexFull() throws IOException {
        double sink = 0.0;
        try (VortexReader reader = VortexReader.open(vortexFile);
             ScanIterator chunks = reader.scan(ScanOptions.all())) {
            while (chunks.hasNext()) {
                try (Chunk chunk = chunks.next()) {
                    VarBinArray region = (VarBinArray) chunk.columns().get(REGION).array();
                    DoubleArray value = (DoubleArray) chunk.columns().get(VALUE).array();
                    io.github.dfa1.vortex.reader.array.LongArray day =
                            (io.github.dfa1.vortex.reader.array.LongArray) chunk.columns().get(ColumnName.of("day")).array();
                    io.github.dfa1.vortex.reader.array.LongArray id =
                            (io.github.dfa1.vortex.reader.array.LongArray) chunk.columns().get(ColumnName.of("id")).array();
                    double[] regionLen = {0};
                    region.forEachByteLength(len -> regionLen[0] += len);
                    sink += regionLen[0] + value.fold(0.0, Double::sum)
                            + day.fold(0L, Long::sum) + id.fold(0L, Long::sum);
                }
            }
        }
        return sink;
    }
}
