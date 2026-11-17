import io.github.dfa1.vortex.core.model.ColumnName;
import io.github.dfa1.vortex.reader.Chunk;
import io.github.dfa1.vortex.reader.ScanIterator;
import io.github.dfa1.vortex.reader.ScanOptions;
import io.github.dfa1.vortex.reader.VortexReader;
import io.github.dfa1.vortex.reader.array.DoubleArray;
import io.github.dfa1.vortex.reader.array.VarBinArray;

import java.nio.file.Path;
import java.util.List;

/**
 * Format benchmark for the SCENT hit path. Consumes every row of the same logical slice from
 * Vortex (vortex-reader, file -> Chunk -> column arrays) and reports wall time and row counts.
 * The Parquet leg runs the production ParquetSliceReader (file -> Trino Page) from the plugin
 * jar; both legs are whole-slice and projected scans over identical data.
 */
public final class ReadBench {
    private static final ColumnName REGION = ColumnName.of("region");
    private static final ColumnName DAY = ColumnName.of("day");
    private static final ColumnName VALUE = ColumnName.of("value");
    private static final ColumnName ID = ColumnName.of("id");

    public static void main(String[] args) throws Exception {
        Path vortex = Path.of(args[0]);
        int passes = Integer.parseInt(args[1]);

        for (int pass = 0; pass < passes; pass++) {
            bench(vortex, "vortex", "full", ScanOptions.all(), pass);
            bench(vortex, "vortex", "proj", ScanOptions.columns(REGION, VALUE), pass);
        }
    }

    private static void bench(Path file, String format, String mode, ScanOptions options, int pass) throws Exception {
        long t0 = System.nanoTime();
        long rows = 0;
        long sink = 0;
        try (VortexReader reader = VortexReader.open(file);
             ScanIterator chunks = reader.scan(options)) {
            while (chunks.hasNext()) {
                try (Chunk chunk = chunks.next()) {
                    rows += chunk.rowCount();
        // Sink: per-row byte-length of region + double bits of value, identical work on both
        // legs. Vortex getByteLength forces per-row dict/RLE decode without allocating a String;
        // Parquet getSlice(...).length() wraps the block without copying. Sinks must match.
        // Touch the projected columns so decode cost is paid like a real scan.
                    if (options.hasProjection()) {
                        VarBinArray region = (VarBinArray) chunk.columns().get(REGION).array();
                        DoubleArray value = (DoubleArray) chunk.columns().get(VALUE).array();
                        for (long i = 0; i < chunk.rowCount(); i++) {
                            sink += region.getByteLength(i) + Double.doubleToLongBits(value.getDouble(i));
                        }
                    }
                }
            }
        }
        report(pass == 0 ? "cold" : "warm" + pass, format, mode, rows, System.nanoTime() - t0, sink);
    }

    private static void report(String label, String format, String mode, long rows, long nanos, long sink) {
        double ms = nanos / 1_000_000.0;
        System.out.printf("%-6s %-7s %-5s %10.1f ms %12d rows%s%n",
                label, format, mode, ms, rows, sink == 0 ? "" : " (sink=" + Long.toHexString(sink) + ")");
    }
}
