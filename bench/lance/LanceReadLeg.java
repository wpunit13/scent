import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.lance.Dataset;
import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;

import java.util.List;

/**
 * Lance read leg. Same contract as the Parquet/Vortex legs: full scan (rows only) and
 * projected scan (region, value) with the identical per-row sink — region byte-length
 * + double bits. 3 warm passes each; pass 0 doubles as the cold pass.
 *
 *   args: <datasetDir> [passes]
 */
public final class LanceReadLeg {
    public static void main(String[] args) throws Exception {
        String uri = args[0];
        int passes = args.length > 1 ? Integer.parseInt(args[1]) : 3;
        try (var allocator = new RootAllocator(Long.MAX_VALUE);
             Dataset dataset = Dataset.open(uri, allocator)) {
            for (int pass = 0; pass < passes; pass++) {
                leg(dataset, "full", List.of("region", "day", "value", "id"), pass);
                leg(dataset, "proj", List.of("region", "value"), pass);
            }
        }
    }

    private static void leg(Dataset dataset, String mode, List<String> columns, int pass) throws Exception {
        long t0 = System.nanoTime();
        long rows = 0;
        long sink = 0;
        ScanOptions options = new ScanOptions.Builder().columns(columns).build();
        try (LanceScanner scanner = dataset.newScan(options);
             var batches = scanner.scanBatches()) {
            // Every mode consumes values: full reads all four columns, proj reads region+value.
            // Rows-only counting would ride Arrow's lazy decode and report fantasy numbers.
            while (batches.loadNextBatch()) {
                VectorSchemaRoot root = batches.getVectorSchemaRoot();
                rows += root.getRowCount();
                VarCharVector regionVec = (VarCharVector) root.getVector("region");
                Float8Vector valueVec = (Float8Vector) root.getVector("value");
                for (int i = 0; i < root.getRowCount(); i++) {
                    sink += (regionVec.getEndOffset(i) - regionVec.getStartOffset(i))
                            + Double.doubleToLongBits(valueVec.get(i));
                }
                if (mode.equals("full")) {
                    org.apache.arrow.vector.BigIntVector dayVec =
                            (org.apache.arrow.vector.BigIntVector) root.getVector("day");
                    org.apache.arrow.vector.BigIntVector idVec =
                            (org.apache.arrow.vector.BigIntVector) root.getVector("id");
                    for (int i = 0; i < root.getRowCount(); i++) {
                        sink += dayVec.get(i) + idVec.get(i);
                    }
                }
            }
        }
        double ms = (System.nanoTime() - t0) / 1_000_000.0;
        System.out.printf("%-6s %-7s %-5s %10.1f ms %12d rows%s%n",
                pass == 0 ? "cold" : "warm" + pass, "lance", mode, ms, rows,
                sink == 0 ? "" : " (sink=" + Long.toHexString(sink) + ")");
    }
}
