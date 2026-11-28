import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.apache.arrow.vector.ipc.ArrowFileWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.lance.Dataset;
import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;

import java.io.BufferedReader;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Set;

/**
 * Lance filter leg on the real-shape schema (gen_real_csv.py: region/day/value/customer_id/flag).
 * write       : CSV -> stage Arrow file -> Dataset.write()
 * <query> app : projected scan (region,day,value), filter evaluated Java-side per row —
 *               identical predicate semantics to the Parquet PointedQueryLeg (what Trino pays).
 * <query> push: ScanOptions.filter — Lance's own expression engine, pushdown into scan.
 * Queries: eq | in3 | range | combo | eqproj (same shapes as PointedQueryLeg).
 *
 *   args: <mode> <csv-or-dataset> <out> [passes]
 */
public final class LanceRealLeg {
    private static final Schema SCHEMA = new Schema(List.of(
            new Field("region", FieldType.nullable(new ArrowType.Utf8()), null),
            new Field("day", FieldType.nullable(new ArrowType.Int(64, true)), null),
            new Field("value", FieldType.nullable(new ArrowType.FloatingPoint(
                    org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE)), null),
            new Field("customer_id", FieldType.nullable(new ArrowType.Utf8()), null),
            new Field("flag", FieldType.nullable(new ArrowType.Bool()), null)));

    record Query(double selectivityHint, long dayLo, long dayHi, boolean hasRange,
                 Set<String> regionSet, boolean sumValue) {}

    public static void main(String[] args) throws Exception {
        if (args[0].equals("write")) {
            write(Path.of(args[1]), Path.of(args[2]));
            return;
        }
        // args: <query> <eval> <dataset> [passes] [custValue]
        filter(Path.of(args[2]), args[1], args[0],
                args.length > 3 ? Integer.parseInt(args[3]) : 3,
                args.length > 4 ? args[4] : "c21089365");
    }

    private static void write(Path csv, Path datasetDir) throws Exception {
        if (Files.exists(datasetDir)) {
            try (var walk = Files.walk(datasetDir)) {
                walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
        Files.createDirectories(datasetDir);
        BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        long total = 0;
        long t0 = System.nanoTime();
        Path stage = datasetDir.getParent().resolve("real-stage-" + java.util.UUID.randomUUID() + ".arrow");
        VectorSchemaRoot writerRoot = VectorSchemaRoot.create(SCHEMA, allocator);
        try (SeekableByteChannel stageChannel = Files.newByteChannel(stage, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
             ArrowFileWriter stageWriter = new ArrowFileWriter(writerRoot, null, stageChannel);
             BufferedReader reader = Files.newBufferedReader(csv, StandardCharsets.UTF_8)) {
            stageWriter.start();
            reader.readLine(); // header
            String line = reader.readLine();
            while (line != null) {
                VarCharVector regionVec = (VarCharVector) writerRoot.getVector("region");
                BigIntVector dayVec = (BigIntVector) writerRoot.getVector("day");
                Float8Vector valueVec = (Float8Vector) writerRoot.getVector("value");
                VarCharVector custVec = (VarCharVector) writerRoot.getVector("customer_id");
                BitVector flagVec = (BitVector) writerRoot.getVector("flag");
                int inBatch = 0;
                while (inBatch < 100_000 && line != null) {
                    String[] f = line.split(",", -1);
                    byte[] r = f[0].getBytes(StandardCharsets.UTF_8);
                    byte[] c = f[3].getBytes(StandardCharsets.UTF_8);
                    regionVec.setSafe(inBatch, r, 0, r.length);
                    dayVec.setSafe(inBatch, Long.parseLong(f[1]));
                    if (f[2].isEmpty()) {
                        valueVec.setNull(inBatch);
                    } else {
                        valueVec.setSafe(inBatch, Double.parseDouble(f[2]));
                    }
                    custVec.setSafe(inBatch, c, 0, c.length);
                    flagVec.setSafe(inBatch, f[4].equals("true") ? 1 : 0);
                    total++;
                    inBatch++;
                    line = reader.readLine();
                }
                regionVec.setValueCount(inBatch);
                dayVec.setValueCount(inBatch);
                valueVec.setValueCount(inBatch);
                custVec.setValueCount(inBatch);
                flagVec.setValueCount(inBatch);
                writerRoot.setRowCount(inBatch);
                stageWriter.writeBatch();
            }
            stageWriter.end();
        }
        try (SeekableByteChannel stageChannel = Files.newByteChannel(stage, StandardOpenOption.READ);
             ArrowFileReader arrowReader = new ArrowFileReader(stageChannel, allocator);
             Dataset dataset = Dataset.write().allocator(allocator).reader(arrowReader)
                     .uri(datasetDir.toString()).schema(SCHEMA).execute()) {
            System.out.printf("real-shape lance write: %d rows (countRows=%d) in %.1f s%n",
                    total, dataset.countRows(), (System.nanoTime() - t0) / 1e9);
        }
        Files.deleteIfExists(stage);
        writerRoot.close();
        allocator.close();
    }

    private static void filter(Path datasetUri, String eval, String query, int passes, String custValue) throws Exception {
        if (query.equals("custeq") && eval.equals("app")) {
            // app path compares region/day predicates only; custeq means push legs measure Lance.
            throw new IllegalArgumentException("custeq is push-only for Lance (app predicate does not compare customer_id)");
        }
        Query q = switch (query) {
            case "eq" -> new Query(0.001, 0, 0, false, Set.of("r022"), false);
            case "in3" -> new Query(0.003, 0, 0, false, Set.of("r001", "r002", "r003"), false);
            case "range" -> new Query(0.5, 18300, 18664, true, null, false);
            case "combo" -> new Query(0.0005, 18300, 18664, true, Set.of("r022"), false);
            case "eqproj" -> new Query(0.001, 0, 0, false, Set.of("r081"), true);
            case "custeq" -> new Query(0.00003, 0, 0, false, null, false); // regionSet unused; cutomer checked below
            default -> throw new IllegalArgumentException(query);
        };
        String pushFilter = switch (query) {
            case "eq" -> "region = 'r022'";
            case "in3" -> "region IN ('r001','r002','r003')";
            case "range" -> "day BETWEEN 18300 AND 18664";
            case "combo" -> "region = 'r022' AND day BETWEEN 18300 AND 18664";
            case "eqproj" -> "region = 'r081'";
            case "custeq" -> "customer_id = '" + custValue + "'";
            default -> throw new IllegalArgumentException(query);
        };
        List<String> columns = switch (query) {
            case "range" -> List.of("day", "value");
            case "eqproj" -> List.of("region", "value");
            case "custeq" -> List.of("customer_id");
            default -> List.of("region", "day", "value");
        };
        try (var allocator = new RootAllocator(Long.MAX_VALUE);
             Dataset dataset = Dataset.open(datasetUri.toString(), allocator)) {
            for (int pass = 0; pass < passes; pass++) {
                long t0 = System.nanoTime();
                long matches = 0;
                long sink = 0;
                ScanOptions.Builder ob = new ScanOptions.Builder().columns(columns);
                if (eval.equals("push")) {
                    ob.filter(pushFilter);
                }
                try (LanceScanner scanner = dataset.newScan(ob.build());
                     var batches = scanner.scanBatches()) {
                    while (batches.loadNextBatch()) {
                        VectorSchemaRoot root = batches.getVectorSchemaRoot();
                        VarCharVector regionVec = (VarCharVector) root.getVector("region");
                        BigIntVector dayVec = (BigIntVector) root.getVector("day");
                        Float8Vector valueVec = (Float8Vector) root.getVector("value");
                        int n = root.getRowCount();
                        for (int i = 0; i < n; i++) {
                            if (q.hasRange() && (dayVec.get(i) < q.dayLo() || dayVec.get(i) > q.dayHi())) {
                                continue;
                            }
                            if (q.regionSet() != null) {
                                String region = new String(regionVec.get(i), StandardCharsets.UTF_8);
                                if (!q.regionSet().contains(region)) {
                                    continue;
                                }
                            }
                            matches++;
                            if (q.sumValue() && !valueVec.isNull(i)) {
                                sink += Double.doubleToLongBits(valueVec.get(i));
                            }
                        }
                    }
                }
                double ms = (System.nanoTime() - t0) / 1_000_000.0;
                System.out.printf("%-6s lance %-7s %-7s %10.1f ms %12d matches%s%n",
                        pass == 0 ? "cold" : "warm" + pass, query, eval, ms, matches,
                        sink == 0 ? "" : String.format(" (sink=%016x)", sink));
            }
        }
    }

}
