import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.apache.arrow.vector.ipc.ArrowFileWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.lance.Dataset;

import java.io.BufferedReader;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

/**
 * Lance write leg: stream the gen_csv.py slice CSV into a Lance dataset through Lance's
 * Java API. Batches are built in VectorSchemaRoot (10k rows), staged into one Arrow temp
 * file per run via ArrowFileWriter, then Dataset.write() ingests everything. The staging
 * round trip is a known imposed cost of the current API (WriteDatasetBuilder takes
 * ArrowReader/stream, not VectorSchemaRoot) — disclosed in NOTES.md.
 *
 *   args: <csv> <datasetDir> [rowsPerBatch]
 */
public final class LanceWriteLeg {
    private static final Schema SCHEMA = new Schema(List.of(
            new Field("region", FieldType.nullable(new ArrowType.Utf8()), null),
            new Field("day", FieldType.nullable(new ArrowType.Int(64, true)), null),
            new Field("value", FieldType.nullable(new ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE)), null),
            new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null)));

    public static void main(String[] args) throws Exception {
        Path csv = Path.of(args[0]);
        Path datasetDir = Path.of(args[1]);
        int batchRows = args.length > 2 ? Integer.parseInt(args[2]) : 10_000;
        // Dataset.write() fails with "Dataset already exists"; bench legs always start clean.
        if (Files.exists(datasetDir)) {
            try (var walk = Files.walk(datasetDir)) {
                walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
        Files.createDirectories(datasetDir);

        BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        long total = 0;
        long t0 = System.nanoTime();

        // Stage file accumulates all batches, so Dataset.write() gets one continuous reader.
        Path stage = datasetDir.getParent().resolve("lance-stage-"
                + java.util.UUID.randomUUID() + ".arrow");
        VectorSchemaRoot writerRoot = VectorSchemaRoot.create(SCHEMA, allocator);
        try (SeekableByteChannel stageChannel = Files.newByteChannel(stage,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING);
             ArrowFileWriter stageWriter = new ArrowFileWriter(
                     writerRoot, null, stageChannel);
             BufferedReader reader = Files.newBufferedReader(csv, StandardCharsets.UTF_8)) {

            stageWriter.start();
            String header = reader.readLine(); // header skip
            String line = reader.readLine();
            while (line != null) {
                VectorSchemaRoot batch = writerRoot;
                try {
                    VarCharVector regionVec = (VarCharVector) batch.getVector("region");
                    BigIntVector dayVec = (BigIntVector) batch.getVector("day");
                    Float8Vector valueVec = (Float8Vector) batch.getVector("value");
                    BigIntVector idVec = (BigIntVector) batch.getVector("id");
                    int inBatch = 0;
                    while (inBatch < batchRows && line != null) {
                        String[] f = line.split(",", -1);
                        byte[] regionBytes = f[0].getBytes(StandardCharsets.UTF_8);
                        regionVec.setSafe(inBatch, regionBytes, 0, regionBytes.length);
                        dayVec.setSafe(inBatch, Long.parseLong(f[1]));
                        valueVec.setSafe(inBatch, Double.parseDouble(f[2]));
                        idVec.setSafe(inBatch, Long.parseLong(f[3]));
                        total++;
                        inBatch++;
                        line = reader.readLine();
                    }
                    regionVec.setValueCount(inBatch);
                    dayVec.setValueCount(inBatch);
                    valueVec.setValueCount(inBatch);
                    idVec.setValueCount(inBatch);
                    batch.setRowCount(inBatch);
                    stageWriter.writeBatch();
                }
                finally {
                    batch.close();
                }
            }
            stageWriter.end();
        }

        // Pre-ingest debug: verify the stage file has rows through the same reader path Lance will see.
        try (var debugChannel = Files.newByteChannel(stage, StandardOpenOption.READ);
             var debugReader = new ArrowFileReader(debugChannel, allocator)) {
            long debugRows = 0;
            int batches = 0;
            while (debugReader.loadNextBatch()) {
                debugRows += debugReader.getVectorSchemaRoot().getRowCount();
                batches++;
            }
            System.out.printf("stage debug: %d batches, %d rows%n", batches, debugRows);
        }
        // close debug reader so the channel is free before Lance opens another one.
        try (var stageChannel = Files.newByteChannel(stage, StandardOpenOption.READ);
             var arrowReader = new ArrowFileReader(stageChannel, allocator)) {
            try (Dataset dataset = Dataset.write()
                    .allocator(allocator)
                    .reader(arrowReader)
                    .uri(datasetDir.toString())
                    .schema(SCHEMA)
                    .execute()) {
                long rowCount = dataset.countRows();
                System.out.printf("lance write: %d rows (countRows=%d) in %.1f s%n",
                        total, rowCount, (System.nanoTime() - t0) / 1e9);
            }
        }
        Files.deleteIfExists(stage);
        allocator.close();
    }
}
