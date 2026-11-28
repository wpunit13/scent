import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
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

import java.nio.channels.SeekableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

/**
 * Lance smoke test: batches built in VectorSchemaRoot are the natural flow (SCENT's populate
 * tee produces Pages). WriteDatasetBuilder only takes reader/stream, so batches land in a
 * temp Arrow *file* via ArrowFileWriter, then flow in through ArrowFileReader. This round
 * trip is benchmark-side cost the Lance write path imposes on an integrator like us — if
 * Lance gets a data(VectorSchemaRoot) entry point on the streaming builder, it vanishes.
 */
public final class LanceSmoke {
    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args[0]);
        Path arrowStage = Path.of(args[1]);
        Files.createDirectories(dir.getParent());
        Files.createDirectories(dir);
        BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);

        Schema schema = new Schema(List.of(
                new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null),
                new Field("region", FieldType.nullable(new ArrowType.Utf8()), null)));

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            BigIntVector ids = (BigIntVector) batch.getVector("id");
            VarCharVector regions = (VarCharVector) batch.getVector("region");
            ids.allocateNew(3);
            regions.allocateNew(3);
            for (int i = 0; i < 3; i++) {
                ids.setSafe(i, i);
                byte[] regionBytes = ("r" + (i % 2)).getBytes();
                regions.setSafe(i, regionBytes, 0, regionBytes.length);
            }
            ids.setValueCount(3);
            regions.setValueCount(3);
            batch.setRowCount(3);

            try (SeekableByteChannel channel = Files.newByteChannel(arrowStage,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING);
                 ArrowFileWriter writer = new ArrowFileWriter(batch, null, channel)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }

            try (var channel = Files.newByteChannel(arrowStage, StandardOpenOption.READ);
                 ArrowFileReader arrowReader = new ArrowFileReader(channel, allocator);
                 Dataset dataset = Dataset.write()
                         .allocator(allocator)
                         .reader(arrowReader)
                         .uri(dir.toString())
                         .schema(schema)
                         .execute()) {
                System.out.println("created, rows=" + dataset.countRows());
            }
        }

        try (Dataset dataset = Dataset.open(dir.toString(), allocator);
             var scanner = dataset.newScan()) {
            try (var batches = scanner.scanBatches()) {
                long rows = 0;
                while (batches.loadNextBatch()) {
                    VectorSchemaRoot b = batches.getVectorSchemaRoot();
                    rows += b.getRowCount();
                    BigIntVector idVec = (BigIntVector) b.getVector("id");
                    VarCharVector regionVec = (VarCharVector) b.getVector("region");
                    for (int i = 0; i < b.getRowCount(); i++) {
                        System.out.println("row id=" + idVec.get(i) + " region=" + regionVec.getObject(i));
                    }
                }
                System.out.println("read back rows=" + rows);
            }
        }
        Files.deleteIfExists(arrowStage);
        allocator.close();
    }
}
