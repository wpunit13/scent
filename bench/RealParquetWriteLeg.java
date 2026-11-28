package com.scent.trino.cache;

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.VarcharType;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * Production ParquetSliceWriter leg for the real-shape gate: same schema as
 * gen_real_csv.py (region, day, value, customer_id, flag), one row -> one page
 * (fine at 100M rows for the write cost; read legs use the writer's own output).
 */
public final class RealParquetWriteLeg {
    private static final List<String> COLUMN_NAMES = List.of("region", "day", "value", "customer_id", "flag");
    private static final List<String> TYPE_NAMES = List.of("varchar", "bigint", "double", "varchar", "boolean");
    private static final io.trino.spi.type.TypeManager TYPE_MANAGER = typeManager();

    public static void main(String[] args) throws Exception {
        Path csv = Path.of(args[0]);
        Path out = Path.of(args[1]);
        long t0 = System.nanoTime();
        long total = 0;
        try (ParquetSliceWriter.StreamingWriter writer = ParquetSliceWriter.open(
                out, COLUMN_NAMES, TYPE_NAMES, TYPE_MANAGER);
             BufferedReader reader = Files.newBufferedReader(csv, StandardCharsets.UTF_8)) {
            reader.readLine(); // header
            String line;
            BlockBuilder[] builders = newBuilders();
            int inBatch = 0;
            while ((line = reader.readLine()) != null) {
                String[] f = line.split(",", -1);
                VarcharType.VARCHAR.writeSlice(builders[0], io.airlift.slice.Slices.utf8Slice(f[0]));
                BigintType.BIGINT.writeLong(builders[1], Long.parseLong(f[1]));
                if (f[2].isEmpty()) {
                    builders[2].appendNull();
                } else {
                    DoubleType.DOUBLE.writeDouble(builders[2], Double.parseDouble(f[2]));
                }
                VarcharType.VARCHAR.writeSlice(builders[3], io.airlift.slice.Slices.utf8Slice(f[3]));
                BooleanType.BOOLEAN.writeBoolean(builders[4], Boolean.parseBoolean(f[4]));
                total++;
                if (++inBatch == 10_000) {
                    writer.write(flush(builders));
                    builders = newBuilders();
                    inBatch = 0;
                }
            }
            if (inBatch > 0) {
                writer.write(flush(builders));
            }
            writer.complete();
        }
        System.out.printf("parquet write-real: %d rows in %.1f s%n", total, (System.nanoTime() - t0) / 1e9);
    }

    private static Page flush(BlockBuilder[] builders) {
        Block[] blocks = new Block[builders.length];
        for (int i = 0; i < builders.length; i++) {
            blocks[i] = builders[i].build();
        }
        return new Page(blocks);
    }

    private static BlockBuilder[] newBuilders() {
        return new BlockBuilder[]{
                VarcharType.VARCHAR.createBlockBuilder(null, 10_000),
                BigintType.BIGINT.createBlockBuilder(null, 10_000),
                DoubleType.DOUBLE.createBlockBuilder(null, 10_000),
                VarcharType.VARCHAR.createBlockBuilder(null, 10_000),
                BooleanType.BOOLEAN.createBlockBuilder(null, 10_000)
        };
    }

    
    private static io.trino.spi.type.TypeManager typeManager() {
        return (io.trino.spi.type.TypeManager) java.lang.reflect.Proxy.newProxyInstance(
                io.trino.spi.type.TypeManager.class.getClassLoader(),
                new Class<?>[] {io.trino.spi.type.TypeManager.class},
                (proxy, method, arguments) -> {
                    if (!method.getName().equals("fromSqlType")) {
                        return null;
                    }
                    return switch ((String) arguments[0]) {
                        case "bigint" -> BigintType.BIGINT;
                        case "varchar" -> VarcharType.VARCHAR;
                        case "double" -> DoubleType.DOUBLE;
                        case "boolean" -> BooleanType.BOOLEAN;
                        default -> throw new IllegalArgumentException("Unexpected type: " + arguments[0]);
                    };
                });
    }
}
