package com.scent.trino.cache;

import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * Writes the benchmark slice through the production ParquetSliceWriter so the Parquet leg uses
 * byte-for-byte the schema and encoding the real cache would hold. Reads the same CSV the
 * Vortex leg imports, batches rows into Pages, publishes with the standard temp+rename flow.
 */
public final class ParquetWriteLeg {
    private static final List<String> COLUMN_NAMES = List.of("region", "day", "value", "id");
    private static final List<String> TYPE_NAMES = List.of("varchar", "bigint", "double", "bigint");
    private static final int BATCH = 65536;

    public static void main(String[] args) throws Exception {
        Path csv = Path.of(args[0]);
        Path out = Path.of(args[1]);
        long t0 = System.nanoTime();

        try (ParquetSliceWriter.StreamingWriter writer = ParquetSliceWriter.open(
                out, COLUMN_NAMES, TYPE_NAMES, typeManager());
             BufferedReader reader = Files.newBufferedReader(csv, StandardCharsets.UTF_8)) {
            reader.readLine(); // header
            String line;
            long total = 0;
            while ((line = reader.readLine()) != null) {
                String[] f = line.split(",", -1);
                Page page = page(f[0], Long.parseLong(f[1]), Double.parseDouble(f[2]), Long.parseLong(f[3]));
                writer.write(page);
                total++;
            }
            writer.complete();
            System.out.printf("parquet write: %d rows in %.1f s%n", total, (System.nanoTime() - t0) / 1e9);
        }
    }

    private static Page page(String region, long day, double value, long id) {
        BlockBuilder regions = VarcharType.VARCHAR.createBlockBuilder(null, 1);
        VarcharType.VARCHAR.writeSlice(regions, io.airlift.slice.Slices.utf8Slice(region));
        BlockBuilder days = BigintType.BIGINT.createBlockBuilder(null, 1);
        BigintType.BIGINT.writeLong(days, day);
        BlockBuilder values = DoubleType.DOUBLE.createBlockBuilder(null, 1);
        DoubleType.DOUBLE.writeDouble(values, value);
        BlockBuilder ids = BigintType.BIGINT.createBlockBuilder(null, 1);
        BigintType.BIGINT.writeLong(ids, id);
        return new Page(regions.build(), days.build(), values.build(), ids.build());
    }

    private static TypeManager typeManager() {
        return (TypeManager) java.lang.reflect.Proxy.newProxyInstance(
                TypeManager.class.getClassLoader(),
                new Class<?>[] {TypeManager.class},
                (proxy, method, arguments) -> {
                    if (!method.getName().equals("fromSqlType")) {
                        return null;
                    }
                    return switch ((String) arguments[0]) {
                        case "bigint" -> BigintType.BIGINT;
                        case "varchar" -> VarcharType.VARCHAR;
                        case "double" -> DoubleType.DOUBLE;
                        default -> throw new IllegalArgumentException("Unexpected type: " + arguments[0]);
                    };
                });
    }
}
