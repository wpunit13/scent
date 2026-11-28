package com.scent.trino.cache;

import io.airlift.units.DataSize;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;
import io.trino.parquet.writer.ParquetWriterOptions;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

/**
 * Real-shape Parquet written for prunability: rows pre-sorted by (region, day),
 * 100k-row row groups (min/max stats become tight) and a bloom filter on region
 * for eq lookups regardless of sort. Same production writer as ParquetWriteLeg,
 * only the writer options differ.
 *
 *   args: <sortedCsv> <out.parquet>
 */
public final class SortedParquetWriteLeg {
    private static final List<String> COLUMN_NAMES = List.of("region", "day", "value", "customer_id", "flag");
    private static final List<String> TYPE_NAMES = List.of("varchar", "bigint", "double", "varchar", "boolean");
    private static final int BATCH = 65536;

    public static void main(String[] args) throws Exception {
        Path csv = Path.of(args[0]);
        Path out = Path.of(args[1]);
        long t0 = System.nanoTime();

        ParquetWriterOptions options = ParquetWriterOptions.builder()
                .setMaxRowGroupRowCount(100_000)
                .setBloomFilterColumns(Set.of("region"))
                .build();

        try (ParquetSliceWriter.StreamingWriter writer = ParquetSliceWriter.open(
                out, COLUMN_NAMES, TYPE_NAMES, typeManager(), options);
             BufferedReader reader = Files.newBufferedReader(csv, StandardCharsets.UTF_8)) {
            long total = write(reader, writer);
            writer.complete();
            System.out.printf("sorted parquet write: %d rows in %.1f s%n", total, (System.nanoTime() - t0) / 1e9);
        }
    }

    private static long write(BufferedReader reader, ParquetSliceWriter.StreamingWriter writer) throws Exception {
        long total = 0;
        int inBatch = 0;
        String[] regions = new String[BATCH];
        long[] days = new long[BATCH];
        double[] values = new double[BATCH];
        boolean[] valueNull = new boolean[BATCH];
        String[] custs = new String[BATCH];
        boolean[] flags = new boolean[BATCH];
        String line = reader.readLine(); // header
        while ((line = reader.readLine()) != null) {
            String[] f = line.split(",", -1);
            regions[inBatch] = f[0];
            days[inBatch] = Long.parseLong(f[1]);
            valueNull[inBatch] = f[2].isEmpty();
            values[inBatch] = valueNull[inBatch] ? Double.NaN : Double.parseDouble(f[2]);
            custs[inBatch] = f[3];
            flags[inBatch] = f[4].equals("true");
            inBatch++;
            total++;
            if (inBatch == BATCH) {
                writer.write(page(regions, days, values, valueNull, custs, flags, inBatch));
                inBatch = 0;
            }
        }
        if (inBatch > 0) {
            writer.write(page(regions, days, values, valueNull, custs, flags, inBatch));
        }
        return total;
    }

    private static Page page(String[] regions, long[] days, double[] values, boolean[] valueNull,
            String[] custs, boolean[] flags, int n) {
        BlockBuilder regionBld = VarcharType.VARCHAR.createBlockBuilder(null, n);
        BlockBuilder dayBld = BigintType.BIGINT.createBlockBuilder(null, n);
        BlockBuilder valueBld = DoubleType.DOUBLE.createBlockBuilder(null, n);
        BlockBuilder custBld = VarcharType.VARCHAR.createBlockBuilder(null, n);
        io.trino.spi.block.BlockBuilder flagBld = io.trino.spi.type.BooleanType.BOOLEAN.createBlockBuilder(null, n);
        for (int i = 0; i < n; i++) {
            VarcharType.VARCHAR.writeSlice(regionBld, io.airlift.slice.Slices.utf8Slice(regions[i]));
            BigintType.BIGINT.writeLong(dayBld, days[i]);
            if (valueNull[i]) {
                valueBld.appendNull();
            } else {
                DoubleType.DOUBLE.writeDouble(valueBld, values[i]);
            }
            VarcharType.VARCHAR.writeSlice(custBld, io.airlift.slice.Slices.utf8Slice(custs[i]));
            io.trino.spi.type.BooleanType.BOOLEAN.writeBoolean(flagBld, flags[i]);
        }
        return new Page(regionBld.build(), dayBld.build(), valueBld.build(), custBld.build(), flagBld.build());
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
                        case "boolean" -> io.trino.spi.type.BooleanType.BOOLEAN;
                        default -> throw new IllegalArgumentException("Unexpected type: " + arguments[0]);
                    };
                });
    }
}
