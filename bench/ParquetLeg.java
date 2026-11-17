package com.scent.trino.cache;

import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;

import java.nio.file.Path;
import java.util.List;

/**
 * Parquet leg of the format benchmark. Runs the production ParquetSliceReader (file -> Trino
 * Page) on the same slice data the Vortex leg reads, full scan and projected, and reports wall
 * time and row counts. Lives in the cache package because ParquetSliceReader is package-private.
 */
public final class ParquetLeg {
    private static final List<String> TYPE_NAMES = List.of("varchar", "bigint", "double", "bigint");
    private static final io.trino.spi.type.TypeManager TYPE_MANAGER =
            (io.trino.spi.type.TypeManager) java.lang.reflect.Proxy.newProxyInstance(
                    io.trino.spi.type.TypeManager.class.getClassLoader(),
                    new Class<?>[] {io.trino.spi.type.TypeManager.class},
                    (proxy, method, arguments) -> {
                        if (!method.getName().equals("fromSqlType")) {
                            return null;
                        }
                        return switch ((String) arguments[0]) {
                            case "bigint" -> io.trino.spi.type.BigintType.BIGINT;
                            case "varchar" -> io.trino.spi.type.VarcharType.VARCHAR;
                            case "double" -> io.trino.spi.type.DoubleType.DOUBLE;
                            default -> throw new IllegalArgumentException("Unexpected type: " + arguments[0]);
                        };
                    });

    public static void main(String[] args) throws Exception {
        Path parquet = Path.of(args[0]);
        int passes = Integer.parseInt(args[1]);

        for (int pass = 0; pass < passes; pass++) {
            leg(parquet, "full", List.of(0, 1, 2, 3), pass);
            leg(parquet, "proj", List.of(0, 2), pass);
        }
    }

    private static void leg(Path file, String mode, List<Integer> channels, int pass) throws Exception {
        long t0 = System.nanoTime();
        long rows = 0;
        long sink = 0;
        try (ConnectorPageSource source = ParquetSliceReader.open(file, channels, TYPE_NAMES, TYPE_MANAGER)) {
            while (!source.isFinished()) {
                io.trino.spi.connector.SourcePage sourcePage = source.getNextSourcePage();
                if (sourcePage == null) {
                    break;
                }
                io.trino.spi.Page page = sourcePage.getPage();
                rows += page.getPositionCount();
                if (mode.equals("proj")) {
                    // Sink identical to the Vortex leg: per-row region byte-length + value bits.
                    io.trino.spi.block.Block regionBlock = page.getBlock(0);
                    io.trino.spi.block.Block valueBlock = page.getBlock(1);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        sink += io.trino.spi.type.VarcharType.VARCHAR.getSlice(regionBlock, i).length()
                                + Double.doubleToLongBits(io.trino.spi.type.DoubleType.DOUBLE.getDouble(valueBlock, i));
                    }
                }
            }
        }
        double ms = (System.nanoTime() - t0) / 1_000_000.0;
        System.out.printf("%-6s %-7s %-5s %10.1f ms %12d rows%s%n",
                pass == 0 ? "cold" : "warm" + pass, "parquet", mode, ms, rows,
                sink == 0 ? "" : " (sink=" + Long.toHexString(sink) + ")");
    }
}
