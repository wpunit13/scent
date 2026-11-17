package com.scent.trino.cache;

import io.trino.spi.Page;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.VarcharType;

import java.nio.file.Path;
import java.util.List;

/**
 * Adapter-measurement leg: consume the Vortex slice through VortexSliceReader (file -> Trino
 * Page -> Block reads), the exact shape the SCENT hit path would run. Same output contract as
 * ParquetLeg so the numbers answer the adapter question directly: does the batch-read win
 * survive the Chunk -> Block conversion?
 */
public final class VortexAdapterLeg {
    private static final List<String> COLUMN_NAMES = List.of("region", "day", "value", "id");
    private static final List<String> TYPE_NAMES = List.of("varchar", "bigint", "double", "bigint");

    public static void main(String[] args) throws Exception {
        Path vortex = Path.of(args[0]);
        int passes = Integer.parseInt(args[1]);
        boolean projected = args.length > 2 && args[2].equals("proj");
        List<Integer> channels = projected ? List.of(0, 2) : List.of(0, 1, 2, 3);

        for (int pass = 0; pass < passes; pass++) {
            leg(vortex, projected ? "proj" : "full", channels, pass);
        }
    }

    private static void leg(Path file, String mode, List<Integer> channels, int pass) throws Exception {
        List<String> names = new java.util.ArrayList<>();
        List<String> types = new java.util.ArrayList<>();
        for (int channel : channels) {
            names.add(COLUMN_NAMES.get(channel));
            types.add(TYPE_NAMES.get(channel));
        }

        long t0 = System.nanoTime();
        long rows = 0;
        long sink = 0;
        try (ConnectorPageSource source = VortexSliceReader.open(file, names, types)) {
            while (!source.isFinished()) {
                SourcePage sourcePage = source.getNextSourcePage();
                if (sourcePage == null) {
                    break;
                }
                Page page = sourcePage.getPage();
                rows += page.getPositionCount();
                // Same per-row touches as ParquetLeg: region byte-length + value bits (proj)
                // or all four columns (full).
                if (mode.equals("proj")) {
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        sink += VarcharType.VARCHAR.getSlice(page.getBlock(0), i).length()
                                + Double.doubleToLongBits(DoubleType.DOUBLE.getDouble(page.getBlock(1), i));
                    }
                }
                else {
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        sink += VarcharType.VARCHAR.getSlice(page.getBlock(0), i).length()
                                + BigintType.BIGINT.getLong(page.getBlock(1), i)
                                + Double.doubleToLongBits(DoubleType.DOUBLE.getDouble(page.getBlock(2), i))
                                + BigintType.BIGINT.getLong(page.getBlock(3), i);
                    }
                }
            }
        }
        double ms = (System.nanoTime() - t0) / 1_000_000.0;
        System.out.printf("%-6s %-7s %-5s %10.1f ms %12d rows (sink=%016x)%n",
                pass == 0 ? "cold" : "warm" + pass, "vortex-adapter", mode, ms, rows, sink);
    }
}
