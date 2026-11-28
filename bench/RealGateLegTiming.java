package com.scent.trino.cache;

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Real-shape gate read legs: both formats on the gen_real_csv.py schema
 * (region varchar, day bigint, value double w/ 8% nulls, customer_id varchar, flag boolean).
 *
 *   args: <parquet|vortex> <file> <passes> [proj]
 *
 * proj = region + value (the common analytic projection); default = all five columns.
 * Sink: region len + day + value bits + customer_id len + flag — sum must match across
 * formats for the same 100M rows, else the comparison is invalid. Nulls must contribute
 * identically on both sides, so value contributes 0 bits for null on both paths (checked
 * via the Type API's isNull).
 */
public final class RealGateLegTiming {
    private static final String[] COLUMN_NAMES = {"region", "day", "value", "customer_id", "flag"};
    private static final String[] TYPE_NAMES = {"varchar", "bigint", "double", "varchar", "boolean"};
    private static final TypeManager TYPE_MANAGER = typeManager();

    public static void main(String[] args) throws Exception {
        String format = args[0];
        Path file = Path.of(args[1]);
        int passes = Integer.parseInt(args[2]);
        boolean projected = args.length > 3 && args[3].equals("proj");
        int[] cols = projected ? new int[]{0, 2} : new int[]{0, 1, 2, 3, 4};

        List<Integer> channels = new ArrayList<>();
        List<String> names = new ArrayList<>();
        List<String> types = new ArrayList<>();
        for (int c : cols) {
            channels.add(c);
            names.add(COLUMN_NAMES[c]);
        }
        // The production ParquetSliceReader indexes allTypeNames by schema position, so it
        // always receives the full type list; channels select the projection.
        types.addAll(java.util.Arrays.asList(TYPE_NAMES));

        for (int pass = 0; pass < passes; pass++) {
            long t0 = System.nanoTime();
            long rows = 0;
            long[] sink = {0};

            ConnectorPageSource source = format.equals("parquet")
                    ? ParquetSliceReader.open(file, channels, types, TYPE_MANAGER)
                    : VortexSliceReaderTiming.open(file, names, typesForNames(names));
            try {
                while (!source.isFinished()) {
                    SourcePage sourcePage = source.getNextSourcePage();
                    if (sourcePage == null) {
                        break;
                    }
                    Page page = sourcePage.getPage();
                    rows += page.getPositionCount();
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        // Region channel (always channel 0): varchar byte-length.
                        Block regionBlock = page.getBlock(0);
                        sink[0] += VarcharType.VARCHAR.getSlice(regionBlock, i).length();
                        // Remaining projected columns: value bits (channel 1 in proj).
                        int valueChannel = projected ? 1 : 2;
                        Block valueBlock = page.getBlock(valueChannel);
                        if (!valueBlock.isNull(i)) {
                            sink[0] += Double.doubleToLongBits(DoubleType.DOUBLE.getDouble(valueBlock, i));
                        }
                        if (!projected) {
                            sink[0] += BigintType.BIGINT.getLong(page.getBlock(1), i);
                            Block customerBlock = page.getBlock(3);
                            sink[0] += VarcharType.VARCHAR.getSlice(customerBlock, i).length();
                            Block flagBlock = page.getBlock(4);
                            sink[0] += BooleanType.BOOLEAN.getBoolean(flagBlock, i) ? 1 : 0;
                        }
                    }
                }
            }
            finally {
                source.close();
            }
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            com.sun.management.ThreadMXBean tm =
                    (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
            long allocated = tm.getThreadAllocatedBytes(Thread.currentThread().threadId());
            double segMs = fmtNs(VortexSliceReaderTiming.segmentNs);
            double bldMs = fmtNs(VortexSliceReaderTiming.buildNs);
            System.out.printf("%-6s %-7s %-5s %10.1f ms %12d rows (sink=%016x) | segment/toArray %.0f ms (%.0f%%) | block build %.0f ms (%.0f%%) | alloc %.1f GB%n",
                    pass == 0 ? "cold" : "warm" + pass, format,
                    projected ? "proj" : "full", ms, rows, sink[0],
                    segMs, 100 * segMs / ms, bldMs, 100 * bldMs / ms, allocated / 1e9);
            VortexSliceReaderTiming.resetTimers();
        }
    }

    private static double fmtNs(long ns) { return ns / 1_000_000.0; }

    private static List<String> typesForNames(List<String> names) {
        List<String> out = new ArrayList<>();
        for (String name : names) {
            for (int i = 0; i < COLUMN_NAMES.length; i++) {
                if (COLUMN_NAMES[i].equals(name)) {
                    out.add(TYPE_NAMES[i]);
                }
            }
        }
        return out;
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
                        case "boolean" -> BooleanType.BOOLEAN;
                        default -> throw new IllegalArgumentException("Unexpected type: " + arguments[0]);
                    };
                });
    }
}
