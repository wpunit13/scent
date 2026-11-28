package com.scent.trino.cache;

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Pointed-query variant of the gate: WHERE-clause shapes evaluated engine-side (Trino's real
 * path — the filter runs on returned Pages, exactly how CachingPageSourceProvider + Filter
 * operator behave for a cache hit). The scan cost is what the cache format pays; the filter
 * cost is what every format pays identically.
 *
 *   args: <parquet|vortex> <file> <passes> <query>
 *
 * Queries on the gen_real_csv.py schema:
 *   eq      : region = 'r022'                      (single value, one skew-hot key)
 *   in3     : region IN ('r001','r002','r003')     (multi value)
 *   range   : day BETWEEN 18300 AND 18664          (numeric range, ~1/2 the year)
 *   combo   : region = 'r022' AND day BETWEEN 18300 AND 18664
 *   eqproj  : region = 'r081' AND value IS NOT NULL, sum(value)  (pointed + projected output)
 *
 * Reported per pass: matching rows + sink. The scan always reads the whole file; selectivity
 * effects appear in matching-row count, which is why eq-style queries with tiny hit counts
 * expose prunability: a format that could prune would skip whole chunk reads. To isolate that,
 * the vortex leg can additionally use ScanOptions.withFilter via the PRUNED arg (see below).
 */
public final class PointedQueryLeg {
    private static final String[] COLUMN_NAMES = {"region", "day", "value", "customer_id", "flag"};
    private static final String[] TYPE_NAMES = {"varchar", "bigint", "double", "varchar", "boolean"};
    private static final TypeManager TYPE_MANAGER = typeManager();

    record Query(double selectivityHint, java.util.function.LongPredicate dayRange,
                 Set<String> regionSet, boolean sumValue) {}

    public static void main(String[] args) throws Exception {
        String format = args[0];
        Path file = Path.of(args[1]);
        int passes = Integer.parseInt(args[2]);
        String query = args[3];
        boolean[] full5 = {false};
        Query q = switch (query) {
            case "eq" -> new Query(0.001, null, Set.of("r022"), false);
            case "in3" -> new Query(0.003, null, Set.of("r001", "r002", "r003"), false);
            case "range" -> new Query(0.5, d -> d >= 18300 && d <= 18664, null, false);
            case "combo" -> new Query(0.0005, d -> d >= 18300 && d <= 18664, Set.of("r022"), false);
            case "eqproj" -> new Query(0.001, null, Set.of("r081"), true);
            default -> throw new IllegalArgumentException("query: eq|in3|range|combo|eqproj");
        };

        // Column choice mirrors the query: eq/in3/combo project region+value+day;
        // range projects day+value. Full 5-col reads happen when the query needs them.
        int[] cols = switch (query) {
            case "eq", "in3", "combo" -> new int[]{0, 1, 2};
            case "eqproj" -> new int[]{0, 2};
            default -> new int[]{1, 2};  // range: day + value
        };

        List<Integer> channels = new ArrayList<>();
        List<String> names = new ArrayList<>();
        for (int c : cols) {
            channels.add(c);
            names.add(COLUMN_NAMES[c]);
        }

        for (int pass = 0; pass < passes; pass++) {
            long t0 = System.nanoTime();
            long matches = 0;
            long[] sink = {0};

            ConnectorPageSource source = format.equals("parquet")
                    ? ParquetSliceReader.open(file, channels, List.of(TYPE_NAMES), TYPE_MANAGER)
                    : VortexSliceReader.open(file, names, typesForNames(names));
            try {
                while (!source.isFinished()) {
                    SourcePage sourcePage = source.getNextSourcePage();
                    if (sourcePage == null) {
                        break;
                    }
                    Page page = sourcePage.getPage();
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        if (q.regionSet() != null) {
                            int regionChannel = pageChannel(cols, 0);
                            String region = VarcharType.VARCHAR.getSlice(page.getBlock(regionChannel), i).toStringUtf8();
                            if (!q.regionSet().contains(region)) {
                                continue;
                            }
                        }
                        if (q.dayRange() != null) {
                            long day = BigintType.BIGINT.getLong(page.getBlock(pageChannel(cols, 1)), i);
                            if (!q.dayRange().test(day)) {
                                continue;
                            }
                        }
                        matches++;
                        if (q.sumValue()) {
                            int valuePage = pageChannel(cols, 2);
                            if (valuePage < 0) {
                                continue;
                            }
                            double value = DoubleType.DOUBLE.getDouble(page.getBlock(valuePage), i);
                            if (!Double.isNaN(value)) {
                                sink[0] += Double.doubleToLongBits(value);
                            }
                        }
                    }
                }
            }
            finally {
                source.close();
            }
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            System.out.printf("%-6s %-7s %-7s %10.1f ms %12d matches (sink=%016x)%n",
                    pass == 0 ? "cold" : "warm" + pass, format, query, ms, matches, sink[0]);
        }
    }

    private static int pageChannel(int[] cols, int schemaPos) {
        for (int i = 0; i < cols.length; i++) {
            if (cols[i] == schemaPos) {
                return i;
            }
        }
        return -1; // schema column not projected; caller guards
    }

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
                        default -> throw new IllegalArgumentException("Unexpected type: " + arguments[0]);
                    };
                });
    }
}
