package com.scent.trino.cache;

import io.trino.spi.Page;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Parquet pushdown experiment (reviewer ask 2): the same query predicates the Vortex pruning
 * leg used, handed to trino-parquet via TupleDomainParquetPredicate (row-group pruning and
 * dictionary filtering engaged); compare rows-read and wall time against the no-predicate
 * Parquet leg (which reads the full file and filters engine-side).
 *
 *   args: <file> <passes> <eq|range|combo> [regionValue]
 *
 * File under test: our synthetic slice (region/day/value) written by the production writer
 * with ONE row group (DEFAULT_MAX_ROW_GROUP_ROW_COUNT = Integer.MAX_VALUE), no column
 * indexes, region uniform-random over 5 keys. Prediction: pruning cannot engage; measured
 * here to replace prediction with a number.
 *
 * Predicate construction detail: trino-parquet keys predicates by ColumnDescriptor. The
 * bench binary ships ParquetSliceReader with a bench-only overload that derives the schema
 * and descriptors internally, so the leg just requests predicate columns by name+position
 * and passes Domain values; identity mismatches are impossible across the boundary.
 */
public final class ParquetPushdownLeg {
    private static final String[] COLUMN_NAMES = {"region", "day", "value"};
    private static final List<String> TYPE_NAMES = List.of("varchar", "bigint", "double");
    private static final TypeManager TYPE_MANAGER = typeManager();

    public static void main(String[] args) throws Exception {
        Path file = Path.of(args[0]);
        int passes = Integer.parseInt(args[1]);
        String query = args[2];
        String regionValue = args.length > 3 ? args[3] : "r022";

        List<Integer> channels = switch (query) {
            case "eq" -> List.of(0);
            case "range" -> List.of(1);
            case "combo" -> List.of(0, 1);
            default -> throw new IllegalArgumentException("query: eq|range|combo");
        };

        for (int pass = 0; pass < passes; pass++) {
            long t0 = System.nanoTime();
            long rowsRead = 0;
            long matches = 0;
            try (ConnectorPageSource source = open(file, channels, regionValue, query)) {
                while (!source.isFinished()) {
                    SourcePage sourcePage = source.getNextSourcePage();
                    if (sourcePage == null) {
                        break;
                    }
                    Page page = sourcePage.getPage();
                    rowsRead += page.getPositionCount();
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        boolean ok;
                        if (query.equals("eq")) {
                            ok = VarcharType.VARCHAR.getSlice(page.getBlock(0), i).toStringUtf8().equals(regionValue);
                        }
                        else if (query.equals("range")) {
                            long day = BigintType.BIGINT.getLong(page.getBlock(0), i);
                            ok = day >= 18300 && day <= 18664;
                        }
                        else {
                            String region = VarcharType.VARCHAR.getSlice(page.getBlock(0), i).toStringUtf8();
                            long day = BigintType.BIGINT.getLong(page.getBlock(1), i);
                            ok = region.equals(regionValue) && day >= 18300 && day <= 18664;
                        }
                        if (ok) {
                            matches++;
                        }
                    }
                }
            }
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            System.out.printf("%-6s parquet-pushdown %-7s %10.1f ms rows-read=%d matches=%d%n",
                    pass == 0 ? "cold" : "warm" + pass, query, ms, rowsRead, matches);
        }
    }

    private static ConnectorPageSource open(Path file, List<Integer> channels, String regionValue, String query) {
        var domainParts = new ArrayList<DomainSpec>();
        switch (query) {
            case "eq" -> domainParts.add(new DomainSpec(0, Domain.singleValue(
                    VarcharType.VARCHAR, io.airlift.slice.Slices.utf8Slice(regionValue))));
            case "range" -> domainParts.add(new DomainSpec(1, Domain.create(
                    SortedRangeSet.copyOf(BigintType.BIGINT, List.of(Range.range(BigintType.BIGINT, 18300L, true, 18664L, true))), false)));
            default -> {
                domainParts.add(new DomainSpec(0, Domain.singleValue(
                        VarcharType.VARCHAR, io.airlift.slice.Slices.utf8Slice(regionValue))));
                domainParts.add(new DomainSpec(1, Domain.create(
                        SortedRangeSet.copyOf(BigintType.BIGINT, List.of(Range.range(BigintType.BIGINT, 18300L, true, 18664L, true))), false)));
            }
        }
        try {
            Map<Integer, io.trino.spi.predicate.Domain> byPosition = new java.util.LinkedHashMap<>();
            for (DomainSpec part : domainParts) {
                byPosition.put(part.descriptorIndex(), part.domain());
            }
            return ParquetSliceReader.openWithPredicate(file, channels, TYPE_NAMES, TYPE_MANAGER, byPosition);
        }
        catch (Exception e) {
            if (e instanceof RuntimeException r) {
                throw r;
            }
            throw new RuntimeException(e);
        }
    }

    private record DomainSpec(int descriptorIndex, Domain domain) {}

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
