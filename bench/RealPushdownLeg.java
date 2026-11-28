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
import java.util.Set;

/**
 * Real-shape pushdown leg: same predicates as PointedQueryLeg / LanceRealLeg, handed to
 * trino-parquet via TupleDomain (row-group min/max + bloom filters) against the sorted,
 * 100k-row-group Parquet file from SortedParquetWriteLeg.
 *
 *   args: <file> <passes> <eq|in3|range|combo|eqproj> [regionValue|in3csv]
 */
public final class RealPushdownLeg {
    private static final String[] COLUMN_NAMES = {"region", "day", "value", "customer_id", "flag"};
    private static final List<String> TYPE_NAMES = List.of("varchar", "bigint", "double", "varchar", "boolean");
    private static final TypeManager TYPE_MANAGER = typeManager();

    public static void main(String[] args) throws Exception {
        Path file = Path.of(args[0]);
        int passes = Integer.parseInt(args[1]);
        String query = args[2];
        String regionValue = args.length > 3 ? args[3] : "r022";
        Set<String> regionSet = switch (query) {
            case "in3" -> Set.of("r001", "r002", "r003");
            case "eq", "combo" -> Set.of(regionValue);
            case "eqproj" -> Set.of(args.length > 3 ? args[3] : "r081");
            default -> Set.of();
        };

        List<Integer> channels = switch (query) {
            case "eq", "in3" -> List.of(0);
            case "eqproj" -> List.of(0, 2);
            case "range" -> List.of(1);
            case "combo" -> List.of(0, 1);
            // high-cardinality point lookup: customer_id channel 3
            case "custeq" -> List.of(3);
            default -> throw new IllegalArgumentException("query: eq|in3|range|combo|eqproj|custeq");
        };
        String custValue = args.length > 3 ? args[3] : "c21089365";

        for (int pass = 0; pass < passes; pass++) {
            long t0 = System.nanoTime();
            long rowsRead = 0;
            long matches = 0;
            double sum = 0;
            try (ConnectorPageSource source = open(file, channels, query, regionSet, custValue)) {
                while (!source.isFinished()) {
                    SourcePage sourcePage = source.getNextSourcePage();
                    if (sourcePage == null) {
                        break;
                    }
                    Page page = sourcePage.getPage();
                    rowsRead += page.getPositionCount();
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        boolean ok;
                        if (query.equals("range")) {
                            long day = BigintType.BIGINT.getLong(page.getBlock(0), i);
                            ok = day >= 18300 && day <= 18664;
                        } else if (query.equals("custeq")) {
                            String cust = VarcharType.VARCHAR.getSlice(page.getBlock(0), i).toStringUtf8();
                            ok = cust.equals(custValue);
                        } else if (!regionSet.isEmpty()) {
                            String region = VarcharType.VARCHAR.getSlice(page.getBlock(0), i).toStringUtf8();
                            ok = regionSet.contains(region);
                            if (ok && query.equals("combo")) {
                                long day = BigintType.BIGINT.getLong(page.getBlock(channelPos(channels, 1)), i);
                                ok = day >= 18300 && day <= 18664;
                            }
                        } else {
                            throw new IllegalArgumentException(query);
                        }
                        if (ok) {
                            matches++;
                            if (query.equals("eqproj") && !page.getBlock(channelPos(channels, 2)).isNull(i)) {
                                sum += DoubleType.DOUBLE.getDouble(page.getBlock(channelPos(channels, 2)), i);
                            }
                        }
                    }
                }
            }
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            System.out.printf("%-6s parquet-push %-7s %10.1f ms rows-read=%d matches=%d%s%n",
                    pass == 0 ? "cold" : "warm" + pass, query, ms, rowsRead, matches,
                    query.equals("eqproj") ? String.format(" sum=%.2f", sum) : "");
        }
    }

    private static int channelPos(List<Integer> channels, int schemaPos) {
        for (int i = 0; i < channels.size(); i++) {
            if (channels.get(i) == schemaPos) {
                return i;
            }
        }
        throw new IllegalArgumentException("channel not projected: " + schemaPos);
    }

    private static ConnectorPageSource open(Path file, List<Integer> channels, String query, Set<String> regionSet, String custValue) {
        List<DomainSpec> parts = new ArrayList<>();
        Domain dayDomain = Domain.create(SortedRangeSet.copyOf(BigintType.BIGINT,
                List.of(Range.range(BigintType.BIGINT, 18300L, true, 18664L, true))), false);
        switch (query) {
            case "eq", "eqproj" -> parts.add(new DomainSpec(0, Domain.singleValue(VarcharType.VARCHAR,
                    io.airlift.slice.Slices.utf8Slice(regionSet.iterator().next()))));
            case "custeq" -> parts.add(new DomainSpec(3, Domain.singleValue(VarcharType.VARCHAR,
                    io.airlift.slice.Slices.utf8Slice(custValue))));
            case "in3" -> {
                List<Range> ranges = new ArrayList<>();
                for (String r : regionSet) {
                    ranges.add(Range.equal(VarcharType.VARCHAR, io.airlift.slice.Slices.utf8Slice(r)));
                }
                parts.add(new DomainSpec(0, Domain.create(SortedRangeSet.copyOf(VarcharType.VARCHAR, ranges), false)));
            }
            case "range" -> parts.add(new DomainSpec(1, dayDomain));
            case "combo" -> {
                parts.add(new DomainSpec(0, Domain.singleValue(VarcharType.VARCHAR,
                        io.airlift.slice.Slices.utf8Slice(regionSet.iterator().next()))));
                parts.add(new DomainSpec(1, dayDomain));
            }
            default -> throw new IllegalArgumentException(query);
        }
        try {
            Map<Integer, io.trino.spi.predicate.Domain> byPosition = new java.util.LinkedHashMap<>();
            for (DomainSpec part : parts) {
                byPosition.put(part.descriptorIndex(), part.domain());
            }
            return ParquetSliceReader.openWithPredicate(file, channels, TYPE_NAMES, TYPE_MANAGER, byPosition);
        }
        catch (RuntimeException e) {
            throw e;
        }
        catch (Exception e) {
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
                        case "boolean" -> io.trino.spi.type.BooleanType.BOOLEAN;
                        default -> throw new IllegalArgumentException("Unexpected type: " + arguments[0]);
                    };
                });
    }
}
