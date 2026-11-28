package com.scent.trino.cache;

import io.github.dfa1.vortex.core.model.ColumnName;
import io.github.dfa1.vortex.reader.Chunk;
import io.github.dfa1.vortex.reader.ScanFilter;
import io.github.dfa1.vortex.reader.ScanIterator;
import io.github.dfa1.vortex.reader.ScanOptions;
import io.github.dfa1.vortex.reader.VortexReader;

import java.nio.file.Path;

/**
 * Zone-map pruning leg: the lever Parquet-through-our-reader does not have. Vortex's zoned
 * layout carries zone statistics; a filtered scan drops chunks whose stats cannot satisfy the
 * predicate, so a WHERE region='r022' scan should not decode the other 1199 zones at all.
 * Compare against PointedQueryLeg's vortex numbers (same file, same queries, filters evaluated
 * engine-side instead of at the reader).
 *
 *   args: <file> <passes> <eq|in3|range|combo>
 *
 * in3 = three separate eq scans summed (no 'or' factory exists; zone-wise that is the same
 * work as an IN of three keys). matches total must equal PointedQueryLeg's match counts
 * (1199248 / 3603125 / 89589026 / 1074141) or the filter semantics are wrong.
 */
public final class PrunedVortexLeg {
    private static final ColumnName REGION = ColumnName.of("region");
    private static final ColumnName DAY = ColumnName.of("day");
    private static final ColumnName CUSTOMER = ColumnName.of("customer_id");
    private static final ColumnName VALUE = ColumnName.of("value");

    public static void main(String[] args) throws Exception {
        Path file = Path.of(args[0]);
        int passes = Integer.parseInt(args[1]);
        String query = args[2];

        for (int pass = 0; pass < passes; pass++) {
            long t0 = System.nanoTime();
            long matches = 0;
            switch (query) {
                case "eq" -> matches = scanWith(file, ScanOptions.columns(REGION)
                        .withFilter(ScanFilter.eq(REGION, "r022")));
                case "in3" -> {
                    matches += scanWith(file, ScanOptions.columns(REGION).withFilter(ScanFilter.eq(REGION, "r001")));
                    matches += scanWith(file, ScanOptions.columns(REGION).withFilter(ScanFilter.eq(REGION, "r002")));
                    matches += scanWith(file, ScanOptions.columns(REGION).withFilter(ScanFilter.eq(REGION, "r003")));
                }
                case "range" -> matches = scanWith(file, ScanOptions.columns(DAY)
                        .withFilter(ScanFilter.gte(DAY, 18300L).and(ScanFilter.lte(DAY, 18664L))));
                case "combo" -> matches = scanWith(file, ScanOptions.columns(REGION, DAY)
                        .withFilter(ScanFilter.eq(REGION, "r022")
                                .and(ScanFilter.gte(DAY, 18300L))
                                .and(ScanFilter.lte(DAY, 18664L))));
                // High-cardinality point lookup: ~30M distinct customer_ids — the shape
                // dictionary/zone-map pruning cannot help; measured, not assumed.
                case "custeq" -> matches = scanWith(file, ScanOptions.columns(CUSTOMER, REGION, VALUE)
                        .withFilter(ScanFilter.eq(CUSTOMER, args.length > 3 ? args[3] : "c21089365")));
                default -> throw new IllegalArgumentException("query: eq|in3|range|combo|custeq");
            }
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            System.out.printf("%-6s %-13s %-7s %10.1f ms %12d matches%n",
                    pass == 0 ? "cold" : "warm" + pass, "vortex-pruned", query, ms, matches);
        }
    }

    private static long scanWith(Path file, ScanOptions options) throws Exception {
        long rows = 0;
        try (VortexReader reader = VortexReader.open(file);
             ScanIterator chunks = reader.scan(options)) {
            while (chunks.hasNext()) {
                try (Chunk chunk = chunks.next()) {
                    rows += chunk.rowCount();
                }
            }
        }
        return rows;
    }
}
