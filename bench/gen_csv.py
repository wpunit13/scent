#!/usr/bin/env python3
"""Generate a production-shaped slice CSV for the Parquet-vs-Vortex benchmark.

Shape mirrors a production partition: ~140M records, low-cardinality region,
one high-cardinality id, a skewed numeric value, and a day column. Rows are
written with a bulk-formatted buffer so 100M rows land in a few minutes.
Row count and output path are configurable; 100M rows of this schema is the
~2GB-scale slice the benchmark compares formats on.
"""
import random
import sys

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000_000
OUT = sys.argv[2] if len(sys.argv) > 2 else "/tmp/scent-bench/slice.csv"

REGIONS = ["us-east", "us-west", "eu-west", "ap-south", "sa-east"]
# Zipf-ish skew: region 0 is hot, matching a lopsided partition layout.
REGION_WEIGHTS = [40, 25, 20, 10, 5]
DAY_START = 18262  # 2020-01-01

with open(OUT, "w", buffering=1 << 22) as out:
    out.write("region,day,value,id\n")
    batch = []
    append = batch.append
    for i in range(ROWS):
        region = random.choices(REGIONS, weights=REGION_WEIGHTS)[0]
        append("%s,%d,%.3f,%d" % (region, DAY_START + (i % 365),
                                  random.gauss(100, 15), i))
        if len(batch) == 100_000:
            out.write("\n".join(batch) + "\n")
            batch.clear()
    if batch:
        out.write("\n".join(batch) + "\n")
print("wrote", ROWS, "rows to", OUT)
