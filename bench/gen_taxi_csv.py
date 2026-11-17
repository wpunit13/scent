#!/usr/bin/env python3
"""Generate the taxi-shaped dataset the upstream ParquetVsVortexReadBenchmark expects.

Same 100M-row scale as the SCENT slice benchmark, with the exact three columns and
distribution shapes the upstream harness hardcodes: trip_distance (double, clamped
normal), fare_amount (double, clamped normal), PULocationID (int, skewed 1-260).
"""
import random
import sys

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000_000
OUT = sys.argv[2] if len(sys.argv) > 2 else "data/taxi-shape.csv"

with open(OUT, "w", buffering=1 << 22) as out:
    out.write("trip_distance,fare_amount,PULocationID\n")
    batch = []
    append = batch.append
    for i in range(ROWS):
        dist = min(40.0, max(0.2, random.gauss(3.0, 2.5)))
        fare = min(120.0, max(3.0, random.gauss(15.0, 9.0)))
        # Zipf-ish skew over 260 zones: Manhattan-ish IDs dominate.
        zone = min(260, max(1, int(abs(random.gauss(70, 60))) + 1))
        append("%.2f,%.2f,%d" % (dist, fare, zone))
        if len(batch) == 100_000:
            out.write("\n".join(batch) + "\n")
            batch.clear()
    if batch:
        out.write("\n".join(batch) + "\n")
print("wrote", ROWS, "rows to", OUT)
