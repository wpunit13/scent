#!/usr/bin/env python3
"""Realistic-shape gate: regenerate the slice with adversarial production characteristics.

Differences from gen_csv.py (which is deliberately encoder-friendly):
- region: 1200 skewed low-cardinality values (not 5)
- customer_id: ~35% of rows distinct, uncorrelated (not a smooth increment)
- value: 8% nulls (nullable numerics exercise validity bitmaps)
- flag: 50/50 boolean column
Same 100M-row scale and same row order discipline, so results are directly
comparable to the synthetic-data ladder in README.md.
"""
import random
import sys

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000_000
OUT = sys.argv[2] if len(sys.argv) > 2 else "data/real-shape.csv"

random.seed(2026)  # fixed seed: checksums stay comparable run-to-run

REGIONS = ["r%03d" % i for i in range(1200)]
# Skew: 50 regions get 60% of rows, the rest share the tail.
HOT = REGIONS[:50]
HOT_W = [60.0 / 50] * 50
TAIL_W = [40.0 / 1150] * 1150
WEIGHTS = HOT_W + TAIL_W

CUSTOMERS = ["c%07d" % i for i in range(35_000_000)]  # ~35% distinct at 100M rows
DAY_START = 18262

with open(OUT, "w", buffering=1 << 22) as out:
    out.write("region,day,value,customer_id,flag\n")
    batch = []
    append = batch.append
    for i in range(ROWS):
        region = random.choices(REGIONS, weights=WEIGHTS)[0]
        day = DAY_START + (i % 365)
        value = "" if random.random() < 0.08 else "%.3f" % max(0.0, random.gauss(100, 25))
        customer = random.choice(CUSTOMERS)
        flag = "true" if i % 2 == 0 else "false"
        append("%s,%d,%s,%s,%s" % (region, day, value, customer, flag))
        if len(batch) == 100_000:
            out.write("\n".join(batch) + "\n")
            batch.clear()
    if batch:
        out.write("\n".join(batch) + "\n")
print("wrote", ROWS, "rows to", OUT)
