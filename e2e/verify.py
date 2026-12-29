#!/usr/bin/env python3
"""SCENT e2e verification. Assumes the compose stack is already up (e2e.sh does that).

Two ways to extend it:
  * a plain SQL result check  -> add a QueryCheck to QUERY_CHECKS
  * anything with state/logs  -> write a function and decorate it with @scenario("title")

Scenarios run in the order they are defined, and later ones build on earlier ones (the
populate scenario warms the slices that the restart and outage scenarios rely on).
    python3 verify.py                    run everything
    python3 verify.py --validate-config  check the catalog config on the host and exit (no Docker needed)
"""
from __future__ import annotations

import argparse
import json
import sys
import traceback
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from threading import Barrier
from typing import Callable, List, Optional, Tuple

from harness import (
    COORDINATOR, E2E_DIR, POSTGRES, WORKER,
    Abort, Context, LogDelta, Report, Result, Stack, Trino,
    column_values, row_count, scalar, wait_until,
)

# Timing (attempts x seconds). Forty attempts at five-second intervals exceed the 3-minute refresh window.
WAIT = (40, 5)
EXPECTED_WORKERS = 3

CACHE_MISS = "cache miss"
CACHE_HIT = "cache hit"
DELEGATE_PLANNING = "Forwarding ConnectorMetadata.getTableHandle"

# --------------------------------------------------------------------------- SQL

COUNT_ALL = "SELECT count(*) FROM scent.public.metrics"
COUNT_US_WEST = "SELECT count(*) FROM scent.public.metrics WHERE region='us-west'"
SUM_US_EAST = "SELECT sum(value) FROM scent.public.metrics WHERE region='us-east'"
ACTIVE_WORKERS = "SELECT count(*) FROM system.runtime.nodes WHERE coordinator = false AND state = 'active'"

MASKED_QUERY = """SELECT event_date, amount, quantity,
    concat(
        CAST(tenant_id AS varchar),
        lpad(CAST(CAST(floor(random() * 1000) AS integer) AS varchar), 3, '0')
    ) AS masked_tenant_id,
    concat('***', substr(category, 1, 3)) AS masked_category
FROM scent.public.tenant_transactions
WHERE tenant_id BETWEEN 17 AND 18
ORDER BY id
LIMIT 10"""

JOIN_QUERY = """SELECT m.region, m.day, r.market, r.manager, m.value,
    t.target, m.value - t.target AS variance
FROM scent.public.metrics AS m
JOIN scent.public.regions AS r ON r.region = m.region
JOIN scent.public.daily_targets AS t ON t.region = m.region AND t.day = m.day
WHERE m.region = 'us-east'
ORDER BY m.day
LIMIT 5"""

TOPN_QUERY = "SELECT day FROM scent.public.metrics WHERE region='us-east' ORDER BY day LIMIT 3"

FILTERED_CTE = """WITH filtered_data AS (
    SELECT tenant_id, category, event_date, amount, score
    FROM scent.public.tenant_transactions
    WHERE tenant_id = 17
      AND event_date >= DATE '2023-06-01'
      AND event_date < DATE '2023-09-01'
)
SELECT * FROM filtered_data ORDER BY score DESC"""

OR_PREDICATE_CTE = """WITH filtered_data AS (
SELECT tenant_id, category, event_date, amount, score
FROM scent.public.tenant_transactions
WHERE (tenant_id = 17 OR tenant_id = 18)
 AND event_date >= DATE '2023-06-01'
 AND event_date < DATE '2023-09-01'
)
SELECT *
FROM filtered_data
ORDER BY score DESC"""

GROUP_BY_QUERY = """SELECT category, status, COUNT(*) AS record_count,
    SUM(amount) AS total_amount, AVG(score) AS average_score
FROM scent.public.tenant_transactions
WHERE event_date >= DATE '2023-01-01' AND event_date < DATE '2024-01-01'
GROUP BY category, status
ORDER BY total_amount DESC
LIMIT 10"""

MULTI_CTE_QUERY = """WITH category_stats AS (
    SELECT category, COUNT(*) AS record_count, AVG(amount) AS avg_amount
    FROM scent.public.tenant_transactions
    WHERE event_date >= DATE '2023-07-01' AND event_date < DATE '2024-01-01'
    GROUP BY category
), ranked_categories AS (
    SELECT category, record_count, avg_amount,
        RANK() OVER (ORDER BY avg_amount DESC) AS category_rank
    FROM category_stats
)
SELECT * FROM ranked_categories
WHERE category_rank <= 3
ORDER BY category_rank"""

NULL_AND_BOOLEAN_QUERY = """SELECT category, COUNT(*) AS total_records,
    COUNT(optional_note) AS records_with_notes,
    COUNT(*) FILTER (WHERE is_active) AS active_records
FROM scent.public.tenant_transactions
WHERE tenant_id = 42
GROUP BY category
ORDER BY total_records DESC"""

JOIN_PARTITIONED_WITH_UNPARTITIONED = """
WITH filtered_events AS (
    SELECT id, tenant_id, category, subcategory, amount, quantity, event_date, score
    FROM scent.public.tenant_transactions
    WHERE tenant_id BETWEEN 10 AND 40
      AND event_date >= DATE '2023-06-01'
      AND event_date < DATE '2024-01-01'
),
product_revenue AS (
    SELECT p.product_id, p.product_name, p.category, p.subcategory, p.unit_price,
        p.supplier_rating, p.stock_quantity,
        COUNT(e.id) AS event_count, SUM(e.amount) AS total_amount, AVG(e.score) AS average_score
    FROM filtered_events e
    JOIN scent.public.product_catalog p
      ON e.category = p.category AND e.subcategory = p.subcategory
    WHERE p.is_available = true AND p.stock_quantity > 50
    GROUP BY p.product_id, p.product_name, p.category, p.subcategory, p.unit_price,
        p.supplier_rating, p.stock_quantity
)
SELECT product_id, product_name, category, subcategory, unit_price, supplier_rating,
    stock_quantity, event_count, total_amount, average_score
FROM product_revenue
WHERE event_count > 0
ORDER BY total_amount DESC NULLS LAST"""


# ------------------------------------------------------------ data-driven checks

def tenant_masks_have_expected_format(result: Result) -> bool:
    if len(result.rows) != 10:
        return False

    try:
        masked_tenant_index = result.columns.index("masked_tenant_id")
        masked_category_index = result.columns.index("masked_category")
    except ValueError:
        return False

    category_masks = {"***Ele", "***Clo", "***Foo", "***Boo", "***Hom"}
    for row in result.rows:
        masked_tenant_id = str(row[masked_tenant_index])
        masked_category = row[masked_category_index]
        if (len(masked_tenant_id) != 5
                or masked_tenant_id[:2] not in {"17", "18"}
                or not masked_tenant_id[2:].isdigit()
                or masked_category not in category_masks):
            return False
    return True


@dataclass(frozen=True)
class QueryCheck:
    name: str
    sql: str
    expected: object
    extract: Callable[[Result], object] = row_count

QUERY_CHECKS: List[QueryCheck] = [
    QueryCheck("verify passthrough scent.public.metrics for count", COUNT_ALL, 300, scalar),
    QueryCheck("verify cache populated with us-west partition", COUNT_US_WEST, 100, scalar),
    QueryCheck("verify masking for scent.public.tenant_transactions with cache populated", MASKED_QUERY, True, tenant_masks_have_expected_format),
    QueryCheck("verify join query returns five rows", JOIN_QUERY, 5),
    QueryCheck("verify topN returns the first three days", TOPN_QUERY, ["2024-01-01", "2024-01-02", "2024-01-03"], lambda result: column_values(result, "day", 3)),
    QueryCheck("verify cache not populated for unconfigured table scent.public.notes", "SELECT payload FROM scent.public.notes WHERE id=1", "hello", scalar),
    QueryCheck("verify tenant_transactions partition range", "SELECT count(*) FROM scent.public.tenant_transactions WHERE tenant_id BETWEEN 20 AND 30", 11000, scalar),
    QueryCheck("verify CTE returns 124 rows for scent.public.tenant_transactions", FILTERED_CTE, 124, row_count),
    QueryCheck("verify OR-predicate CTE returns 248 rows", OR_PREDICATE_CTE, 248, row_count),
    QueryCheck("verify group by and aggregation for scent.public.tenant_transactions", GROUP_BY_QUERY, 10, row_count),
    QueryCheck("verify multiple CTE aggregation returns three rows", MULTI_CTE_QUERY, 3, row_count),
    QueryCheck("verify null and boolean filters return one row", NULL_AND_BOOLEAN_QUERY, 1, row_count),
    QueryCheck("verify join on partitioned x unpartitioned table", JOIN_PARTITIONED_WITH_UNPARTITIONED, 720, row_count),
]

# ------------------------------------------------------------------- scenarios

SCENARIOS: List[Tuple[str, Callable[[Context], None]]] = []


def scenario(title: str):
    def register(fn: Callable[[Context], None]):
        SCENARIOS.append((title, fn))
        return fn
    return register


@scenario("environment")
def environment(ctx: Context) -> None:
    worker_ids = ctx.stack.container_ids(WORKER)
    ctx.require(f"{EXPECTED_WORKERS} worker containers found", len(worker_ids) == EXPECTED_WORKERS)
    mounts = {ctx.stack.cache_mount(worker_id) for worker_id in worker_ids}
    ctx.require("cache dir is a bind mount on every worker", all(m and m[0] == "bind" for m in mounts))
    ctx.require("all workers share one host cache directory", len(mounts) == 1)

    ctx.require("coordinator ready", wait_until(ctx.trino.coordinator_ready, *WAIT))
    ctx.require(
        f"Trino sees {EXPECTED_WORKERS} active workers",
        wait_until(lambda: ctx.query(ACTIVE_WORKERS).scalar() == EXPECTED_WORKERS, *WAIT),
    )

    try:
        ctx.stack.psql((E2E_DIR / "postgres-init.sql").read_text(encoding="utf-8"))
        seeded = True
    except RuntimeError as error:
        print(f"   {error}")
        seeded = False
    ctx.require("postgres seeded from postgres-init.sql", seeded)

@scenario("query results")
def query_results(ctx: Context) -> None:
    for spec in QUERY_CHECKS:
        ctx.check_query(spec.name, spec.sql, spec.expected, spec.extract)

@scenario("concurrent multi-worker slice publish and warm read")
def concurrent_worker_slice(ctx: Context) -> None:
    # This partition is unused by the earlier checks, so the first wave races to populate one
    # cold slice. A second wave then reads concurrently to verify warm hits and zero repopulation.
    sql = "SELECT count(*) FROM scent.public.tenant_transactions WHERE tenant_id = 1 AND event_date = DATE '2023-01-01'"
    expected_rows = 13
    concurrency = 16

    def run_wave() -> List[object]:
        barrier = Barrier(concurrency)

        def run_one():
            barrier.wait(timeout=15)
            return scalar(ctx.query(sql))

        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            futures = [executor.submit(run_one) for _ in range(concurrency)]
            results = []
            for future in futures:
                try:
                    results.append(future.result())
                except Exception as error:
                    results.append(f"query error: {error}")
            return results

    def deltas(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
        return {
            worker_id[:12]: after.get(worker_id, 0) - before.get(worker_id, 0)
            for worker_id in worker_ids
        }

    worker_ids = ctx.stack.container_ids(WORKER)
    miss_needle = "cache miss for public.tenant_transactions"
    hit_needle = "cache hit for public.tenant_transactions"
    publish_needle = "published slice public.tenant_transactions"

    # --- Wave 1: cold concurrent populate ---
    before_misses = ctx.stack.log_count_by_container(WORKER, miss_needle)
    before_hits = ctx.stack.log_count_by_container(WORKER, hit_needle)
    before_publishes = ctx.stack.log_count_by_container(WORKER, publish_needle)

    cold_results = run_wave()
    ctx.check("concurrent cold queries return the correct count", [expected_rows] * concurrency, cold_results)

    after_misses = ctx.stack.log_count_by_container(WORKER, miss_needle)
    after_hits = ctx.stack.log_count_by_container(WORKER, hit_needle)
    after_publishes = ctx.stack.log_count_by_container(WORKER, publish_needle)

    cold_miss_deltas = deltas(before_misses, after_misses)
    cold_hit_deltas = deltas(before_hits, after_hits)
    cold_publish_deltas = deltas(before_publishes, after_publishes)
    cold_workers = {
        worker_id for worker_id in worker_ids
        if after_misses.get(worker_id, 0) > before_misses.get(worker_id, 0)
           or after_hits.get(worker_id, 0) > before_hits.get(worker_id, 0)
    }
    print(f"cold misses by worker: {cold_miss_deltas}", flush=True)
    print(f"cold hits by worker: {cold_hit_deltas}", flush=True)
    print(f"cold publishes by worker: {cold_publish_deltas}", flush=True)

    ctx.check(
        "cold slice queries were processed by multiple workers",
        True,
        len(cold_workers) >= min(2, len(worker_ids)),
        )
    ctx.check("concurrent cold requests published the slice once", 1, sum(cold_publish_deltas.values()))

    # Cache directory names contain the rendered TupleDomain (including brackets), not SQL text.
    slice_files = ctx.stack.worker_files_by_container(path_contains="{[1]}")
    ctx.check(
        "one tenant slice file is visible on every worker",
        len(worker_ids),
        sum(len(files) == 1 for files in slice_files.values()),
    )

    for pattern in ("*.populate.lock", "*.parquet.tmp", "*.lock.new"):
        leftovers = ctx.stack.worker_files_by_container(name=pattern, path_contains="{[1]}")
        ctx.check(
            f"no leftover {pattern} files remain after cold wave",
            0,
            sum(len(files) for files in leftovers.values()),
        )

    # --- Wave 2: warm concurrent reads ---
    warm_results = run_wave()
    ctx.check("concurrent warm queries return the correct count", [expected_rows] * concurrency, warm_results)

    warm_after_misses = ctx.stack.log_count_by_container(WORKER, miss_needle)
    warm_after_hits = ctx.stack.log_count_by_container(WORKER, hit_needle)
    warm_after_publishes = ctx.stack.log_count_by_container(WORKER, publish_needle)

    warm_miss_deltas = deltas(after_misses, warm_after_misses)
    warm_hit_deltas = deltas(after_hits, warm_after_hits)
    warm_publish_deltas = deltas(after_publishes, warm_after_publishes)
    print(f"warm misses by worker: {warm_miss_deltas}", flush=True)
    print(f"warm hits by worker: {warm_hit_deltas}", flush=True)
    print(f"warm publishes by worker: {warm_publish_deltas}", flush=True)

    ctx.check("warm wave produced zero cache misses", 0, sum(warm_miss_deltas.values()))
    ctx.check("warm wave produced zero slice publishes", 0, sum(warm_publish_deltas.values()))
    ctx.check("warm wave served every query from cache", True, sum(warm_hit_deltas.values()) >= concurrency)

    note_files = [
        path for path in (E2E_DIR / "cache" / "public.tenant_transactions").rglob("slice-note.json")
        if "{[1]}" in str(path)
    ]
    note_is_valid = False
    if len(note_files) == 1:
        try:
            note_is_valid = isinstance(json.loads(note_files[0].read_text(encoding="utf-8")), dict)
        except (OSError, json.JSONDecodeError):
            pass
    ctx.check("concurrent queries left exactly one readable slice-note file", True, note_is_valid)

@scenario("populate, then hit")
def populate_then_hit(ctx: Context) -> None:
    ctx.check_query("populate: sum us-east", SUM_US_EAST, 7425.0, scalar)
    with LogDelta(ctx.stack, WORKER, CACHE_HIT) as hits:
        ctx.check_query("hit: sum us-east again", SUM_US_EAST, 7425.0, scalar)
    ctx.check("hit: second run was served from cache", True, hits.delta >= 1)

@scenario("coordinator restart and source outage (cache-first planning)")
def outage(ctx: Context) -> None:
    ctx.stack.restart(COORDINATOR)
    ctx.require("coordinator ready after restart", wait_until(ctx.trino.coordinator_ready, *WAIT))
    # Deliberately no connector query here: memory is empty after the restart, so the next query
    # must plan from the on-disk planning notes. system.runtime.nodes never touches Postgres.
    rejoined = wait_until(
        lambda: ctx.query(ACTIVE_WORKERS).scalar() >= 1,
        *WAIT,
    )
    if not rejoined:
        print("   note: worker not seen as active; continuing anyway")

    misses_before = ctx.stack.log_count(WORKER, CACHE_MISS)
    ctx.stack.stop(POSTGRES)
    try:
        with LogDelta(ctx.stack, COORDINATOR, DELEGATE_PLANNING) as planning:
            ctx.check_query("outage: cached sum served without source", SUM_US_EAST, 7425.0, scalar)
        ctx.check("outage: planning made no delegate call", 0, planning.delta)
        ctx.check("outage: no new cache miss", misses_before, ctx.stack.log_count(WORKER, CACHE_MISS))
    finally:
        ctx.stack.start(POSTGRES)

    ctx.check("postgres back", True, wait_until(lambda: ctx.stack.psql("SELECT 1").strip() == "1", *WAIT))

    # Entries stay fresh for the refresh window, so the delegate stays untouched until a query
    # lands after expiry. Success = a query that finally forwarded getTableHandle to the live source.
    calls_before = ctx.stack.log_count(COORDINATOR, DELEGATE_PLANNING)

    def refreshed() -> bool:
        ctx.query(SUM_US_EAST)
        return ctx.stack.log_count(COORDINATOR, DELEGATE_PLANNING) > calls_before

    ctx.check("postgres back: expired entry refreshes from source", True, wait_until(refreshed, *WAIT))
    ctx.check_query("postgres back: cached sum still correct", SUM_US_EAST, 7425.0, scalar)


@scenario("worker restart (ADR-011: persist, do not wipe)")
def worker_restart(ctx: Context) -> None:
    ctx.stack.restart(WORKER)
    with LogDelta(ctx.stack, WORKER, CACHE_MISS) as misses:
        served = wait_until(lambda: scalar(ctx.query(SUM_US_EAST)) == 7425.0, *WAIT)
    ctx.check("restart: slice still served", True, served)
    ctx.check("restart: no cache miss", 0, misses.delta)

# ------------------------------------------------------------- config validation
#
# The plugin parses cache.partition-column.<schema>.<table> in CachingConnectorFactory when Trino
# creates the catalog, and throws IllegalArgumentException on a malformed value. So a typo in
# scent.properties is only discovered after the Maven build, the docker build, the stack start and
# the coordinator wait have all been paid for (minutes), and then shows up as a catalog that never
# loads. This check reads the same file on the host and mirrors the plugin's rules, so the mistake
# is reported in milliseconds instead.
PARTITION_COLUMN_PREFIX = "cache.partition-column."

def validate_catalog_properties(files: List[Path]) -> List[str]:
    """Return one message per cache.partition-column.* setting the plugin would reject."""
    errors: List[str] = []
    for properties_file in files:
        name = properties_file.relative_to(E2E_DIR)
        for line_number, raw_line in enumerate(properties_file.read_text(encoding="utf-8").splitlines(), 1):
            line = raw_line.strip()
            # Java .properties comments start with # or !; other lines without '=' are not ours.
            if not line or line[0] in "#!" or "=" not in line:
                continue
            key, value = (part.strip() for part in line.split("=", 1))
            if not key.startswith(PARTITION_COLUMN_PREFIX):
                continue
            where = f"{name}:{line_number}: {key}"
            if not key[len(PARTITION_COLUMN_PREFIX):].strip():
                errors.append(f"{where} has no table name; expected {PARTITION_COLUMN_PREFIX}<schema>.<table>")
                continue
            try:
                columns = json.loads(value)
            except json.JSONDecodeError as error:
                errors.append(f"{where} must be a JSON array of column names, e.g. [\"region\"] ({error.msg})")
                continue
            if not isinstance(columns, list) or not columns or any(
                not isinstance(column, str) or not column.strip() for column in columns
            ):
                errors.append(
                    f"{where} must be a non-empty JSON array of non-blank column names; "
                    f"remove the setting to leave the table uncached"
                )
    return errors


def validate_config() -> int:
    files = sorted(E2E_DIR.glob("etc/*/catalog/scent.properties"))
    if not files:
        # Not an error: the catalog file may be named differently. We just cannot vouch for it.
        print("config: no etc/*/catalog/scent.properties found; nothing to validate")
        return 0
    errors = validate_catalog_properties(files)
    for error in errors:
        print(f"config error: {error}")
    if errors:
        return 1
    print(f"config: {len(files)} catalog file(s) OK")
    return 0


# ------------------------------------------------------------------------ main
# Each run overwrites the previous run’s logs
def save_logs(stack: Stack) -> None:
    """Keep the logs: the shell tears the containers down afterwards."""
    directory = E2E_DIR / "logs"
    directory.mkdir(exist_ok=True)
    for service in (COORDINATOR, WORKER, POSTGRES):
        try:
            (directory / f"{service}.log").write_text(stack.logs(service), encoding="utf-8")
        # catch both RuntimeError and OSError, so a missing Docker executable won’t mask the original failure.
        except (RuntimeError, OSError) as error:
            print(f"could not save logs for {service}: {error}")
    print(f"== logs saved to {directory}")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--validate-config", action="store_true",
                        help="check etc/*/catalog/scent.properties for settings the plugin would reject, then exit")
    args = parser.parse_args(argv)

    if args.validate_config:
        return validate_config()

    stack = Stack()
    report = Report()
    ctx = Context(stack, Trino(), report)
    try:
        for title, fn in SCENARIOS:
            report.section(title)
            try:
                fn(ctx)
            except Abort:
                raise
            except Exception:
                traceback.print_exc()
                report.check(f"{title}: scenario ran to completion", True, False)
    except Abort as abort:
        print(f"== aborting: required step failed: {abort}")
    finally:
        save_logs(stack)
    return report.summary()


if __name__ == "__main__":
    sys.exit(main())
