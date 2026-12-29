"""Silver trips -> three gold tables of counts and sums (D-25).

- `zone_hourly`: dataset, date, hour, pickup zone. `route_monthly`: dataset, month, pickup
  and dropoff zone. `daily_summary`: dataset, date.
- Money adds up every row, so a charge and its reversal cancel out. Trips, miles and time
  count only rows without a negative fare; negative rows are counted on their own (D-26).
- Trips dated outside their file's month are left out, so a date has one row (D-27).
- Only months whose load time differs from silver are recalculated, in batch (D-28).

Usage (from the repo root, after the silver build):
  python -m src.gold.build
  python -m src.gold.build --force   # recalculate every month, e.g. after a code change
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.benchmarks.log_run import log_run
from src.common.config import Config
from src.common.logging_utils import get_logger
from src.common.paths import LakePaths
from src.common.spark import get_spark
from src.silver.build import month_state
from src.silver.mapping import DATASETS

log = get_logger("gold")

ZONES_CSV = Path(__file__).resolve().parents[2] / "docs" / "data" / "taxi_zone_lookup.csv"
PARTITION = ["dataset", "year_month"]

# table -> columns that, with dataset and year_month, identify one row
TABLES = {
    "zone_hourly": ["pickup_date", "pickup_hour", "pickup_location_id"],
    "route_monthly": ["pickup_location_id", "dropoff_location_id"],
    "daily_summary": ["pickup_date"],
}
MEASURES = {
    "trip_count": "count_if(NOT is_negative_fare)",
    "negative_fare_rows": "count_if(is_negative_fare)",
    "trip_miles_sum": "sum(trip_miles) FILTER (WHERE NOT is_negative_fare)",
    "duration_seconds_sum": "sum(duration_seconds) FILTER (WHERE NOT is_negative_fare)",
    # Yellow = metered fare, FHVHV = base passenger fare: do not add the two together.
    "fare_sum": "sum(fare_amount)",
    # Cash tips are not in the yellow data.
    "recorded_tip_sum": "sum(tip_amount)",
    "tolls_sum": "sum(tolls_amount)",
    "total_amount_sum": "sum(total_amount)",  # yellow only
    "driver_pay_sum": "sum(driver_pay)",  # fhvhv only
}


def gold_input(trips: DataFrame) -> DataFrame:
    return trips.where("NOT is_outside_file_month").withColumn("pickup_hour", F.hour("pickup_at"))


def add_zone_names(spark: SparkSession, df: DataFrame) -> DataFrame:
    """Names are labels only: two names belong to several zone IDs, so grouping uses the ID."""
    zones = spark.read.csv(
        str(ZONES_CSV), header=True, schema="id BIGINT, borough STRING, zone STRING, service STRING"
    )
    for side in ("pickup", "dropoff"):
        if f"{side}_location_id" in df.columns:
            names = zones.select(
                F.col("id").alias(f"{side}_location_id"),
                F.col("borough").alias(f"{side}_borough"),
                F.col("zone").alias(f"{side}_zone"),
            )
            df = df.join(F.broadcast(names), f"{side}_location_id", "left")
    return df


def aggregate(spark: SparkSession, trips: DataFrame, table: str) -> DataFrame:
    keys = [*PARTITION, *TABLES[table]]
    totals = (
        gold_input(trips)
        .groupBy(*keys)
        .agg(
            *[F.expr(sql).alias(name) for name, sql in MEASURES.items()],
            F.max("_bronze_ingested_at").alias("_bronze_ingested_at"),
        )
    )
    named = add_zone_names(spark, totals)
    labels = [c for c in named.columns if c not in totals.columns]
    return named.select(*keys, *labels, *MEASURES, "_bronze_ingested_at")


def gold_state(spark: SparkSession, path: str, dataset: str) -> dict[str, tuple]:
    """year_month -> (silver rows covered, bronze load time)."""
    if not DeltaTable.isDeltaTable(spark, path):
        return {}
    rows = (
        spark.read.format("delta")
        .load(path)
        .where(F.col("dataset") == dataset)
        .groupBy("year_month")
        .agg(
            F.sum(F.col("trip_count") + F.col("negative_fare_rows")).alias("n"),
            F.max("_bronze_ingested_at").alias("t"),
        )
        .collect()
    )
    return {r["year_month"]: (r["n"], r["t"]) for r in rows}


def build_table(
    spark: SparkSession, paths: LakePaths, table: str, dataset: str, silver: dict, force: bool
) -> list[str]:
    """Recalculate the out-of-date months of one table and dataset. Returns those months."""
    path = paths.table("gold", table)
    current = gold_state(spark, path, dataset)
    stale = sorted(m for m, (_, t) in silver.items() if force or current.get(m, (0, None))[1] != t)
    if stale:
        months = ", ".join(f"'{m}'" for m in stale)
        where = f"dataset = '{dataset}' AND year_month IN ({months})"
        trips = spark.read.format("delta").load(paths.table("silver", "trips")).where(where)
        (
            aggregate(spark, trips, table)
            .repartition(*PARTITION)  # one file per partition: gold months are small
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", where)
            .partitionBy(*PARTITION)
            .save(path)
        )
        current = gold_state(spark, path, dataset)
    for month, (n_silver, _) in silver.items():
        n_gold = current.get(month, (0, None))[0]
        if n_gold != n_silver:
            raise RuntimeError(
                f"{table} {dataset} {month}: covers {n_gold} rows, silver has {n_silver}"
            )
    return stale


def run_gold(spark: SparkSession, cfg: Config, force: bool = False) -> tuple[int, int, int]:
    """Update all gold tables. Returns (silver rows read, gold rows written, months updated)."""
    paths = LakePaths.from_config(cfg)
    rows_in = rows_out = n_months = 0
    for dataset in DATASETS:
        trips = spark.read.format("delta").load(paths.table("silver", "trips"))
        trips = trips.where((F.col("dataset") == dataset) & ~F.col("is_outside_file_month"))
        silver = month_state(trips, "_bronze_ingested_at")
        updated: set[str] = set()
        for table in TABLES:
            start = time.perf_counter()
            months = build_table(spark, paths, table, dataset, silver, force)
            updated |= set(months)
            if months:
                gold = spark.read.format("delta").load(paths.table("gold", table))
                n = gold.where(F.col("dataset") == dataset).where(F.col("year_month").isin(months))
                n = n.count()
                rows_out += n
                took = time.perf_counter() - start
                log.info("%s %s: %d months, %d rows, %.1fs", table, dataset, len(months), n, took)
        rows_in += sum(silver[m][0] for m in updated)
        n_months += len(updated)
    return rows_in, rows_out, n_months


def main() -> None:
    ap = argparse.ArgumentParser(description="Build gold tables from silver")
    ap.add_argument("--force", action="store_true", help="recalculate every month")
    ap.add_argument("--notes", default="", help="extra text for the results.csv row")
    args = ap.parse_args()

    cfg = Config.from_env()
    spark = get_spark("gold_build", cfg)
    try:
        start = time.perf_counter()
        rows_in, rows_out, months = run_gold(spark, cfg, args.force)
        elapsed = time.perf_counter() - start
        notes = f"{len(TABLES)} tables; {months} months updated; driver {cfg.driver_memory}"
        if args.notes:
            notes += f"; {args.notes}"
        log_run("p4", "gold_build", elapsed, rows_in, rows_out, notes=notes, cfg=cfg)
        log.info("done: %d silver rows, %d gold rows, %.1fs", rows_in, rows_out, elapsed)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
