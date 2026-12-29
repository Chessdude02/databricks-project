"""Bronze -> silver: one shared trip table, plus a table of rejected rows.

- New bronze months arrive by streaming with `availableNow` (D-08), one stream per dataset.
- The stream skips bronze commits that rewrite a month (it would stop on them). After the
  stream, each month's bronze load time is compared with the one stored in silver; months
  that differ are rebuilt on their own (D-24).
- Impossible rows go to `rejected_trips` with a reason; unusual rows stay, flagged (D-22).
- Duplicates are not removed (D-23).
- Every run ends with a check: trips + rejected = bronze, for every month.

Usage (from the repo root, after bronze ingest):
  python -m src.silver.build
"""

from __future__ import annotations

import argparse
import time

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.benchmarks.log_run import log_run
from src.common.config import Config
from src.common.logging_utils import get_logger
from src.common.paths import LakePaths
from src.common.spark import get_spark
from src.silver.mapping import DATASETS, to_silver

log = get_logger("silver")

TRIPS = "trips"
REJECTED = "rejected_trips"


def split(df: DataFrame) -> dict[str, DataFrame]:
    """Rejected rows first: see rebuild_month for why the order matters."""
    return {
        REJECTED: df.where("reject_reason IS NOT NULL"),
        TRIPS: df.where("reject_reason IS NULL").drop("reject_reason"),
    }


def stream_new_months(spark: SparkSession, paths: LakePaths, dataset: str) -> None:
    """Append bronze rows not seen before, then stop."""

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        for name, rows in split(to_silver(batch, dataset)).items():
            (
                rows.write.format("delta")
                .mode("append")
                .partitionBy("dataset", "year_month")
                # Delta ignores a batch it has already written, so a retry after a crash
                # between the two tables cannot duplicate rows.
                .option("txnAppId", f"silver_{dataset}_{name}")
                .option("txnVersion", batch_id)
                .save(paths.table("silver", name))
            )

    (
        spark.readStream.format("delta")
        .option("skipChangeCommits", "true")
        .load(paths.table("bronze", f"{dataset}_trips"))
        .writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", paths.checkpoint(f"silver_{dataset}"))
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


def rebuild_month(spark: SparkSession, paths: LakePaths, dataset: str, year_month: str) -> None:
    """Replace one month in both tables from the current bronze rows.

    `trips` is written last because its load time marks the month as up to date: if the
    job dies in between, the next run rebuilds the month again.
    """
    bronze = spark.read.format("delta").load(paths.table("bronze", f"{dataset}_trips"))
    month = bronze.where(F.col("year_month") == year_month)
    for name, rows in split(to_silver(month, dataset)).items():
        (
            rows.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"dataset = '{dataset}' AND year_month = '{year_month}'")
            .partitionBy("dataset", "year_month")
            .save(paths.table("silver", name))
        )


def month_state(df: DataFrame, loaded_col: str) -> dict[str, tuple]:
    """year_month -> (row count, bronze load time)."""
    rows = df.groupBy("year_month").agg(F.count("*").alias("n"), F.max(loaded_col).alias("t"))
    return {r["year_month"]: (r["n"], r["t"]) for r in rows.collect()}


def silver_state(spark: SparkSession, paths: LakePaths, name: str, dataset: str) -> dict:
    path = paths.table("silver", name)
    if not DeltaTable.isDeltaTable(spark, path):
        return {}
    df = spark.read.format("delta").load(path).where(F.col("dataset") == dataset)
    return month_state(df, "_bronze_ingested_at")


def build_dataset(spark: SparkSession, paths: LakePaths, dataset: str) -> tuple[int, int, int]:
    """Bring one dataset up to date. Returns (bronze rows read, trips written, months rebuilt)."""
    bronze = month_state(
        spark.read.format("delta").load(paths.table("bronze", f"{dataset}_trips")), "_ingested_at"
    )
    before = silver_state(spark, paths, TRIPS, dataset)
    stream_new_months(spark, paths, dataset)

    trips = silver_state(spark, paths, TRIPS, dataset)
    stale = sorted(m for m, (_, t) in bronze.items() if trips.get(m, (0, None))[1] != t)
    for month in stale:
        log.info("%s %s: bronze was reloaded, rebuilding the month", dataset, month)
        rebuild_month(spark, paths, dataset, month)
    if stale:
        trips = silver_state(spark, paths, TRIPS, dataset)

    rejected = silver_state(spark, paths, REJECTED, dataset)
    for month in sorted(bronze.keys() | trips.keys() | rejected.keys()):
        n_bronze, n_trips, n_rejected = (
            state.get(month, (0, None))[0] for state in (bronze, trips, rejected)
        )
        if n_bronze != n_trips + n_rejected:
            raise RuntimeError(
                f"{dataset} {month}: bronze {n_bronze} rows, "
                f"silver {n_trips} trips + {n_rejected} rejected"
            )
    changed = [m for m in bronze if trips.get(m) != before.get(m)]
    rows_in = sum(bronze[m][0] for m in changed)
    rows_out = sum(trips[m][0] for m in changed)
    log.info(
        "%s: %d months updated (%d rebuilt), %d rows in, %d trips, %d rejected",
        *(dataset, len(changed), len(stale), rows_in, rows_out, rows_in - rows_out),
    )
    return rows_in, rows_out, len(stale)


def run_silver(spark: SparkSession, cfg: Config) -> tuple[int, int, int]:
    """Update silver for every dataset in scope. Returns totals of build_dataset."""
    paths = LakePaths.from_config(cfg)
    results = [build_dataset(spark, paths, d) for d in DATASETS]
    rows_in, rows_out, rebuilt = (sum(r[i] for r in results) for i in range(3))
    return rows_in, rows_out, rebuilt


def main() -> None:
    ap = argparse.ArgumentParser(description="Build silver trips from bronze")
    ap.add_argument("--notes", default="", help="extra text for the results.csv row")
    args = ap.parse_args()

    cfg = Config.from_env()
    spark = get_spark("silver_build", cfg)
    try:
        start = time.perf_counter()
        rows_in, rows_out, rebuilt = run_silver(spark, cfg)
        elapsed = time.perf_counter() - start
        notes = f"{rebuilt} months rebuilt; driver {cfg.driver_memory}"
        if args.notes:
            notes += f"; {args.notes}"
        log_run("p3", "silver_build", elapsed, rows_in, rows_out, notes=notes, cfg=cfg)
        log.info("done: %d rows in, %d trips, %.1fs", rows_in, rows_out, elapsed)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
