"""Raw TLC parquet files -> bronze Delta tables, one table per dataset.

- One file = one month = one `year_month` partition (D-07). `year_month` is the month
  in the FILE NAME. Trips with odd pickup dates stay in the file's month; silver deals
  with them.
- A manifest table records every loaded file. A re-run loads only files that are new or
  whose size changed (D-20).
- Each file replaces its own partition, so loading a file twice never duplicates rows.
- Loaded rows must equal the parquet footer row count, or the job stops.

Usage (from the repo root):
  python -m src.bronze.ingest                               # yellow + fhvhv, new files only
  python -m src.bronze.ingest --datasets yellow fhvhv green # Rung 1 drift sample
  python -m src.bronze.ingest --force                       # reload every file
"""

from __future__ import annotations

import argparse
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.benchmarks.log_run import log_run
from src.bronze.schemas import BRONZE_SCHEMAS, ColumnPlan, plan_columns
from src.common.config import Config
from src.common.logging_utils import get_logger
from src.common.paths import LakePaths
from src.common.spark import get_spark
from src.common.tlc_catalog import schema_signature

log = get_logger("bronze")

DEFAULT_DATASETS = ["yellow", "fhvhv"]  # project scope (D-10)
MANIFEST = "_ingest_manifest"
MANIFEST_SCHEMA = (
    "dataset STRING, year_month STRING, file_name STRING, size_bytes BIGINT, "
    "num_rows BIGINT, ingested_at TIMESTAMP"
)
_FILE_RE = re.compile(r"^(?P<dataset>[a-z]+)_tripdata_(?P<ym>\d{4}-\d{2})\.parquet$")


@dataclass(frozen=True)
class RawFile:
    dataset: str
    year_month: str
    path: Path
    size_bytes: int


def list_raw_files(raw_root: str, datasets: list[str]) -> list[RawFile]:
    """Downloaded files of the given datasets, oldest month first."""
    files = []
    for dataset in datasets:
        for path in sorted((Path(raw_root) / dataset).glob("*.parquet")):
            m = _FILE_RE.match(path.name)
            if not m or m["dataset"] != dataset:
                raise ValueError(f"unexpected file name: {path}")
            files.append(RawFile(dataset, m["ym"], path, path.stat().st_size))
    return files


def loaded_sizes(spark: SparkSession, manifest_path: str) -> dict[tuple[str, str], int]:
    """(dataset, year_month) -> size of the file loaded last."""
    if not DeltaTable.isDeltaTable(spark, manifest_path):
        return {}
    rows = (
        spark.read.format("delta")
        .load(manifest_path)
        .groupBy("dataset", "year_month")
        .agg(F.max_by("size_bytes", "ingested_at").alias("size_bytes"))
        .collect()
    )
    return {(r["dataset"], r["year_month"]): r["size_bytes"] for r in rows}


def check_whole_numbers(df: DataFrame, plans: list[ColumnPlan], file_name: str) -> None:
    """Stop if a double column headed for bigint holds a fraction (the cast would cut it)."""
    cols = [p.source for p in plans if p.needs_whole_number_check]
    if not cols:
        return
    bad = df.agg(*[F.count_if(F.col(c) != F.floor(F.col(c))).alias(c) for c in cols]).first()
    lossy = {c: bad[c] for c in cols if bad[c]}
    if lossy:
        raise ValueError(f"{file_name}: fractional values in whole-number columns: {lossy}")


def ingest_file(spark: SparkSession, raw: RawFile, paths: LakePaths) -> int:
    """Load one raw file into its bronze partition. Returns the number of rows."""
    footer = pq.read_metadata(raw.path)
    plans = plan_columns(raw.dataset, schema_signature(footer))
    df = spark.read.parquet(str(raw.path))
    check_whole_numbers(df, plans, raw.path.name)

    columns = [
        (F.col(p.source) if p.source else F.lit(None)).cast(p.target_type).alias(p.target)
        for p in plans
    ]
    table = paths.table("bronze", f"{raw.dataset}_trips")
    (
        df.select(
            *columns,
            F.lit(raw.path.name).alias("_source_file"),
            F.current_timestamp().alias("_ingested_at"),
            F.lit(raw.year_month).alias("year_month"),
        )
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"year_month = '{raw.year_month}'")
        .partitionBy("year_month")
        .save(table)
    )

    loaded = (
        spark.read.format("delta").load(table).where(F.col("year_month") == raw.year_month).count()
    )
    if loaded != footer.num_rows:
        raise RuntimeError(f"{raw.path.name}: bronze has {loaded}, footer has {footer.num_rows}")

    # Written last: if the job dies before this line, the next run reloads the file.
    now = datetime.now(timezone.utc)
    spark.createDataFrame(
        [(raw.dataset, raw.year_month, raw.path.name, raw.size_bytes, loaded, now)],
        MANIFEST_SCHEMA,
    ).coalesce(1).write.format("delta").mode("append").save(paths.table("bronze", MANIFEST))
    return loaded


def run_bronze(
    spark: SparkSession, cfg: Config, datasets: list[str], force: bool = False
) -> tuple[int, int]:
    """Load every new or changed file. Returns (files loaded, rows loaded)."""
    paths = LakePaths.from_config(cfg)
    files = list_raw_files(cfg.raw_root, datasets)
    if not files:
        raise FileNotFoundError(f"no raw files for {datasets} under {cfg.raw_root}")
    done = loaded_sizes(spark, paths.table("bronze", MANIFEST))
    todo = [f for f in files if force or done.get((f.dataset, f.year_month)) != f.size_bytes]
    log.info("%d files found, %d to load", len(files), len(todo))
    total = 0
    for raw in todo:
        start = time.perf_counter()
        rows = ingest_file(spark, raw, paths)
        total += rows
        log.info("loaded %s: %d rows, %.1fs", raw.path.name, rows, time.perf_counter() - start)
    return len(todo), total


def main() -> None:
    ap = argparse.ArgumentParser(description="Load raw TLC files into bronze Delta tables")
    ap.add_argument("--datasets", nargs="+", default=DEFAULT_DATASETS, choices=list(BRONZE_SCHEMAS))
    ap.add_argument("--force", action="store_true", help="reload files already in the manifest")
    ap.add_argument("--notes", default="", help="extra text for the results.csv row")
    args = ap.parse_args()

    cfg = Config.from_env()
    spark = get_spark("bronze_ingest", cfg)
    try:
        start = time.perf_counter()
        n_files, rows = run_bronze(spark, cfg, args.datasets, args.force)
        elapsed = time.perf_counter() - start
        notes = f"{n_files} files; {'+'.join(args.datasets)}; driver {cfg.driver_memory}"
        if args.notes:
            notes += f"; {args.notes}"
        log_run("p2", "bronze_ingest", elapsed, rows, rows, notes=notes, cfg=cfg)
        log.info("done: %d files, %d rows, %.1fs", n_files, rows, elapsed)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
