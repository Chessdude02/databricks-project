"""Time the fixed queries in sql/benchmarks/ on one silver trips table.

Each query runs 4 times in the same Spark session; the first (cold) run is logged but not
used for medians. With --layout, the table is first rewritten with other partitions and
that write is timed too. Started by bench_experiments.py; can also be run alone.

Usage: python scripts/bench_queries.py --trips lake/silver/trips
       python scripts/bench_queries.py --trips lake/silver/trips --layout day --out /tmp/x
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.benchmarks.log_run import log_run, timed_runs  # noqa: E402
from src.common.config import Config  # noqa: E402
from src.common.spark import get_spark  # noqa: E402

QUERIES = {p.stem: p.read_text() for p in sorted((ROOT / "sql" / "benchmarks").glob("*.sql"))}
LAYOUTS = {"none": [], "month": ["dataset", "year_month"], "day": ["dataset", "pickup_date"]}


def write_layout(spark, cfg: Config, source: str, out: str, layout: str, notes: str) -> None:
    start = time.perf_counter()
    writer = spark.read.format("delta").load(source).write.format("delta")
    if LAYOUTS[layout]:
        writer = writer.partitionBy(*LAYOUTS[layout])
    writer.save(out)
    elapsed = time.perf_counter() - start
    rows = spark.read.format("delta").load(out).count()
    if rows != spark.read.format("delta").load(source).count():
        raise RuntimeError(f"layout {layout}: row count changed")
    log_run("p6", "layout_write", elapsed, rows, rows, notes=notes, cfg=cfg)


def run_queries(spark, cfg: Config, trips: str, notes: str) -> None:
    table = spark.read.format("delta").load(trips)
    table.createOrReplaceTempView("trips")
    total = table.count()
    for name, sql in QUERIES.items():

        def run(sql=sql):
            return total, len(spark.sql(sql).collect())

        timed_runs(run, "p6", f"query_{name}", repeats=4, drop_first=True, notes=notes, cfg=cfg)


def main() -> None:
    ap = argparse.ArgumentParser(description="Time the fixed benchmark queries")
    ap.add_argument("--trips", required=True, help="path of a silver trips table")
    ap.add_argument("--layout", choices=list(LAYOUTS), help="rewrite the table first")
    ap.add_argument("--out", help="where to write the rewritten table (with --layout)")
    ap.add_argument("--notes", default="")
    args = ap.parse_args()
    if bool(args.layout) != bool(args.out):
        ap.error("--layout and --out go together")
    cfg = Config.from_env()
    spark = get_spark("bench_queries", cfg)
    try:
        trips = args.trips
        if args.layout:
            write_layout(spark, cfg, trips, args.out, args.layout, args.notes)
            trips = args.out
        run_queries(spark, cfg, trips, args.notes)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
