"""One command for the whole pipeline: bronze -> silver -> gold (D-29).

Each layer finds its own new or reloaded months, so the same command does the first full
load, a small update, and a run with nothing to do. If a layer fails, the later ones do not
run and the exit code is 1; run the command again after fixing the cause.

Usage (from the repo root, after downloading files):
  python -m src.orchestration.run_pipeline
"""

from __future__ import annotations

import argparse
import time

from pyspark.sql import SparkSession

from src.benchmarks.log_run import log_run
from src.bronze.ingest import DEFAULT_DATASETS, run_bronze
from src.common.config import Config
from src.common.logging_utils import get_logger
from src.common.spark import get_spark
from src.gold.build import run_gold
from src.silver.build import run_silver

log = get_logger("pipeline")


def run_pipeline(spark: SparkSession, cfg: Config, notes: str = "") -> dict[str, tuple[int, int]]:
    """Run the three layers in order. Returns layer -> (rows in, rows out).

    Writes one results.csv row per finished layer, and a total if all three finish.
    """
    layers = {
        "bronze": lambda: (run_bronze(spark, cfg, DEFAULT_DATASETS)[1],) * 2,
        "silver": lambda: run_silver(spark, cfg)[:2],
        "gold": lambda: run_gold(spark, cfg)[:2],
    }
    notes = f"driver {cfg.driver_memory}; {notes}".strip("; ")
    results = {}
    total = 0.0
    for layer, run in layers.items():
        start = time.perf_counter()
        results[layer] = run()
        elapsed = time.perf_counter() - start
        total += elapsed
        log_run("p5", f"pipeline_{layer}", elapsed, *results[layer], notes=notes, cfg=cfg)
        log.info("%s: %d rows in, %d rows out, %.1fs", layer, *results[layer], elapsed)
    rows_in, rows_out = results["bronze"][0], results["gold"][1]
    log_run("p5", "pipeline_total", total, rows_in, rows_out, notes=notes, cfg=cfg)
    log.info("pipeline done in %.1fs", total)
    return results


def main() -> None:
    ap = argparse.ArgumentParser(description="Run bronze, silver and gold")
    ap.add_argument("--notes", default="", help="extra text for the results.csv rows")
    args = ap.parse_args()
    cfg = Config.from_env()
    spark = get_spark("pipeline", cfg)
    try:
        run_pipeline(spark, cfg, args.notes)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
