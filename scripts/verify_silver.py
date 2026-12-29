"""Check that silver holds the same VALUES as bronze: trips + rejected = bronze, per column.

For every mapped column and month it compares the row count and an order-independent
checksum (sum of a hash of each value, NULLs included). Also prints rejects and flags.

Usage: python scripts/verify_silver.py   (after the silver build). Exit code 1 on a difference.
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import functions as F  # noqa: E402

from src.common.config import Config  # noqa: E402
from src.common.paths import LakePaths  # noqa: E402
from src.common.spark import get_spark  # noqa: E402
from src.silver.mapping import COLUMNS, DATASETS, FLAGS, source_columns  # noqa: E402


def checksums(df, columns: dict[str, str]) -> dict[str, dict]:
    """year_month -> {target: checksum, 'rows': count}. columns: target -> column in df."""
    aggs = [F.count("*").alias("rows")]
    for target, name in columns.items():
        # Modulo keeps the sum far from the bigint limit; the cast makes both sides one type.
        value = F.xxhash64(F.col(name).cast(COLUMNS[target][0])) % 2**31
        aggs.append(F.sum(value).alias(target))
    return {r["year_month"]: r.asDict() for r in df.groupBy("year_month").agg(*aggs).collect()}


def main() -> None:
    cfg = Config.from_env()
    paths = LakePaths.from_config(cfg)
    spark = get_spark("verify_silver", cfg)
    trips = spark.read.format("delta").load(paths.table("silver", "trips"))
    rejected = spark.read.format("delta").load(paths.table("silver", "rejected_trips"))

    compared = different = 0
    for dataset in DATASETS:
        mapped = {t: s for t, s in source_columns(dataset).items() if s}
        bronze = spark.read.format("delta").load(paths.table("bronze", f"{dataset}_trips"))
        want = checksums(bronze, mapped)
        both = trips.select("dataset", "year_month", *mapped).unionByName(
            rejected.select("dataset", "year_month", *mapped)
        )
        got = checksums(both.where(F.col("dataset") == dataset), {t: t for t in mapped})
        if want.keys() != got.keys():
            raise SystemExit(f"{dataset}: months differ: {sorted(want.keys() ^ got.keys())}")
        for month in sorted(want):
            for col in ["rows", *mapped]:
                compared += col != "rows"
                if want[month][col] != got[month][col]:
                    different += 1
                    print(f"DIFFERENT {dataset} {month} {col}")
    print(f"month x column pairs compared: {compared}, different: {different}")
    reasons = rejected.groupBy("dataset", "reject_reason").count().orderBy("reject_reason")
    for r in reasons.collect():
        print(f"rejected {r['dataset']} {r['reject_reason']}: {r['count']:,}")
    flags = trips.groupBy("dataset").agg(*[F.count_if(F.col(f)).alias(f) for f in FLAGS])
    for r in flags.orderBy("dataset").collect():
        print(f"flags {r.asDict()}")
    spark.stop()
    if different:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
