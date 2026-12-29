"""Count data-quality problems in bronze, per dataset and month. Read-only.

Evidence for the silver rules (Phase 3). Output: docs/data/bronze_profile.csv, one row per
dataset x month x check, with the number of rows that hit the check.

Usage: python scripts/profile_bronze.py   (after bronze ingest)
"""

from __future__ import annotations

import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import functions as F  # noqa: E402

from src.bronze.schemas import BRONZE_SCHEMAS  # noqa: E402
from src.common.config import Config  # noqa: E402
from src.common.paths import LakePaths  # noqa: E402
from src.common.spark import get_spark  # noqa: E402

OUT = ROOT / "docs" / "data" / "bronze_profile.csv"

# SQL conditions; {p} = pickup column, {d} = dropoff column.
COMMON = {
    "pickup_null": "{p} IS NULL",
    "dropoff_null": "{d} IS NULL",
    "pickup_outside_file_month": "date_format({p}, 'yyyy-MM') <> year_month",
    "pickup_over_1_month_off": "abs(months_between(trunc({p}, 'MM'), "
    "to_date(year_month || '-01'))) > 1",
    "dropoff_before_pickup": "{d} < {p}",
    "dropoff_equals_pickup": "{d} = {p}",
    "duration_over_24h": "timestampdiff(SECOND, {p}, {d}) > 86400",
    "location_null": "PULocationID IS NULL OR DOLocationID IS NULL",
    "location_outside_1_265": "NOT (PULocationID BETWEEN 1 AND 265) "
    "OR NOT (DOLocationID BETWEEN 1 AND 265)",
}
DATASETS = {
    "yellow": {
        "pickup": "tpep_pickup_datetime",
        "dropoff": "tpep_dropoff_datetime",
        "key": ["VendorID", "PULocationID", "DOLocationID"],
        "checks": {
            "distance_zero": "trip_distance = 0",
            "distance_negative": "trip_distance < 0",
            "distance_over_200mi": "trip_distance > 200",
            "fare_negative": "fare_amount < 0",
            "fare_zero": "fare_amount = 0",
            "fare_over_1000": "fare_amount > 1000",
            "total_negative": "total_amount < 0",
            "passenger_count_null": "passenger_count IS NULL",
            "passenger_count_zero": "passenger_count = 0",
        },
    },
    "fhvhv": {
        "pickup": "pickup_datetime",
        "dropoff": "dropoff_datetime",
        "key": ["hvfhs_license_num", "PULocationID", "DOLocationID"],
        "checks": {
            "distance_zero": "trip_miles = 0",
            "distance_negative": "trip_miles < 0",
            "distance_over_200mi": "trip_miles > 200",
            "fare_negative": "base_passenger_fare < 0",
            "fare_zero": "base_passenger_fare = 0",
            "fare_over_1000": "base_passenger_fare > 1000",
            "driver_pay_negative": "driver_pay < 0",
            "trip_time_differs_over_60s": "abs(trip_time - timestampdiff(SECOND, {p}, {d})) > 60",
        },
    },
}


def extra_rows(df, columns: list[str], where: str = "true"):
    """Per month: rows beyond the first one that share the same values in `columns`.

    Groups by a 64-bit hash. At about 20M rows per month a false match is very unlikely.
    """
    return (
        df.where(where)
        .select("year_month", F.xxhash64(*columns).alias("h"))
        .groupBy("year_month", "h")
        .count()
        .groupBy("year_month")
        .agg(F.sum(F.col("count") - 1).alias("n"))
        .collect()
    )


def main() -> None:
    cfg = Config.from_env()
    paths = LakePaths.from_config(cfg)
    spark = get_spark("profile_bronze", cfg)
    out = []
    for dataset, spec in DATASETS.items():
        df = spark.read.format("delta").load(paths.table("bronze", f"{dataset}_trips"))
        p, d = spec["pickup"], spec["dropoff"]
        checks = {k: v.format(p=p, d=d) for k, v in {**COMMON, **spec["checks"]}.items()}
        aggs = [F.count("*").alias("rows")]
        aggs += [F.count_if(F.expr(sql)).alias(name) for name, sql in checks.items()]
        for r in df.groupBy("year_month").agg(*aggs).collect():
            out += [(dataset, r["year_month"], k, r[k]) for k in ["rows", *checks]]
        repeats = {
            "exact_duplicate_extra_rows": extra_rows(df, list(BRONZE_SCHEMAS[dataset])),
            "same_trip_key_extra_rows": extra_rows(df, [p, d, *spec["key"]]),
        }
        for name, rows in repeats.items():
            out += [(dataset, r["year_month"], name, r["n"]) for r in rows]
    spark.stop()

    out.sort()
    with open(OUT, "w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["dataset", "year_month", "check", "row_count"])
        writer.writerows(out)
    print(f"wrote {OUT.relative_to(ROOT)}: {len(out)} rows")


if __name__ == "__main__":
    main()
