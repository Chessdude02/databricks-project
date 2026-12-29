"""Check every gold table against silver: totals per dataset and month, unique keys, zone names.

The expected totals are written out here as plain SQL on silver, not taken from the build code.

Usage: python scripts/verify_gold.py   (after the gold build). Exit code 1 on a difference.
"""

from __future__ import annotations

import math
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.common.config import Config  # noqa: E402
from src.common.paths import LakePaths  # noqa: E402
from src.common.spark import get_spark  # noqa: E402

KEYS = {
    "zone_hourly": "dataset, pickup_date, pickup_hour, pickup_location_id",
    "route_monthly": "dataset, year_month, pickup_location_id, dropoff_location_id",
    "daily_summary": "dataset, pickup_date",
}
EXPECTED = """
SELECT dataset, year_month,
  sum(CASE WHEN fare_amount < 0 THEN 0 ELSE 1 END) AS trip_count,
  sum(CASE WHEN fare_amount < 0 THEN 1 ELSE 0 END) AS negative_fare_rows,
  sum(CASE WHEN fare_amount < 0 THEN 0 ELSE trip_miles END) AS trip_miles_sum,
  sum(CASE WHEN fare_amount < 0 THEN 0 ELSE duration_seconds END) AS duration_seconds_sum,
  sum(fare_amount) AS fare_sum,
  sum(tip_amount) AS recorded_tip_sum,
  sum(tolls_amount) AS tolls_sum,
  sum(total_amount) AS total_amount_sum,
  sum(driver_pay) AS driver_pay_sum
FROM trips
WHERE date_format(pickup_at, 'yyyy-MM') = year_month
GROUP BY dataset, year_month
"""


def main() -> None:
    cfg = Config.from_env()
    paths = LakePaths.from_config(cfg)
    spark = get_spark("verify_gold", cfg)
    trips = spark.read.format("delta").load(paths.table("silver", "trips"))
    trips.createOrReplaceTempView("trips")
    rows = spark.sql(EXPECTED).collect()
    want = {(r["dataset"], r["year_month"]): r.asDict() for r in rows}
    measures = [c for c in rows[0].asDict() if c not in ("dataset", "year_month")]

    compared = different = 0
    for table, key in KEYS.items():
        gold = spark.read.format("delta").load(paths.table("gold", table))
        gold.createOrReplaceTempView("gold")
        sums = ", ".join(f"sum({m}) AS {m}" for m in measures)
        got = {
            (r["dataset"], r["year_month"]): r.asDict()
            for r in spark.sql(
                f"SELECT dataset, year_month, {sums} FROM gold GROUP BY dataset, year_month"
            ).collect()
        }
        if want.keys() != got.keys():
            raise SystemExit(f"{table}: months differ: {sorted(want.keys() ^ got.keys())}")
        for month, expected in want.items():
            for m in measures:
                a, b = expected[m], got[month][m]
                compared += 1
                # Float sums can differ in the last digits: rows are added in another order.
                if a != b and (a is None or b is None or not math.isclose(a, b, rel_tol=1e-9)):
                    different += 1
                    print(f"DIFFERENT {table} {month} {m}: silver {a}, gold {b}")
        repeated = spark.sql(f"SELECT 1 FROM gold GROUP BY {key} HAVING count(*) > 1").count()
        names = [c for c in gold.columns if c.endswith("_zone")]
        unnamed = sum(gold.where(f"{c} IS NULL").count() for c in names)
        different += repeated + unnamed
        print(f"{table}: {gold.count():,} rows, {repeated} repeated keys, {unnamed} without a name")
    spark.stop()
    print(f"totals compared: {compared}, problems: {different}")
    if different:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
