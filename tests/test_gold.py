"""Gold build on tiny files: counting rules, dates, zone names, only changed months."""

from datetime import date, datetime, timedelta

import pyarrow as pa
import pytest
from tlc_files import write_raw

from src.bronze.ingest import run_bronze
from src.common.config import Config
from src.gold.build import TABLES, run_gold
from src.silver.build import run_silver
from src.silver.mapping import DATASETS

TS, F8, I8 = pa.timestamp("us"), pa.float64(), pa.int64()


@pytest.fixture
def cfg(tmp_path):
    return Config(lake_root=str(tmp_path / "lake"), raw_root=str(tmp_path / "raw"))


@pytest.fixture
def load(spark, cfg):
    def _load():
        run_bronze(spark, cfg, DATASETS)
        run_silver(spark, cfg)
        return run_gold(spark, cfg)

    return _load


@pytest.fixture
def table(spark, cfg):
    return lambda name: spark.read.format("delta").load(f"{cfg.lake_root}/gold/{name}")


def write(cfg, dataset, ym, pickups, **cols):
    prefix = "tpep_" if dataset == "yellow" else ""
    cols[f"{prefix}pickup_datetime"] = (pickups, TS)
    cols[f"{prefix}dropoff_datetime"] = ([p + timedelta(minutes=10) for p in pickups], TS)
    write_raw(cfg, dataset, ym, len(pickups), **cols)


JAN = datetime(2024, 1, 5, 23, 30)


def test_reversed_charge_cancels_and_trip_counts_once(cfg, load, table):
    """A charge, its exact reversal, and one normal trip in another zone."""
    write(
        cfg,
        "yellow",
        "2024-01",
        [JAN, JAN, JAN],
        fare_amount=([10.0, -10.0, 7.0], F8),
        tip_amount=([2.0, -2.0, 1.0], F8),
        trip_distance=([3.0, 3.0, 4.0], F8),
        PULocationID=([132, 132, 4], I8),
    )
    write(cfg, "fhvhv", "2024-01", [JAN], driver_pay=(12.0, F8))
    assert load() == (4, 3 + 3 + 2, 2)

    day = table("daily_summary").where("dataset = 'yellow'").first()
    assert (day["trip_count"], day["negative_fare_rows"]) == (2, 1)
    assert (day["fare_sum"], day["recorded_tip_sum"]) == (7.0, 1.0)
    assert (day["trip_miles_sum"], day["duration_seconds_sum"]) == (7.0, 1200)
    assert (day["pickup_date"], day["driver_pay_sum"]) == (date(2024, 1, 5), None)

    jfk = table("zone_hourly").where("pickup_location_id = 132").first()
    assert (jfk["pickup_hour"], jfk["trip_count"], jfk["fare_sum"]) == (23, 1, 0.0)
    assert (jfk["pickup_borough"], jfk["pickup_zone"]) == ("Queens", "JFK Airport")

    app = table("route_monthly").where("dataset = 'fhvhv'").first()
    assert (app["driver_pay_sum"], app["total_amount_sum"]) == (12.0, None)
    assert app["dropoff_zone"] == "Newark Airport"


def test_trip_outside_file_month_is_left_out(cfg, load, table):
    write(cfg, "yellow", "2024-01", [JAN, datetime(2024, 2, 1)])
    write(cfg, "yellow", "2024-02", [datetime(2024, 2, 1)])
    write(cfg, "fhvhv", "2024-01", [JAN])
    load()
    rows = table("daily_summary").where("dataset = 'yellow'").orderBy("pickup_date").collect()
    assert [(r["pickup_date"], r["trip_count"]) for r in rows] == [
        (date(2024, 1, 5), 1),
        (date(2024, 2, 1), 1),
    ]


def test_only_changed_months_are_recalculated(spark, cfg, load, table):
    feb = datetime(2024, 2, 3)
    write(cfg, "yellow", "2024-01", [JAN])
    write(cfg, "yellow", "2024-02", [feb])
    write(cfg, "fhvhv", "2024-01", [JAN])
    assert load()[2] == 3
    assert load() == (0, 0, 0)

    # January is republished with more rows; March is new.
    write(cfg, "yellow", "2024-01", [JAN] * 3000, fare_amount=(1.0, F8))
    write(cfg, "yellow", "2024-03", [datetime(2024, 3, 1)])
    assert load() == (3001, 2 * len(TABLES), 2)
    for name in TABLES:
        counts = table(name).where("dataset = 'yellow'").select("year_month", "trip_count")
        assert {tuple(r) for r in counts.collect()} == {
            ("2024-01", 3000),
            ("2024-02", 1),
            ("2024-03", 1),
        }
    assert run_gold(spark, cfg, force=True)[2] == 4


def test_lost_gold_rows_stop_the_run(spark, cfg, load):
    write(cfg, "yellow", "2024-01", [JAN, JAN + timedelta(days=1)])
    write(cfg, "fhvhv", "2024-01", [JAN])
    load()
    path = f"{cfg.lake_root}/gold/daily_summary"
    spark.sql(f"DELETE FROM delta.`{path}` WHERE pickup_date = '2024-01-06'")
    with pytest.raises(RuntimeError, match="daily_summary yellow 2024-01: covers 1 rows"):
        load()
