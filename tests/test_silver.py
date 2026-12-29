"""Silver build on tiny files: mapping, reject/flag rules, incremental runs, reloaded months."""

from datetime import datetime, timedelta

import pyarrow as pa
import pytest
from tlc_files import write_raw

from src.bronze.ingest import run_bronze
from src.bronze.schemas import BRONZE_SCHEMAS
from src.common.config import Config
from src.silver import build
from src.silver.build import run_silver
from src.silver.mapping import DATASETS, source_columns

TS = pa.timestamp("us")
START = datetime(2024, 1, 5, 23, 30)
END = START + timedelta(minutes=10)


@pytest.fixture
def cfg(tmp_path):
    return Config(lake_root=str(tmp_path / "lake"), raw_root=str(tmp_path / "raw"))


@pytest.fixture
def load(spark, cfg):
    """Load raw files to bronze, build silver, return run_silver's result."""

    def _load():
        run_bronze(spark, cfg, DATASETS)
        return run_silver(spark, cfg)

    return _load


@pytest.fixture
def table(spark, cfg):
    return lambda name="trips": spark.read.format("delta").load(f"{cfg.lake_root}/silver/{name}")


def yellow(cfg, ym="2024-01", rows=3, **cols):
    month = datetime.strptime(ym, "%Y-%m")
    cols.setdefault("tpep_pickup_datetime", (month, TS))
    cols.setdefault("tpep_dropoff_datetime", (month + timedelta(minutes=10), TS))
    write_raw(cfg, "yellow", ym, rows, **cols)


def fhvhv(cfg, ym="2024-01", rows=2, **cols):
    month = datetime.strptime(ym, "%Y-%m")
    cols.setdefault("pickup_datetime", (month, TS))
    cols.setdefault("dropoff_datetime", (month + timedelta(minutes=10), TS))
    write_raw(cfg, "fhvhv", ym, rows, **cols)


@pytest.mark.parametrize("dataset", DATASETS)
def test_every_bronze_column_is_used_once(dataset):
    used = [c for c in source_columns(dataset).values() if c]
    assert sorted(used) == sorted(BRONZE_SCHEMAS[dataset])


def test_both_datasets_share_one_table(cfg, load, table):
    f8, i8, s = pa.float64(), pa.int64(), pa.string()
    yellow(
        cfg,
        VendorID=(2, i8),
        tpep_pickup_datetime=(START, TS),
        tpep_dropoff_datetime=(END, TS),
        trip_distance=(1.1, f8),
        fare_amount=(10.0, f8),
        tip_amount=(2.0, f8),
        tolls_amount=(3.0, f8),
        total_amount=(15.0, f8),
    )
    fhvhv(
        cfg,
        hvfhs_license_num=("HV0003", s),
        pickup_datetime=(START, TS),
        dropoff_datetime=(END, TS),
        trip_miles=(4.4, f8),
        base_passenger_fare=(20.0, f8),
        tips=(5.0, f8),
        tolls=(6.0, f8),
        driver_pay=(12.0, f8),
    )
    assert load() == (5, 5, 0)
    cols = ["vendor", "trip_miles", "fare_amount", "tip_amount", "tolls_amount"]
    cols += ["total_amount", "driver_pay", "duration_seconds", "pickup_at"]
    y = table().where("dataset = 'yellow'").select(cols).first()
    h = table().where("dataset = 'fhvhv'").select(cols).first()
    assert tuple(y) == ("2", 1.1, 10.0, 2.0, 3.0, 15.0, None, 600, START)
    assert tuple(h) == ("HV0003", 4.4, 20.0, 5.0, 6.0, None, 12.0, 600, START)
    assert str(table().select("pickup_date").first()[0]) == "2024-01-05"


def test_impossible_rows_are_rejected_with_reason(cfg, load, table):
    day = timedelta(days=1)
    pickups = [START, START, START, START, datetime(2023, 12, 31), datetime(2009, 1, 1), None]
    dropoffs = [
        END,
        START - timedelta(seconds=1),
        START + day + timedelta(seconds=1),
        START + day,  # exactly 24 h is still allowed
        datetime(2024, 1, 1),  # one month off is still allowed
        datetime(2009, 1, 1, 1),
        END,
    ]
    yellow(cfg, tpep_pickup_datetime=(pickups, TS), tpep_dropoff_datetime=(dropoffs, TS), rows=7)
    fhvhv(cfg)
    assert load() == (9, 5, 0)
    reasons = sorted(r[0] for r in table("rejected_trips").select("reject_reason").collect())
    assert reasons == [
        "dropoff_before_pickup",
        "duration_over_24h",
        "missing_timestamp",
        "pickup_over_1_month_off",
    ]
    assert table().where("is_outside_file_month").count() == 1


def test_unusual_rows_are_kept_and_flagged(cfg, load, table):
    f8 = pa.float64()
    yellow(cfg, fare_amount=([-5.0, 5.0, 5.0], f8), trip_distance=([1.0, 0.0, 200.5], f8))
    fhvhv(cfg)
    load()
    flags = ["is_negative_fare", "is_zero_distance", "is_over_200_miles"]
    rows = table().where("dataset = 'yellow'").select(flags).collect()
    assert sorted(tuple(r) for r in rows) == [
        (False, False, True),
        (False, True, False),
        (True, False, False),
    ]


def test_only_new_months_are_processed(cfg, load, table):
    yellow(cfg)
    fhvhv(cfg)
    assert load() == (5, 5, 0)
    assert load() == (0, 0, 0)
    yellow(cfg, "2024-02", rows=4)
    assert load() == (4, 4, 0)
    assert table().count() == 9


def test_reloaded_month_is_rebuilt_alone(spark, cfg, load, table):
    yellow(cfg)
    yellow(cfg, "2024-02")
    fhvhv(cfg)
    load()
    # TLC republishes January with one impossible row; March is new in the same run.
    bad = [datetime(2024, 1, 1)] * 1999 + [datetime(2024, 2, 9)]
    yellow(cfg, rows=2000, tpep_pickup_datetime=(bad, TS), fare_amount=(9.0, pa.float64()))
    yellow(cfg, "2024-03", rows=5)
    assert load() == (2005, 2004, 1)
    counts = {
        r[0]: r[1]
        for r in table()
        .groupBy("dataset", "year_month")
        .count()
        .select("year_month", "count")
        .where("dataset = 'yellow'")
        .collect()
    }
    assert counts == {"2024-01": 1999, "2024-02": 3, "2024-03": 5}
    assert (
        table().where("dataset = 'yellow' AND year_month = '2024-01' AND fare_amount <> 9").count()
        == 0
    )
    assert table("rejected_trips").count() == 1
    assert load() == (0, 0, 0)


def test_crash_between_the_two_tables_does_not_duplicate(cfg, load, table, monkeypatch):
    end = [datetime(2024, 1, 1, 1), datetime(2024, 1, 1, 1), datetime(2023, 1, 1)]
    yellow(cfg, tpep_dropoff_datetime=(end, TS))
    fhvhv(cfg)
    real = build.split

    class CrashAfterFirst(dict):
        def items(self):
            yield next(iter(super().items()))
            raise RuntimeError("simulated crash")

    monkeypatch.setattr(build, "split", lambda df: CrashAfterFirst(real(df)))
    with pytest.raises(Exception, match="simulated crash"):
        load()
    assert table("rejected_trips").count() == 1
    monkeypatch.setattr(build, "split", real)
    assert load() == (5, 4, 0)
    assert (table().count(), table("rejected_trips").count()) == (4, 1)


def test_missing_rows_stop_the_run(spark, cfg, load):
    yellow(cfg, passenger_count=([1, 2, 3], pa.int64()))
    fhvhv(cfg)
    load()
    spark.sql(f"DELETE FROM delta.`{cfg.lake_root}/silver/trips` WHERE passenger_count = 2")
    with pytest.raises(RuntimeError, match="bronze 3 rows, silver 2 trips"):
        load()
