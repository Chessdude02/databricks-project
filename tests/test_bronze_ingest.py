"""Bronze ingest on tiny parquet files that copy the real TLC drift."""

from datetime import datetime

import pyarrow as pa
import pyarrow.fs
import pyarrow.parquet as pq
import pytest

from src.bronze.ingest import list_raw_files, run_bronze
from src.bronze.schemas import BRONZE_SCHEMAS
from src.common.config import Config

_VALUES = {
    "bigint": (1, pa.int64()),
    "double": (2.5, pa.float64()),
    "string": ("N", pa.string()),
    "timestamp_ntz": (datetime(2024, 1, 5, 23, 30), pa.timestamp("us")),
}


def write_yellow(cfg, ym, rows=3, **overrides):
    """Write a yellow file. overrides: column=(value, type), or column=None to leave it out."""
    data = {}
    for name, bronze_type in BRONZE_SCHEMAS["yellow"].items():
        spec = overrides.pop(name, _VALUES[bronze_type])
        if spec is not None:
            data[name] = pa.array([spec[0]] * rows, spec[1])
    for name, spec in overrides.items():
        data[name] = pa.array([spec[0]] * rows, spec[1])
    folder = f"{cfg.raw_root}/yellow"
    pa.fs.LocalFileSystem().create_dir(folder)
    pq.write_table(pa.table(data), f"{folder}/yellow_tripdata_{ym}.parquet")


@pytest.fixture
def cfg(tmp_path):
    return Config(lake_root=str(tmp_path / "lake"), raw_root=str(tmp_path / "raw"))


@pytest.fixture
def bronze(spark, cfg):
    return lambda name="yellow_trips": spark.read.format("delta").load(
        f"{cfg.lake_root}/bronze/{name}"
    )


def test_drifted_files_land_in_one_schema(spark, cfg, bronze):
    write_yellow(
        cfg,
        "2019-01",
        passenger_count=(2.0, pa.float64()),
        airport_fee=(None, pa.null()),
        cbd_congestion_fee=None,
        request_source=None,
    )
    write_yellow(
        cfg,
        "2023-02",
        VendorID=(7, pa.int32()),
        airport_fee=None,
        Airport_fee=(1.75, pa.float64()),
        store_and_fwd_flag=("Y", pa.large_string()),
    )
    assert run_bronze(spark, cfg, ["yellow"]) == (2, 6)

    types = dict(bronze().dtypes)
    assert {c: types[c] for c in BRONZE_SCHEMAS["yellow"]} == BRONZE_SCHEMAS["yellow"]
    old = bronze().where("year_month = '2019-01'").first()
    new = bronze().where("year_month = '2023-02'").first()
    assert (old["passenger_count"], old["airport_fee"], old["cbd_congestion_fee"]) == (
        2,
        None,
        None,
    )
    assert (new["VendorID"], new["airport_fee"], new["store_and_fwd_flag"]) == (7, 1.75, "Y")
    assert new["tpep_pickup_datetime"] == datetime(2024, 1, 5, 23, 30)  # not shifted
    assert new["_source_file"] == "yellow_tripdata_2023-02.parquet"


def test_rerun_skips_and_new_file_is_incremental(spark, cfg, bronze):
    write_yellow(cfg, "2024-01")
    assert run_bronze(spark, cfg, ["yellow"]) == (1, 3)
    assert run_bronze(spark, cfg, ["yellow"]) == (0, 0)
    write_yellow(cfg, "2024-02", rows=5)
    assert run_bronze(spark, cfg, ["yellow"]) == (1, 5)
    assert bronze().count() == 8


def test_changed_or_forced_file_replaces_only_its_month(spark, cfg, bronze):
    write_yellow(cfg, "2024-01")
    write_yellow(cfg, "2024-02")
    run_bronze(spark, cfg, ["yellow"])
    write_yellow(cfg, "2024-01", rows=4000, fare_amount=(9.0, pa.float64()))
    assert run_bronze(spark, cfg, ["yellow"]) == (1, 4000)
    assert bronze().where("year_month = '2024-01'").count() == 4000
    assert bronze().where("year_month = '2024-02'").count() == 3
    assert run_bronze(spark, cfg, ["yellow"], force=True) == (2, 4003)
    assert bronze().count() == 4003


def test_fraction_in_whole_number_column_stops(spark, cfg, bronze):
    write_yellow(cfg, "2019-01", passenger_count=(1.5, pa.float64()))
    with pytest.raises(ValueError, match="fractional values.*passenger_count"):
        run_bronze(spark, cfg, ["yellow"])


def test_lost_manifest_does_not_duplicate_rows(spark, cfg, bronze, tmp_path):
    """Same state as a crash after the data write but before the manifest write."""
    write_yellow(cfg, "2024-01")
    run_bronze(spark, cfg, ["yellow"])
    (tmp_path / "lake/bronze/_ingest_manifest").rename(tmp_path / "gone")
    assert run_bronze(spark, cfg, ["yellow"]) == (1, 3)
    assert bronze().count() == 3


def test_stream_reads_only_new_months(spark, cfg, bronze, tmp_path):
    """Silver will stream from bronze (D-08): a new month must arrive as an append."""
    out, ckpt = str(tmp_path / "out"), str(tmp_path / "ckpt")

    def stream_once():
        q = (
            spark.readStream.format("delta")
            .load(f"{cfg.lake_root}/bronze/yellow_trips")
            .writeStream.format("delta")
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)
            .start(out)
        )
        q.awaitTermination()
        return spark.read.format("delta").load(out).count()

    write_yellow(cfg, "2024-01")
    run_bronze(spark, cfg, ["yellow"])
    assert stream_once() == 3
    write_yellow(cfg, "2024-02", rows=5)
    run_bronze(spark, cfg, ["yellow"])
    assert stream_once() == 8


def test_unexpected_file_name_stops(cfg):
    write_yellow(cfg, "2024-1")
    with pytest.raises(ValueError, match="unexpected file name"):
        list_raw_files(cfg.raw_root, ["yellow"])
