"""The one-command pipeline, and the benchmark's bookkeeping."""

import csv
from datetime import datetime

import pyarrow as pa
import pytest
from tlc_files import write_raw

from scripts.bench_incremental import summarize
from src.common.config import Config
from src.orchestration import run_pipeline as pipeline

TS = pa.timestamp("us")


@pytest.fixture
def cfg(tmp_path):
    return Config(
        lake_root=str(tmp_path / "lake"),
        raw_root=str(tmp_path / "raw"),
        results_csv=str(tmp_path / "results.csv"),
    )


def write_month(cfg, ym, rows):
    start = (datetime.strptime(ym, "%Y-%m"), TS)
    write_raw(cfg, "yellow", ym, rows, tpep_pickup_datetime=start, tpep_dropoff_datetime=start)
    write_raw(cfg, "fhvhv", ym, rows, pickup_datetime=start, dropoff_datetime=start)


def logged_jobs(cfg):
    with open(cfg.results_csv) as f:
        return [r["job_or_query"] for r in csv.DictReader(f)]


def test_full_then_incremental_then_nothing(spark, cfg):
    write_month(cfg, "2024-01", 3)
    full = pipeline.run_pipeline(spark, cfg)
    assert full == {"bronze": (6, 6), "silver": (6, 6), "gold": (6, 6)}
    write_month(cfg, "2024-02", 2)
    added = pipeline.run_pipeline(spark, cfg)
    assert added == {"bronze": (4, 4), "silver": (4, 4), "gold": (4, 6)}
    nothing = pipeline.run_pipeline(spark, cfg)
    assert nothing == {"bronze": (0, 0), "silver": (0, 0), "gold": (0, 0)}
    names = ["pipeline_bronze", "pipeline_silver", "pipeline_gold", "pipeline_total"]
    assert logged_jobs(cfg) == names * 3


def test_failed_layer_stops_the_run(spark, cfg, monkeypatch):
    write_month(cfg, "2024-01", 1)

    def broken(*args):
        raise RuntimeError("silver is broken")

    monkeypatch.setattr(pipeline, "run_silver", broken)
    with pytest.raises(RuntimeError, match="silver is broken"):
        pipeline.run_pipeline(spark, cfg)
    assert logged_jobs(cfg) == ["pipeline_bronze"]  # no silver, gold or total row


def test_summarize_uses_only_this_benchmark():
    def row(notes, seconds):
        return {"notes": notes, "job_or_query": "pipeline_total", "runtime_seconds": seconds}

    rows = [
        row("driver 4g; bench A full repeat 1/3", "10.0"),
        row("driver 4g; bench A incremental repeat 1/3", "2.0"),
        row("driver 4g; bench A base build", "7.0"),
        row("driver 4g; bench B full repeat 1/3", "99.0"),
    ]
    assert summarize(rows, "A") == {
        ("full", "pipeline_total"): [10.0],
        ("incremental", "pipeline_total"): [2.0],
    }
