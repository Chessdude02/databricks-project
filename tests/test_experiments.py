"""Phase 6 tooling: the settings reach Spark, results are collected right, D-31 is applied."""

from scripts.bench_experiments import EXPERIMENTS, TARGETS, collect, judge
from src.benchmarks.log_run import log_run
from src.common.config import Config
from src.common.spark import get_spark


def test_no_sort_is_the_default(monkeypatch):
    monkeypatch.delenv("MAX_CONCURRENT_WRITERS", raising=False)
    assert Config().max_concurrent_writers == Config.from_env().max_concurrent_writers == 8  # D-32


def test_settings_reach_spark(spark, monkeypatch):
    monkeypatch.setenv("MAX_CONCURRENT_WRITERS", "5")
    monkeypatch.setenv("PARQUET_CODEC", "zstd")
    cfg = Config.from_env()
    try:
        # getOrCreate reuses the test session and applies the SQL settings to it.
        conf = get_spark("settings", cfg).conf
        assert conf.get("spark.sql.maxConcurrentOutputFileWriters") == "5"
        assert conf.get("spark.sql.parquet.compression.codec") == "zstd"
    finally:
        get_spark("settings", Config())
    assert spark.conf.get("spark.sql.parquet.compression.codec") == "snappy"


def test_variant_label_comes_from_config(tmp_path):
    cfg = Config(results_csv=str(tmp_path / "r.csv"), optimization_variant="sort=no_sort")
    assert log_run("p6", "x", 1.0, cfg=cfg)["optimization_variant"] == "sort=no_sort"
    assert log_run("p6", "x", 1.0, optimization_variant="y", cfg=cfg)["optimization_variant"] == "y"


def metric(variant, repeat, name, value, bench="A"):
    row = {"bench_id": bench, "experiment": "codec", "variant": variant, "repeat": str(repeat)}
    return {**row, "metric": name, "value": str(value)}


def timing(variant, repeat, job, seconds, bench="A", prefix=""):
    notes = f"{prefix}driver 14g; bench {bench} codec {variant} repeat {repeat}/3"
    return {"notes": notes, "job_or_query": job, "runtime_seconds": str(seconds)}


def test_collect_skips_failed_cold_and_other_runs():
    metrics = [
        metric("snappy", 1, "bytes_total", 100),
        metric("snappy", 2, "failed", 1),
        metric("zstd", 1, "bytes_total", 80),
        metric("zstd", 1, "bytes_total", 5, bench="B"),
    ]
    times = [
        timing("snappy", 1, "pipeline_total", 10),
        timing("snappy", 2, "pipeline_bronze", 99),  # this repeat failed later on
        timing("snappy", 1, "query_a", 50, prefix="repeat 1/4; cold run, dropped from median; "),
        timing("snappy", 1, "query_a", 2, prefix="repeat 2/4; "),
        timing("snappy", 1, "query_a", 4, prefix="repeat 3/4; "),
        timing("snappy", 1, "query_b", 1, prefix="repeat 2/4; "),
        timing("snappy", 1, "pipeline_total", 77, bench="B"),
    ]
    exp, values = collect("A", times, metrics)
    assert exp == "codec"
    assert values["snappy"] == {
        "bytes_total": [100],
        "failed": [1],
        "pipeline_total": [10],
        "query_a": [2, 4],
        "query_b": [1],
        "query_total": [4],  # median of query_a (3) + query_b (1)
    }
    assert values["zstd"] == {"bytes_total": [80]}


def test_adoption_rule():
    old = {"pipeline_total": [100, 102, 104], "bytes_total": [50, 50, 50]}
    faster = {"pipeline_total": [80, 82, 84], "bytes_total": [50, 50, 50]}
    same = {"pipeline_total": [99, 101, 103], "bytes_total": [50, 50, 50]}
    slower = {"pipeline_total": [103, 105, 106], "bytes_total": [50, 50, 50]}
    assert judge("sort", old, faster)[0]
    assert judge("sort", old, same)[0]  # the exception: not slower is enough
    assert not judge("sort", old, slower)[0]
    assert not judge("sort", old, {**faster, "bytes_total": [56, 56, 56]})[0]
    assert not judge("sort", old, {**faster, "failed": [1]})[0]

    smaller = {"pipeline_total": [105, 106, 107], "bytes_total": [40, 40, 40]}
    assert judge("codec", old, smaller)[0]
    assert not judge("codec", old, {**smaller, "pipeline_total": [120, 121, 122]})[0]
    assert not judge("codec", old, {**smaller, "bytes_total": [46, 46, 46]})[0]

    month = {"query_total": [10, 11, 12], "layout_write": [60, 60, 60], "bytes_total": [50]}
    day = {"query_total": [8, 9, 10.5], "layout_write": [60, 60, 60], "bytes_total": [50]}
    assert "overlap" in judge("partition", month, day)[1]


def test_every_judged_experiment_starts_with_todays_setup():
    today = {exp: next(iter(EXPERIMENTS[exp])) for exp in TARGETS}
    assert today == {"sort": "sort", "codec": "snappy", "partition": "month"}
