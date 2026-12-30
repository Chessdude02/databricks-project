"""Phase 6 experiments on Rung 2 (plan: D-30, rule for adopting a change: D-31).

  sort       the sort before partitioned writes (default until D-32), against no sort
  codec      Snappy against ZSTD (also times the queries)
  cores      S, M, L of D-17, plus 10 threads with 4 GB
  partition  silver without partitions, by month, by day (also times the queries)

Noise rules of D-17: needs power, pauses before every run, 3 repeats, a new process per run.
The order of the variants rotates, so heat does not always hit the same one. Everything
happens in a temporary folder; `lake/` is never touched. Times go to benchmarks/results.csv;
sizes, file counts, spill and failed runs go to benchmarks/experiments.csv.

Usage: caffeinate -i python scripts/bench_experiments.py sort
       python scripts/bench_experiments.py --report 20261229-190000   # print results again
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts.bench_incremental import (  # noqa: E402
    BASE_MONTHS,
    CONFIG_L,
    DATASETS,
    NEW_MONTH,
    NOISY_SPREAD,
    link_raw,
    on_battery,
)
from src.common.config import Config  # noqa: E402

METRICS_CSV = Path(os.environ.get("EXPERIMENTS_CSV", ROOT / "benchmarks" / "experiments.csv"))
METRIC_COLUMNS = ["bench_id", "experiment", "variant", "repeat", "metric", "value"]
LAYERS = ["bronze", "silver", "gold"]


def cores(label: str, threads: int, memory: str) -> dict[str, str]:
    return {
        "CLUSTER_CONFIG": label,
        "SPARK_MASTER": f"local[{threads}]",
        "TOTAL_VCPUS": str(threads),
        "DRIVER_MEMORY": memory,
    }


# experiment -> variant -> settings. The first variant is the setup before the experiment.
EXPERIMENTS: dict[str, dict[str, dict[str, str]]] = {
    "sort": {
        "sort": {"MAX_CONCURRENT_WRITERS": "0"},
        "no_sort": {"MAX_CONCURRENT_WRITERS": "8"},
    },
    "codec": {"snappy": {"PARQUET_CODEC": "snappy"}, "zstd": {"PARQUET_CODEC": "zstd"}},
    "cores": {
        "L": cores("L", 10, "14g"),
        "M": cores("M", 4, "8g"),
        "S": cores("S", 2, "4g"),
        "L_4g": cores("L_4g", 10, "4g"),
    },
    "partition": {"month": {}, "none": {}, "day": {}},
}
# What the change is meant to improve (D-31). cores has no rule: it is a comparison only.
TARGETS = {
    "sort": "pipeline_total",
    "codec": "bytes_total",
    "partition": "query_total",
}


# --- running -------------------------------------------------------------------------------


def run(command: list[str], env: dict[str, str]) -> None:
    subprocess.run(
        [sys.executable, *command],
        cwd=ROOT,
        env={**os.environ, **env},
        check=True,
        capture_output=True,
        text=True,
    )


def folder_metrics(name: str, folder: Path) -> dict[str, int]:
    sizes = [p.stat().st_size for p in folder.rglob("*.parquet") if "_delta_log" not in p.parts]
    return {f"bytes_{name}": sum(sizes), f"files_{name}": len(sizes)}


def spill_bytes(events: Path) -> int:
    """Bytes spilled to disk, from Spark's event logs."""
    total = 0
    for path in events.iterdir():
        with open(path) as f:
            for line in f:
                if '"SparkListenerTaskEnd"' in line:
                    metrics = json.loads(line).get("Task Metrics") or {}
                    total += metrics.get("Disk Bytes Spilled", 0)
    return total


def save_metrics(bench_id: str, exp: str, variant: str, repeat: int, metrics: dict) -> None:
    new = not METRICS_CSV.exists()
    with open(METRICS_CSV, "a", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        if new:
            writer.writerow(METRIC_COLUMNS)
        writer.writerows([bench_id, exp, variant, repeat, k, v] for k, v in metrics.items())


class Runner:
    def __init__(self, exp: str, bench_id: str, work: Path, args: argparse.Namespace):
        self.exp, self.bench_id, self.work, self.args = exp, bench_id, work, args
        self.battery = on_battery()
        self.raw = work / "raw"
        self.events = work / "events"
        conf = work / "conf"
        conf.mkdir()
        # The event log is on for every variant, so its small cost is the same for all.
        (conf / "spark-defaults.conf").write_text(
            f"spark.eventLog.enabled true\nspark.eventLog.dir file://{self.events}\n"
            "spark.eventLog.compress false\nspark.eventLog.rolling.enabled false\n"
        )
        node = "mac-air-m5-24gb" + ("-on-battery" if self.battery else "")
        self.env = {**CONFIG_L, "NODE_TYPE": node, "RAW_ROOT": str(self.raw)}
        self.env |= {"TOTAL_VCPUS": "10", "SPARK_CONF_DIR": str(conf)}

    def pause(self) -> None:
        time.sleep(self.args.pause)
        if on_battery() and not self.battery:
            raise SystemExit("The Mac was unplugged during the benchmark; stopped.")

    def pipeline(self, lake: Path, env: dict[str, str], notes: str) -> None:
        command = ["-m", "src.orchestration.run_pipeline", "--notes", notes]
        run(command, {**env, "LAKE_ROOT": str(lake)})

    def once(self, variant: str, repeat: int, base: Path | None) -> dict[str, int]:
        """One timed run of one variant. Returns sizes, file counts and spill."""
        notes = f"bench {self.bench_id} {self.exp} {variant} repeat {repeat}/{self.args.repeats}"
        env = {**self.env, **EXPERIMENTS[self.exp][variant]}
        env["OPTIMIZATION_VARIANT"] = f"{self.exp}={variant}"
        lake = self.work / "lake"
        queries = ["scripts/bench_queries.py", "--notes", notes]
        if self.exp == "partition":
            source = str(base / "silver" / "trips")
            run([*queries, "--trips", source, "--layout", variant, "--out", str(lake)], env)
            metrics = folder_metrics("total", lake)
        else:
            self.pipeline(lake, env, notes)
            metrics = {}
            for layer in LAYERS:
                metrics |= folder_metrics(layer, lake / layer)
            metrics["bytes_total"] = sum(metrics[f"bytes_{layer}"] for layer in LAYERS)
            if self.exp == "codec":
                run([*queries, "--trips", str(lake / "silver" / "trips")], env)
        metrics["spill_bytes"] = spill_bytes(self.events)
        if self.exp != "partition" and repeat == 1:
            check = {**env, "LAKE_ROOT": str(lake)}
            for layer in LAYERS:
                run([f"scripts/verify_{layer}.py"], check)  # exits 1 if any value differs
            metrics["values_verified"] = 1
        return metrics

    def all(self) -> None:
        link_raw(ROOT / Config.from_env().raw_root, self.raw, [*BASE_MONTHS, NEW_MONTH])
        self.events.mkdir()
        base = None
        if self.exp == "partition":
            base = self.work / "base"
            print("building the silver table to copy from (not timed)", flush=True)
            self.pipeline(base, self.env, f"bench {self.bench_id} {self.exp} base build")
        variants = list(EXPERIMENTS[self.exp])
        for i in range(1, self.args.repeats + 1):
            shift = (i - 1) % len(variants)
            for variant in variants[shift:] + variants[:shift]:
                shutil.rmtree(self.work / "lake", ignore_errors=True)
                shutil.rmtree(self.events)
                self.events.mkdir()
                self.pause()
                try:
                    metrics = self.once(variant, i, base)
                    state = "finished"
                except subprocess.CalledProcessError as exc:
                    # A setup that cannot finish (e.g. too little memory) is a result too.
                    metrics, state = {"failed": 1}, "FAILED"
                    errors = re.findall(r".*(?:Error|Exception)\b.*", exc.stderr + exc.stdout)
                    print("\n".join(line[:300] for line in errors[-3:]), flush=True)
                save_metrics(self.bench_id, self.exp, variant, i, metrics)
                print(f"{state} {variant} {i}/{self.args.repeats}", flush=True)


# --- reporting -----------------------------------------------------------------------------


def collect(bench_id: str, time_rows: list[dict], metric_rows: list[dict]) -> tuple[str, dict]:
    """(experiment, variant -> metric -> values). Failed runs only count under 'failed'."""
    metric_rows = [r for r in metric_rows if r["bench_id"] == bench_id]
    if not metric_rows:
        raise SystemExit(f"no results for {bench_id}")
    exp = metric_rows[0]["experiment"]
    failed = {(r["variant"], r["repeat"]) for r in metric_rows if r["metric"] == "failed"}
    values: dict[str, dict[str, list[float]]] = {}
    for r in metric_rows:
        if r["metric"] == "failed" or (r["variant"], r["repeat"]) not in failed:
            by_metric = values.setdefault(r["variant"], {})
            by_metric.setdefault(r["metric"], []).append(float(r["value"]))
    pattern = re.compile(rf"bench {re.escape(bench_id)} {exp} (\w+) repeat (\d+)/")
    query_sums: dict[tuple[str, str], dict[str, list[float]]] = {}
    for r in time_rows:
        m = pattern.search(r["notes"])
        if not m or (m[1], m[2]) in failed or "cold run, dropped" in r["notes"]:
            continue
        job, seconds = r["job_or_query"], float(r["runtime_seconds"])
        values[m[1]].setdefault(job, []).append(seconds)
        if job.startswith("query_"):
            query_sums.setdefault((m[1], m[2]), {}).setdefault(job, []).append(seconds)
    # One query_total per repeat: the sum of that repeat's median time of each query.
    for (variant, _), jobs in sorted(query_sums.items()):
        total = sum(statistics.median(t) for t in jobs.values())
        values[variant].setdefault("query_total", []).append(total)
    return exp, values


def judge(exp: str, old: dict[str, list[float]], new: dict[str, list[float]]) -> tuple[bool, str]:
    """Apply D-31 to one change. Returns (adopt, reason). Value checks are part of the runs."""
    if "failed" in new or "failed" in old:
        return False, "a run failed"
    target = TARGETS[exp]
    before, after = statistics.median(old[target]), statistics.median(new[target])
    gain = 1 - after / before
    # Things that must not get more than 10% worse: total times and size, not every part.
    for metric in ("pipeline_total", "layout_write", "query_total", "bytes_total"):
        if metric != target and metric in old and metric in new:
            worse = statistics.median(new[metric]) / statistics.median(old[metric]) - 1
            if worse > 0.10:
                return False, f"{metric} is {worse:.1%} worse"
    if exp == "sort" and gain >= 0:
        return True, f"{target} is not slower ({gain:+.1%}) and the sort is gone (D-31 exception)"
    if gain < 0.10:
        return False, f"{target} improved by {gain:.1%}, less than 10%"
    if not target.startswith("bytes") and max(new[target]) >= min(old[target]):
        return False, f"{target} improved by {gain:.1%}, but the ranges overlap"
    return True, f"{target} improved by {gain:.1%}"


def report(bench_id: str) -> None:
    with open(ROOT / Config.from_env().results_csv) as f, open(METRICS_CSV) as g:
        exp, values = collect(bench_id, list(csv.DictReader(f)), list(csv.DictReader(g)))
    print(f"experiment {exp}, bench {bench_id}: median (min-max, spread)")
    for variant, metrics in values.items():
        for metric, v in metrics.items():
            median = statistics.median(v)
            spread = (max(v) - min(v)) / median if median else 0.0
            timed = metric.startswith(("pipeline_", "query_", "layout_"))
            mark = "  NOISY" if timed and spread > NOISY_SPREAD else ""
            shown = f"{median:,.3f} ({min(v):,.3f}-{max(v):,.3f}, {spread:.1%})"
            print(f"{variant:8} {metric:18} n={len(v)} {shown}{mark}")
    if exp in TARGETS:
        today, *others = EXPERIMENTS[exp]
        for variant in others:
            if today in values and variant in values:
                adopt, reason = judge(exp, values[today], values[variant])
                print(f"D-31: {'ADOPT' if adopt else 'KEEP ' + today}: {variant}: {reason}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Phase 6 experiments on Rung 2")
    ap.add_argument("experiment", nargs="?", choices=list(EXPERIMENTS))
    ap.add_argument("--report", metavar="BENCH_ID", help="only print the results of a benchmark")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--pause", type=int, default=120, help="seconds before each run")
    ap.add_argument("--allow-battery", action="store_true", help="only to test this script")
    args = ap.parse_args()
    if args.report:
        return report(args.report)
    if not args.experiment:
        ap.error("name an experiment, or use --report")
    if on_battery() and not args.allow_battery:
        raise SystemExit("On battery: plug the Mac in first (D-17).")
    bench_id = time.strftime("%Y%m%d-%H%M%S")
    work = Path(tempfile.mkdtemp(prefix="bench_experiments_"))
    print(f"bench {bench_id}: {args.experiment}, {len(DATASETS)} datasets", flush=True)
    try:
        Runner(args.experiment, bench_id, work, args).all()
    finally:
        shutil.rmtree(work, ignore_errors=True)
    report(bench_id)


if __name__ == "__main__":
    main()
