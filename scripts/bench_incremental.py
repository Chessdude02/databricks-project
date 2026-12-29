"""Benchmark: full build of Rung 2 against adding only its newest month.

- full: all 8 Rung 2 files into an empty lake.
- incremental: the 2 files of the newest month, on top of a lake that has the other 6.

Follows the noise rules of D-17: refuses to run on battery, pauses before every timed run,
at least 3 repeats, alternating the two variants. Every run is a new process and gets its
own lake in a temporary folder; the real `lake/` is never touched. The runs log themselves
to results.csv; this script prints medians and spread.

Usage: caffeinate -i python scripts/bench_incremental.py
"""

from __future__ import annotations

import argparse
import csv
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

from src.common.config import Config  # noqa: E402

BASE_MONTHS = ["2026-01", "2026-02", "2026-03"]
NEW_MONTH = "2026-04"
DATASETS = ["yellow", "fhvhv"]
JOBS = ["pipeline_bronze", "pipeline_silver", "pipeline_gold", "pipeline_total"]
NOISY_SPREAD = 0.15  # D-17
CONFIG_L = {"CLUSTER_CONFIG": "L", "SPARK_MASTER": "local[10]", "DRIVER_MEMORY": "14g"}  # D-17


def on_battery() -> bool:
    out = subprocess.run(["pmset", "-g", "batt"], capture_output=True, text=True, check=True)
    return "Battery Power" in out.stdout


def link_raw(raw_root: Path, target: Path, months: list[str]) -> None:
    """A raw folder that holds links to only these months."""
    for dataset in DATASETS:
        (target / dataset).mkdir(parents=True)
        for month in months:
            name = f"{dataset}_tripdata_{month}.parquet"
            source = (raw_root / dataset / name).resolve()
            if not source.exists():
                raise SystemExit(f"missing {source}; run scripts/download_sample.py first")
            (target / dataset / name).symlink_to(source)


def run_once(raw: Path, lake: Path, notes: str, env: dict[str, str]) -> None:
    subprocess.run(
        [sys.executable, "-m", "src.orchestration.run_pipeline", "--notes", notes],
        cwd=ROOT,
        env={**os.environ, **env, "RAW_ROOT": str(raw), "LAKE_ROOT": str(lake)},
        check=True,
        capture_output=True,
        text=True,
    )


def summarize(rows: list[dict], bench_id: str) -> dict[tuple[str, str], list[float]]:
    """(variant, job) -> runtimes of this benchmark, read back from results.csv."""
    times: dict[tuple[str, str], list[float]] = {}
    for r in rows:
        m = re.search(rf"bench {re.escape(bench_id)} (full|incremental) ", r["notes"])
        if m:
            times.setdefault((m[1], r["job_or_query"]), []).append(float(r["runtime_seconds"]))
    return times


def main() -> None:
    ap = argparse.ArgumentParser(description="Full build vs incremental update on Rung 2")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--pause", type=int, default=120, help="seconds before each timed run")
    ap.add_argument("--allow-battery", action="store_true", help="only to test this script")
    args = ap.parse_args()
    battery = on_battery()
    if battery and not args.allow_battery:
        raise SystemExit("On battery: plug the Mac in first (D-17).")

    cfg = Config.from_env()
    env = {**CONFIG_L, "NODE_TYPE": "mac-air-m5-24gb" + ("-on-battery" if battery else "")}
    bench_id = time.strftime("%Y%m%d-%H%M%S")
    work = Path(tempfile.mkdtemp(prefix="bench_incremental_"))
    try:
        raw_root = ROOT / cfg.raw_root
        link_raw(raw_root, work / "raw_base", BASE_MONTHS)
        link_raw(raw_root, work / "raw_all", [*BASE_MONTHS, NEW_MONTH])
        print("building the base lake (not one of the timed variants)", flush=True)
        run_once(work / "raw_base", work / "base", f"bench {bench_id} base build", env)

        for i in range(1, args.repeats + 1):
            for variant in ("full", "incremental"):
                lake = work / "lake"
                if variant == "incremental":
                    shutil.copytree(work / "base", lake)
                time.sleep(args.pause)
                if on_battery() and not battery:
                    raise SystemExit("The Mac was unplugged during the benchmark; stopped.")
                notes = f"bench {bench_id} {variant} repeat {i}/{args.repeats}"
                run_once(work / "raw_all", lake, notes, env)
                shutil.rmtree(lake)
                print(f"finished {variant} {i}/{args.repeats}", flush=True)
    except subprocess.CalledProcessError as exc:
        raise SystemExit(f"pipeline run failed:\n{exc.stderr[-3000:]}") from exc
    finally:
        shutil.rmtree(work, ignore_errors=True)

    with open(ROOT / cfg.results_csv) as f:
        times = summarize(list(csv.DictReader(f)), bench_id)
    print(f"bench {bench_id}: median seconds (min-max, spread)")
    for variant in ("full", "incremental"):
        for job in JOBS:
            t = times[(variant, job)]
            median = statistics.median(t)
            spread = (max(t) - min(t)) / median
            mark = "  NOISY" if spread > NOISY_SPREAD else ""
            limits = f"({min(t):.3f}-{max(t):.3f}, {spread:.1%})"
            print(f"{variant:12} {job:16} {median:8.3f} {limits}{mark}")


if __name__ == "__main__":
    main()
