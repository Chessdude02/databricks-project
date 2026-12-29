# Phase 5: One-command pipeline

**Status: built and tested; the incremental vs full benchmark has not been run yet.** It needs
the Mac on power (D-17).

## What it does
- `python -m src.orchestration.run_pipeline` runs bronze, silver and gold in one Spark session.
- Each layer finds its own new or reloaded months (D-20, D-24, D-28), so the same command does a
  first load, a small update, or nothing.
- If a layer fails, the later ones do not run and the exit code is 1.
- Each finished layer writes one row to `benchmarks/results.csv`; a finished run adds a total.

## The benchmark (`scripts/bench_incremental.py`)

| Variant | What is timed |
|---|---|
| full | all 8 Rung 2 files (98,778,816 rows) into an empty lake |
| incremental | the 2 files of 2026-04 (24,827,193 rows, 25% of the total) on a lake that has the other 6 |

- 3 repeats of each, alternating, 2 minutes of pause before each, median and spread reported.
- It refuses to run on battery and marks a spread above 15% as noisy.
- It works in a temporary folder and never touches `lake/`.
- The per-layer times of the full variant are also the timed Rung 2 runs still open from Phase 2.
- Spark start-up is not in the times.

## Results

| Check | Result |
|---|---|
| Full vs incremental | not measured |
| Nothing new, Rungs 1+2 loaded | 11.846 s, one run, on battery: not a benchmark (`ef13149b6f2b`) |

## Interview bullets
- **Decision:** One plain Python command runs the three layers; each layer works out what changed
  from its own data, so there is no separate "last run" record to get out of step.
- **Trade-off:** No scheduler, retries or dashboard; a failed run is started again by hand.
- **Result:** not measured yet (incremental vs full on Rung 2).
