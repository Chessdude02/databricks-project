# Phase 5: One-command pipeline

**Status: done.** Built, tested and benchmarked on Rung 2, on the owner's Mac.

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

Benchmark `20261229-170832`, 2026-12-29: on power, config L (`local[10]`, 14 GB), 3 runs each, none
dropped. Median seconds, with min-max and spread:

| Layer | Full (98,778,816 rows) | Incremental (24,827,193 rows) |
|---|---|---|
| bronze | 84.748 (75.266-87.682, 14.7%) | 24.959 (22.196-26.259, 16.3%) **noisy** |
| silver | 178.955 (176.811-183.967, 4.0%) | 37.729 (34.365-39.381, 13.3%) |
| gold | 30.783 (28.872-31.180, 7.5%) | 12.343 (10.989-15.050, 32.9%) **noisy** |
| **total** | **295.275** (283.092-299.894, 5.7%) | **76.331** (67.550-79.390, 15.5%) **noisy** |

- **Adding one month is 3.9x faster than a full build** (ratio of medians). Comparing the
  slowest and fastest runs gives a range of 3.6x to 4.4x.
- The new month is 25.1% of the rows and takes 25.9% of the time: time follows new data (D-08).
- "Noisy" means a spread above 15% (D-17). The first run of each variant was the fastest. Heat is
  a possible reason (unverified; macOS logged no thermal warning).
- Silver is the slowest layer: 61% of a full build.
- The Mac was not fully idle: VS Code and this session were open.

### The first attempt ran out of memory
- Benchmark `20261229-165814` used 10 threads with 4 GB. The first full run failed in bronze with
  `OutOfMemoryError: Java heap space`, inside the sort Spark does before a partitioned write.
- 4 GB had worked in earlier single runs, so it was close to the limit. The default is now 14 GB,
  which is config L of D-17.
- **Open question:** building the same 73,951,623-row base lake took 165.215 s with 4 GB
  (`b7beb8ff4161`) and 283.791 s with 14 GB (`68f050e041f4`). One run each, and the 14 GB run came
  right after the test suite, so this proves nothing yet. More memory may not be faster; Phase 6
  has to test it. **Answered 2026-12-30:** with the sort off, 10 threads take the same time with 4 GB
  and 14 GB (medians 257.087 s and 255.923 s; see `06_performance.md`, experiment 3).

### Other run

| Check | Result |
|---|---|
| Nothing new, Rungs 1+2 loaded | 11.846 s, one run, on battery: not a benchmark (`ef13149b6f2b`) |

## Interview bullets
- **Decision:** One plain Python command runs the three layers; each layer works out what changed
  from its own data, so there is no separate "last run" record to get out of step.
- **Trade-off:** No scheduler, retries or dashboard; a failed run is started again by hand.
- **Result:** adding one month took 76 s against 295 s for a full build of 98.8M rows (3.9x,
  median of 3; the 76 s has a 15.5% spread).
