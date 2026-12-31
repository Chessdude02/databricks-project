# Phase 6: Performance

**Status: all 4 experiments have run. No sort is now the default (D-32); Snappy and monthly
partitions stay. None ran under full D-17 conditions: 1 was on battery and 3 had Brave open (both
approved by the owner), 2 had Safari open, 4 had Brave open and macOS analysing photos.**

## Plan (D-30)
All on Rung 2 (98,778,816 rows), in this order. A change that wins is switched on before the next.

| # | Command (`caffeinate -i python scripts/bench_experiments.py ...`) | Compared |
|---|---|---|
| 1 | `sort` | the sort before partitioned writes (default until D-32), against no sort |
| 2 | `codec` | Snappy against ZSTD: build time, size, query time |
| 3 | `cores` | S (2 threads, 4 GB), M (4, 8 GB), L (10, 14 GB) of D-17, plus 10 threads with 4 GB |
| 4 | `partition` | silver without partitions, by month (today), by day: write, files, query time |

- 3 repeats, 2 minutes of pause before every run, a new process per run, variant order rotates.
- After the first run of each pipeline variant, every value is checked against raw, bronze and silver.
- Times go to `benchmarks/results.csv`; sizes, file counts, spill and failures to
  `benchmarks/experiments.csv`. `--report <bench id>` prints a result again.

## When a change is adopted (D-31, applied by `judge()`)
- Its target is at least 10% better: total pipeline time for `sort`, total size for `codec`, sum of
  the four query times for `partition`. `cores` is a comparison only.
- For time, its slowest run beats today's fastest run.
- Total build time, total query time and total size are not more than 10% worse. Single layers and
  single queries are reported but do not block.
- The value checks pass and no run failed.
- Exception: no sort is adopted if it is simply not slower.

## Test queries (`sql/benchmarks/`)

| Query | Reads |
|---|---|
| `one_day` | one day, by hour and zone |
| `one_month` | one month of FHVHV, by route |
| `one_zone` | JFK Airport over all months |
| `full_scan` | every row, four columns summed or counted |

Each runs 4 times per session; the first (cold) run is logged but not used.

## What the probe showed (2026-12-29, one FHVHV month, 4 GB, 10 threads, one run, not timed)

| Setup | Spill to disk | Peak memory per task | File size |
|---|---|---|---|
| today | 1,627,644,351 bytes | 234,880,608 bytes | 713,488,166 bytes |
| no sort (`spark.sql.maxConcurrentOutputFileWriters`) | 0 | 8,454,128 bytes | 692,790,118 bytes |
| ZSTD | 1,627,644,351 bytes | 234,880,608 bytes | 568,669,047 bytes |

- This confirms that the sort before a partitioned write causes the spill in bronze.
- The probe was a one-off script, not in the repo; experiment 1 measures the same thing again.

## Results

### Experiment 1: no sort before partitioned writes
Benchmark `20261229-193938`, 2026-12-29, config L, 3 runs each, none dropped. **Run on battery**:
compare the two columns with each other, not with runs on power.

| | With the sort (old default) | No sort (default since D-32) | Change (medians) |
|---|---|---|---|
| Total time | 262.360 s (240.556-295.023, 20.8%) noisy | 203.055 s (197.472-236.019, 19.0%) noisy | 22.6% less |
| Bronze | 71.269 s (70.024-96.444, 37.1%) noisy | 67.672 s (62.741-67.750, 7.4%) | 5.0% less |
| Silver | 165.747 s (144.484-167.607, 14.0%) | 113.306 s (112.701-141.320, 25.3%) noisy | 31.6% less |
| Gold | 26.589 s (24.803-30.973, 23.2%) noisy | 22.030 s (21.999-27.027, 22.8%) noisy | 17.1% less |
| Spill to disk | 6,804,627,476 bytes | 0 | gone |
| Size of all layers | 5,936,451,461 bytes | 5,861,269,694 bytes | 1.3% less |
| Files | 157 | 157 | same |
| Values checked | all match | all match | |

- **D-31 says adopt.** 22.6% faster, and the slowest run without the sort (236.019 s) beat the
  fastest run with it (240.556 s). That gap is small, and both totals are noisy (spread above 15%).
- The spill result does not depend on power: 0 bytes in all 3 runs.
- With 14 GB the sort still spilled 6.8 GB, so more memory did not remove the spill.
- Most of the time saved is in silver.
- Memory use after the change was not measured beyond the probe above.
- Rows labelled `baseline` in results.csv up to this benchmark used the sort; later ones do not.
  Do not compare the two groups as if they were the same setup.

### Experiment 2: Snappy against ZSTD
Benchmark `20261230-150109`, 2026-12-30, config L, on power, no sort, 3 runs each, none dropped.

| | Snappy (today) | ZSTD | Change (medians) |
|---|---|---|---|
| Size of all layers | 5,861,269,693 bytes | 4,761,051,828 bytes | 18.8% less |
| Total build time | 318.893 s (190.918-320.930, 40.8%) noisy | 329.607 s (248.054-331.970, 25.5%) noisy | 3.4% more |
| Four queries, sum | 3.643 s (2.106-3.746, 45.0%) noisy | 4.200 s (3.256-4.730, 35.1%) noisy | 15.3% more |
| Files | 157 | 152 | |
| Spill to disk | 0 | 0 | same |
| Values checked | all match | all match | |

- **D-31 says keep Snappy.** ZSTD passes the size target, but the queries are more than 10% slower.
- **The times are not clean.** The same Snappy build took 190.918 s in run 1 and 318.893 s in run 2.
  Safari was open: it was playing media at 15:13 and opened new pages from 15:21 to 15:25, during
  the runs. That breaks "other apps closed" (D-17). Whether Safari caused the slowdown is not
  proven. macOS recorded no heat or performance warning. 2026-12-30: experiment 3 slowed down in
  the same way with Safari closed, so Safari is probably not the main cause.
- The direction is the same in every pair of runs (run 1, 2, 3 of each):

| ZSTD against Snappy | Run 1 | Run 2 | Run 3 |
|---|---|---|---|
| Build time | +29.9% | +3.4% | +3.4% |
| Four queries, sum | +54.6% | +15.3% | +26.3% |

- Sizes do not depend on what else is running, so the 18.8% stands.
- Do not compare these times with experiment 1 or Phase 5.

### Experiment 3: threads and memory
Benchmark `20261230-165806`, 2026-12-30, on power, no sort, Snappy, 3 runs each, none dropped or
failed. A comparison only: no setting changes.

| | S: 2 threads, 4 GB | M: 4 threads, 8 GB | L: 10 threads, 14 GB (today) | 10 threads, 4 GB |
|---|---|---|---|---|
| Total time | 514.342 s (392.844-530.506, 26.8%) noisy | 308.645 s (249.511-327.601, 25.3%) noisy | 255.923 s (175.556-261.001, 33.4%) noisy | 257.087 s (255.634-264.122, 3.3%) |
| Bronze | 154.737 s | 81.868 s | 67.116 s | 69.941 s |
| Silver | 310.766 s | 189.418 s | 154.241 s | 157.910 s |
| Gold | 41.172 s | 34.608 s | 28.445 s | 30.183 s |
| Spill to disk | 0 | 0 | 0 | 0 |
| Files | 100 | 116 | 157 | 157 |
| Size of all layers | 6,060,162,741 bytes | 6,033,992,188 bytes | 5,861,269,707 bytes | 5,861,268,342 bytes |
| Values checked | all match | all match | all match | all match |

- **More threads help, but less and less.** 2 to 4 threads: 1.67x faster. 4 to 10: 1.21x. 2 to 10:
  2.01x with 5 times the threads. L beat M, and M beat S, in all 3 rounds. The M5 has 4 fast and 6
  slower cores, which fits this curve (cause not proven).
- **Memory does not matter here.** With 10 threads, 4 GB and 14 GB differ by 0.5%. The crash of
  `20261229-165814` did not come back: 4 GB finished 3 of 3 runs. Rung 3 and 4 are not tested.
- **The first run was much faster again:** L took 175.556 s in run 1, then 255.923 s and 261.001 s.
  Experiment 2 showed the same. Sustained load on a laptop without a fan would explain it, but
  macOS recorded no heat warning, so this is not proven. 10 threads with 4 GB never ran first,
  which is probably why only its times are steady.
- **Conditions:** Brave was open (at most 24.5% of one core in checks once a minute) and held a
  "video" lock from 18:13 to 18:32, during the last three runs. macOS photo analysis used
  up to about 1.5 cores between 17:40 and 18:12. The slowdown started before both.

### Experiment 4: silver partitions
Benchmark `20261230-183515`, 2026-12-30, config L, on power, no sort, Snappy, 3 runs each, none
dropped. Each run copies the same silver `trips` table (98,778,684 rows) into a layout, then times
the queries. "By month" and "by day" also partition by dataset.

| | By month (today) | No partitions | By day |
|---|---|---|---|
| Four queries, sum | 2.535 s (2.289-2.644, 14.0%) | 3.279 s (3.058-3.399, 10.4%) | 3.338 s (3.029-3.548, 15.5%) noisy |
| Change | | 29.3% more | 31.7% more |
| `one_day` | 0.255 s | 0.291 s | 0.267 s |
| `one_month` | 0.567 s | 0.743 s | 0.802 s |
| `one_zone` | 0.493 s | 0.496 s | 0.557 s |
| `full_scan` | 1.214 s | 1.752 s | 1.718 s |
| Write time | 67.142 s | 62.059 s (noisy) | 75.388 s |
| Files | 50 | 36 | 399 |
| Size | 3,010,203,774 bytes | 3,083,186,200 bytes | 2,618,932,641 bytes |
| Spill to disk | 0 | 0 | 0 |

- **D-31 says keep monthly partitions.** The slowest monthly run (2.644 s) beat the fastest run of
  both others (3.058 s and 3.029 s).
- **By day** is 13.0% smaller, but has 8 times the files, writes 12.3% slower, and was not faster
  even for the one-day query.
- **No partitions** writes 7.6% faster, and would also lose month replacement (D-20, D-24).
- **Why the full scan is slower** without monthly partitions was not checked.
- **Limits:** single queries take 0.2 to 1.8 s and their single times are noisy; the sums are
  steadier. Layouts were checked by row count only, not value by value. At Rung 3 and 4 the result
  may differ.
- **Conditions:** the untimed build ran first, so the first timed run was not on a rested Mac. Brave
  was open, playing until 18:36, before the timed runs; it used about 10% of one core at 18:45.
  macOS photo analysis ran from 18:42 to 19:09 and used 5 cores in one check during a pause.

## Interview bullets
- **Decision:** Write down the adoption rule before running anything, and let code apply it.
- **Trade-off:** Small real gains are turned down, because this laptop's times vary by up to 15%.
- **Result:** one Spark setting removed 6.8 GB of spill and cut the Rung 2 build from 262 s to 203 s
  (medians of 3, on battery, both noisy). ZSTD, daily partitions and no partitions were measured and
  turned down.
