# Phase 6: Performance

**Status: experiments are built and rehearsed on tiny made-up files; none has run on real data
yet.** They need the Mac on power (D-17).

## Plan (D-30)
All on Rung 2 (98,778,816 rows), in this order. A change that wins is switched on before the next.

| # | Command (`caffeinate -i python scripts/bench_experiments.py ...`) | Compared |
|---|---|---|
| 1 | `sort` | today's sort before partitioned writes, against no sort |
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
not measured yet.

## Interview bullets
- **Decision:** Write down the adoption rule before running anything, and let code apply it.
- **Trade-off:** Small real gains are turned down, because this laptop's times vary by up to 15%.
- **Result:** not measured yet.
