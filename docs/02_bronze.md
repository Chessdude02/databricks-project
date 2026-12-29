# Phase 2: Bronze

Raw TLC parquet files go into one Delta table per dataset, with one fixed schema, partitioned
by month. Run on the Rung 1 sample only (6 files, 38,271,350 rows). Nothing was scaled up yet.

## What it does
- One table per dataset: `yellow_trips`, `fhvhv_trips`. `green_trips` exists only to test drift
  (Green is outside the scope, D-10).
- Reads each file with its own schema, then maps it onto the bronze schema (D-19).
- Loads only new or changed files, tracked in a manifest table (D-20).
- Keeps all rows and values as TLC published them. No cleaning; that is silver's job.
- Adds 3 columns: `year_month` (from the file name), `_source_file`, `_ingested_at`.

## Results (real runs, owner's Mac, 2026-12-29)

| Check | Result |
|---|---|
| Rows | bronze = parquet footer for all 6 files, 38,271,350 in total |
| Values | 123 raw columns compared, 0 different (count, nulls, min, max, sum; text: count per value) |
| Schema mapping | all 374 yellow/fhvhv/green file schemas since 2015 fit (footers only, not loaded) |
| Load time, empty lake | 37.564 / 37.305 / 37.805 s, median 37.564 s |
| Re-run, nothing new | 0 files loaded, 2.910 s (one run) |
| Size | raw 766,736,688 bytes -> bronze 967,483,860 bytes (1.26x) |

- run_ids: `4d1242637f35`, `9d4534a9a8ae`, `9a379c3b9270`; re-run `923643bd72a2`.
- **The times are not D-17 benchmarks:** the Mac was on battery and there was no 2-minute pause
  between runs. Do not quote them in the README.
- **Bronze is bigger than raw.** TLC files use ZSTD or GZIP; Spark writes Snappy by default.
  Phase 0 assumed the same size, which was wrong. Changing the codec is a Phase 6 question.
- **The slowest file per row has one row group:** yellow 2019-01 took 13.0-13.3 s for 7.7M rows;
  fhvhv 2024-01 (19 row groups) took 11.8-12.4 s for 19.7M. Spark cannot split a row group, so
  that file is read by one core. (It is also the first file, so it includes warm-up.)

## For Phase 3 (silver)
- 704 trips have a pickup outside their file's month (yellow 631, green 73, fhvhv 0).
  `year_month` is the file's month, not the pickup month.
- Reloading a month that was already loaded rewrites its partition. A stream reading bronze stops
  with an error when that happens (Delta's documented behaviour; not tested here). Silver needs
  a plan for it.

## Interview bullets
- **Decision:** Map every file from its own footer onto one fixed schema, and stop on anything
  unknown, because Spark's own options either fail or silently drop columns on this data.
- **Trade-off:** A new TLC column stops the load until someone adds it, instead of the pipeline
  accepting it by itself.
- **Result:** 6 files with 6 different schemas loaded into 3 tables; 123 columns compared
  against raw, 0 different; a re-run loads nothing.
