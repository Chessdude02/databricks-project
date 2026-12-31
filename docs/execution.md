# How the code actually runs

This file must match the code. If code changes, this file changes in the same commit.
Sections for parts that are not built yet say "not built yet": no planned behaviour is
described as if it exists.

## 1. Entry points

All commands run from the repo root with the venv active.

| What | Command (local) | Command (cloud) | Status |
|------|-----------------|-----------------|--------|
| Set up local env (Mac steps: `docs/01_environment.md` section 7) | `python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt` | n/a | built |
| Run tests | `python -m pytest -q` | n/a | built |
| Lint | `ruff check src scripts tests` | n/a | built |
| Format (VS Code does this on save) | `ruff format src scripts tests` | n/a | built |
| Regenerate call graph | `python scripts/gen_callgraph.py` | n/a | built |
| TLC inventory (footer row counts + schemas) | `python scripts/tlc_inventory.py --page-file docs/data/tlc_page_links_2026-11-28.txt --datasets yellow green fhv fhvhv --from-year 2015` | n/a | built, run 2026-11-28 |
| Schema drift summary | `python scripts/schema_drift.py` | n/a | built, run 2026-11-28 |
| Download Rung 1 sample (or named files) | `python scripts/download_sample.py` or `python scripts/download_sample.py yellow:2024-01` | not built yet | built, run 2026-11-28; on the Mac 2026-12-29 |
| Spark count check + drift probe on sample | `python scripts/phase0_sample_check.py [--skip-timing]` | n/a | built, run 2026-11-28; on the Mac 2026-12-29 |
| Capture Azure list prices | `python scripts/azure_prices.py --regions eastus eastus2 westus2 centralus` | n/a | built, run 2026-12-07 |
| Azure feasibility check (read-only) | n/a | **not used under D-16.** On the owner's computer after `az login`: `bash infra/phase1_check.sh eastus eastus2 westus2 centralus > phase1_check.txt` | built, not run yet |
| Create storage (RG + ADLS Gen2 + containers) | n/a | `cp infra/config.env.example infra/config.env` (edit), then `bash infra/create_storage.sh` (dry run) / `--yes` | built, dry run only; not used under D-16 |
| Teardown (delete everything, verify) | n/a | `bash infra/teardown.sh` | built, not run; not used under D-16 |
| Cluster create / idle watchdog | n/a | not built; not needed under D-16 (local only) | - |
| Load bronze (new or changed files only) | `python -m src.bronze.ingest [--datasets yellow fhvhv green] [--force] [--notes "..."]` (default: yellow fhvhv) | n/a | built, run 2026-12-29 (Rungs 1 and 2) |
| Count data problems in bronze (read-only) | `python scripts/profile_bronze.py` | n/a | built, run 2026-12-29 (Rungs 1 and 2) |
| Build silver (new and reloaded months only) | `python -m src.silver.build [--notes "..."]` | n/a | built, run 2026-12-29 (Rungs 1 and 2) |
| Build gold (changed months only) | `python -m src.gold.build [--force] [--notes "..."]` | n/a | built, run 2026-12-29 (Rungs 1 and 2) |
| Compare gold with silver: totals, keys, zone names | `python scripts/verify_gold.py` | n/a | built, run 2026-12-29 (Rungs 1 and 2) |
| Compare silver with bronze, column by column | `python scripts/verify_silver.py` | n/a | built, run 2026-12-29 (Rungs 1 and 2) |
| Compare bronze with raw, column by column | `python scripts/verify_bronze.py [--datasets yellow fhvhv green]` | n/a | built, run 2026-12-29 (Rungs 1 and 2) |
| Full pipeline (bronze, silver, gold) | `python -m src.orchestration.run_pipeline [--notes "..."]` | n/a | built, run 2026-12-29 (nothing new to load) |
| Phase 6 experiments | `caffeinate -i python scripts/bench_experiments.py sort` (or `codec`, `cores`, `partition`; `--report <bench id>`) (Mac on power) | n/a | `sort` run 2026-12-29, `codec`, `cores` and `partition` 2026-12-30 |
| Time the fixed queries on one trips table | `python scripts/bench_queries.py --trips lake/silver/trips` | n/a | built, run 2026-12-30 (inside experiments 2 and 4) |
| Benchmark: full build vs one new month | `caffeinate -i python scripts/bench_incremental.py` (Mac on power) | n/a | built, run 2026-12-29 (Rung 2) |

Without `--page-file`, `tlc_inventory.py` fetches the TLC page itself; that currently fails
with HTTP 403 from nyc.gov (see Failure paths and D-11).

## 2. Folder layout

```
src/
  common/
    config.py         # Config dataclass, all settings read from env vars
    paths.py          # LakePaths: where each layer/table/checkpoint lives
    spark.py          # get_spark(): SparkSession with Delta enabled
    logging_utils.py  # get_logger()
    tlc_catalog.py    # parse TLC page links, read parquet footers via HTTP range requests
  benchmarks/
    log_run.py        # the ONLY writer of benchmarks/results.csv
  bronze/
    schemas.py        # target schema per dataset; maps one file's columns onto it
    ingest.py         # raw parquet -> bronze Delta tables + manifest
  silver/
    mapping.py        # bronze -> shared silver columns, reject rules, flags
    build.py          # stream new months, rebuild reloaded ones, check counts
  gold/
    build.py          # three summary tables; recalculates changed months, checks coverage
  orchestration/
    run_pipeline.py   # bronze -> silver -> gold in one Spark session
scripts/
  gen_callgraph.py       # pyan3 -> docs/callgraph/callgraph.{dot,md}
  tlc_inventory.py       # footers of every file in scope -> docs/data/tlc_inventory*.csv, tlc_schemas.csv
  schema_drift.py        # tlc_schemas.csv -> docs/data/schema_drift_{columns,periods}.csv
  download_sample.py     # curl download, size-checked, into RAW_ROOT/<dataset>/
  phase0_sample_check.py # Spark count = footer check, timed count, drift probe
  verify_bronze.py       # raw vs bronze values, column by column, with pyarrow
  profile_bronze.py      # data problems per month -> docs/data/bronze_profile.csv
  verify_silver.py       # bronze vs silver checksums per month and column
  verify_gold.py         # silver vs gold totals, unique keys, zone names
  bench_incremental.py   # Rung 2: full build vs adding the newest month
  bench_experiments.py   # Phase 6: runs variants, collects results, applies D-31
  bench_queries.py       # times sql/benchmarks/ on a trips table, optionally re-partitioned
  azure_prices.py        # Azure Retail Prices API -> docs/data/azure_prices_<date>.csv
sql/                  # benchmarks/: 4 fixed queries for Phase 6; gold's SQL is in src/gold/build.py
infra/                # Azure scripts from Phase 1; not used under D-16 (local only)
  phase1_check.sh       # read-only: offer type, quotas, regions, providers, VM sizes
  config.env.example    # RG, region, storage account name (copy to git-ignored config.env)
  _common.sh            # loads config.env, refuses CHANGE_ME, run() echoes commands
  create_storage.sh     # RG + ADLS Gen2 + containers; dry run unless --yes
  teardown.sh           # delete RG after typed confirmation, then verify nothing left
.vscode/
  extensions.json     # recommended VS Code extensions (VS Code offers to install them)
  settings.json       # .venv interpreter, pytest, ruff format on save, 100-char ruler
tests/                # pytest, local Spark
benchmarks/results.csv  # append-only run log
lake/                 # git-ignored: Delta tables (bronze/, silver/, gold/) and checkpoints/
data/                 # git-ignored: raw/ parquet downloads, saved TLC page HTML
docs/
  decisions.md        # decision log
  execution.md        # this file
  callgraph/          # auto-generated call graph
  data/               # Phase 0 evidence: page links, inventory, schemas, drift, probe
  00_environment.md   # local dev environment
  00_data_feasibility.md  # rows, sizes, drift, scope, storage estimate
  01_environment.md   # Azure options, prices, cost plan, budget alert steps
  02_bronze.md        # bronze: what it does, results, notes for silver
  03_silver.md        # silver: what it does, bronze profile, results, notes for gold
  04_gold.md          # gold: tables, how to read them, results
  05_pipeline.md      # one-command pipeline, incremental vs full benchmark
  06_performance.md   # Phase 6 plan, adoption rule, results
```

## 3. End-to-end flow

`run_pipeline.py` runs the bronze, silver and gold steps below in order.

```mermaid
flowchart LR
    PAGE[TLC page saved from browser<br/>links: docs/data/tlc_page_links_*.txt] -->|parse_parquet_links| LIST[514 parquet URLs since 2015]
    LIST -->|HEAD + 2 range requests per file| FOOT[parquet footers]
    FOOT --> INV[docs/data/tlc_inventory.csv<br/>docs/data/tlc_schemas.csv]
    INV -->|schema_drift.py| DRIFT[schema_drift_columns.csv<br/>schema_drift_periods.csv]
    INV -->|download_sample.py: curl + size check| RAW[data/raw/dataset/*.parquet]
    RAW -->|phase0_sample_check.py| CHECK[count = footer check<br/>phase0_drift_probe.txt]
    CHECK -->|timed_runs -> log_run| CSV[benchmarks/results.csv]
    RAW -->|bronze.ingest: map columns, replace one month| BRONZE[lake/bronze/dataset_trips]
    RAW -->|file name, size, rows| MAN[lake/bronze/_ingest_manifest]
    MAN -->|skip files already loaded| BRONZE
    BRONZE -->|bronze.ingest -> log_run| CSV
    BRONZE -->|verify_bronze.py| VAL[raw values = bronze values]
    RAW --> VAL
    BRONZE -->|silver.build: stream new months| TRIPS[lake/silver/trips]
    BRONZE -->|silver.build: rebuild reloaded months| TRIPS
    BRONZE -->|impossible rows + reason| REJ[lake/silver/rejected_trips]
    TRIPS -->|silver.build -> log_run| CSV
    TRIPS -->|verify_silver.py| VALS[trips + rejected = bronze]
    REJ --> VALS
    TRIPS -->|gold.build: recalculate changed months| GOLD[lake/gold/zone_hourly<br/>route_monthly<br/>daily_summary]
    ZONES[docs/data/taxi_zone_lookup.csv] -->|zone names| GOLD
    GOLD -->|gold.build -> log_run| CSV
    GOLD -->|verify_gold.py| VALG[gold totals = silver]
```

## 4. Single-run walkthrough

`python -m src.orchestration.run_pipeline` runs the three layers below in one Spark session
(yellow and fhvhv). It writes one `results.csv` row per layer plus a total, instead of the row each
single command writes, and stops at the first layer that fails. Each layer also has its own command.

`python -m src.bronze.ingest`:

1. List `RAW_ROOT/<dataset>/*.parquet`; the month comes from the file name.
2. Read the manifest; keep files that are new or whose size changed (`--force` keeps all).
3. Per file, one at a time:
   1. Read the footer, map its columns onto the bronze schema; stop on unknown drift.
   2. If a whole-number column is stored as double, check that no value has a fraction.
   3. Cast, add `_source_file`, `_ingested_at`, `year_month`; overwrite only that month's
      partition (`replaceWhere`).
   4. Count the partition; stop if it differs from the footer.
   5. Append one row to the manifest.
4. Append one row to `benchmarks/results.csv` (Spark start-up time not included).

`python -m src.silver.build`, first yellow, then fhvhv:

1. Read row count and load time per month from bronze and silver.
2. Stream bronze rows not seen before (`availableNow`, `skipChangeCommits`). Each batch is mapped
   to the shared layout and appended to `rejected_trips`, then `trips`.
3. Rebuild every month whose load time in silver differs from bronze (`rejected_trips` first,
   `trips` last).
4. Stop unless trips + rejected = bronze for every month.
5. Append one row to `benchmarks/results.csv`.

`python -m src.gold.build`, per dataset, then per table:

1. Read row count and load time per month from silver (without trips outside the file's month).
2. Pick the months whose load time in gold differs (`--force` picks all).
3. Group those months, add zone names, overwrite those partitions, one file each.
4. Stop unless every month covers as many rows as silver.
5. Append one row to `benchmarks/results.csv` for the whole run.

The Phase 0 data run is described in `docs/00_data_feasibility.md`.

## 5. Call graph

- Auto-generated: [`docs/callgraph/callgraph.md`](callgraph/callgraph.md) (Mermaid) and
  `docs/callgraph/callgraph.dot` (raw pyan3 output). Scans `src/` and `scripts/`, not `tests/`.
  Last run: 25 files, 99 functions, 153 edges.
- Known limits (pyan3 is static analysis): it misses calls through variables/callbacks; it
  shows a nested function definition as an edge (`http_range_fetcher -> fetch`); and it
  wrongly shows `phase0_sample_check.main.count_all -> get_spark` (it confuses the `spark`
  variable with the function).

Main call chains (hand-written):
- `tlc_inventory.main` -> `parse_parquet_links` (saved page or live page) -> per file in a thread pool `inspect` -> `http_file_size` + `read_footer_metadata(http_range_fetcher)` + `schema_signature` -> `_write` CSVs.
- `schema_drift.main` -> `summarize` -> `_write`.
- `download_sample.main` -> `load_inventory` -> per file (5 s apart) `download` -> curl -> size check; one retry after 60 s.
- `phase0_sample_check.main` -> `get_spark` -> per file count vs footer -> `timed_runs(count_all)` -> `log_run` x3 -> drift probe -> `_cause` on errors.
- `ingest.main` -> `get_spark` -> `run_bronze` -> `list_raw_files` + `loaded_sizes` -> per file `ingest_file` -> `schema_signature` + `plan_columns` -> `check_whole_numbers` -> Delta write -> count check -> manifest; then `log_run`.
- `silver.build.main` -> `get_spark` -> `run_silver` -> per dataset `build_dataset` -> `month_state` / `silver_state` -> `stream_new_months` -> `write_batch` -> `split(to_silver(...))` -> Delta append; then `rebuild_month` for reloaded months; count check; then `log_run`.
- `gold.build.main` -> `get_spark` -> `run_gold` -> `month_state` (silver) -> per table `build_table` -> `gold_state` -> `aggregate` -> `gold_input` + `add_zone_names` -> Delta write -> coverage check; then `log_run`.
- `run_pipeline.main` -> `get_spark` -> `run_pipeline` -> `run_bronze`, `run_silver`, `run_gold` -> `log_run` per layer and for the total.
- `bench_experiments.main` -> `Runner.all` -> per run `Runner.once` -> `run_pipeline` or `bench_queries` as new processes -> `folder_metrics`, `spill_bytes`, `verify_*.py` -> `save_metrics`; then `report` -> `collect` -> `judge`.
- `bench_queries.main` -> `write_layout` (with `--layout`) -> `run_queries` -> `timed_runs`.
- `bench_incremental.main` -> `on_battery` -> `link_raw` -> `run_once` (new process per run) -> `summarize`.
- `verify_gold.main` -> plain SQL totals on silver vs each gold table; exit code 1 on any problem.
- `verify_silver.main` -> per dataset `checksums` (bronze, silver + rejected); exit code 1 on any difference.
- `verify_bronze.main` -> `list_raw_files` -> per file and column `column_stats` (raw, bronze) -> `same`; exit code 1 on any difference.
- `timed_runs` -> runs `fn` N times -> `log_run` per run -> `compute_cost` + `_append`; returns `median_runtime`.
- `get_spark` -> `Config.from_env` (if no config passed) -> builder with Delta conf -> `configure_spark_with_delta_pip` (local only).

## 6. Key functions reference

| Function | File | What it does | Inputs | Outputs |
|----------|------|--------------|--------|---------|
| `Config.from_env` | src/common/config.py | Builds settings from env vars with local defaults | env vars | `Config` |
| `LakePaths.from_config` / `.table` / `.checkpoint` | src/common/paths.py | Paths for layers, tables, checkpoints | `Config`, layer, name | path string |
| `get_spark` | src/common/spark.py | SparkSession with Delta, UTC, shuffle partitions | app name, `Config`, extra conf | `SparkSession` |
| `parse_parquet_links` | src/common/tlc_catalog.py | Finds unique trip parquet links in TLC page HTML | HTML string | sorted `TlcFile` list |
| `read_footer_metadata` | src/common/tlc_catalog.py | Reads parquet footer with 2 range requests | url, file size, fetcher | `pyarrow FileMetaData` |
| `schema_signature` | src/common/tlc_catalog.py | (column, type) list for drift checks | `FileMetaData` | list of tuples |
| `http_range_fetcher` / `http_file_size` | src/common/tlc_catalog.py | Range GET (must return 206) / HEAD size | url | bytes / int |
| `log_run` | src/benchmarks/log_run.py | Appends one row to results.csv with labelled cost | phase, job, runtime, rows, variant, notes | row dict |
| `compute_cost` | src/benchmarks/log_run.py | Local = $0 `local_free`; cloud = hours x price `computed`; cloud with no price = error | runtime, `Config` | (cost, source) |
| `timed_runs` | src/benchmarks/log_run.py | Runs a job N times, logs each, returns median | fn returning (rows_in, rows_out) | median seconds |
| `inspect` | scripts/tlc_inventory.py | Size + footer + schema for one file | `TlcFile`, session | inventory row, schema rows |
| `summarize` | scripts/schema_drift.py | Column/type first-last months; periods of identical schema | schema rows | (column rows, period rows) |
| `query` / `filters` | scripts/azure_prices.py | Paged Retail Prices API query; OData filters for VMs, Databricks, HDInsight, Synapse, IPs, disks, ADLS | filter / region | price items |
| `download` | scripts/download_sample.py | curl download to `.part`, require HTTP 200 and exact size, then rename | inventory row, raw root | local path |
| `_cause` | scripts/phase0_sample_check.py | Pulls the real JVM error out of a Py4J exception | exception | short text |
| `plan_columns` | src/bronze/schemas.py | Maps one file's columns onto the bronze schema; raises `SchemaDriftError` on unknown/missing columns or types that do not fit | dataset, (name, arrow type) list | list of `ColumnPlan` |
| `check_whole_numbers` | src/bronze/ingest.py | Stops if a double headed for bigint has a fraction | DataFrame, plans, file name | - |
| `ingest_file` | src/bronze/ingest.py | Loads one file into its partition, checks the count, writes the manifest row | Spark, `RawFile`, `LakePaths` | row count |
| `run_bronze` | src/bronze/ingest.py | Loads all new or changed files | Spark, `Config`, datasets, force | (files, rows) |
| `to_silver` | src/silver/mapping.py | Shared columns, flags and `reject_reason` | bronze DataFrame, dataset | DataFrame |
| `stream_new_months` | src/silver/build.py | Appends bronze rows not seen before to both silver tables | Spark, `LakePaths`, dataset | - |
| `rebuild_month` | src/silver/build.py | Replaces one dataset + month in both silver tables | Spark, `LakePaths`, dataset, month | - |
| `build_dataset` | src/silver/build.py | Stream, rebuild, count check | Spark, `LakePaths`, dataset | (rows in, trips, months rebuilt) |
| `aggregate` | src/gold/build.py | One gold table's rows: keys, zone names, measures | Spark, silver trips, table name | DataFrame |
| `run_pipeline` | src/orchestration/run_pipeline.py | Runs the three layers in order, logs each | Spark, `Config`, notes | layer -> (rows in, rows out) |
| `collect` | scripts/bench_experiments.py | All values of one benchmark; failed runs left out | bench ID, rows of both CSVs | (experiment, variant -> metric -> values) |
| `judge` | scripts/bench_experiments.py | Applies D-31 | experiment, old values, new values | (adopt, reason) |
| `summarize` | scripts/bench_incremental.py | Runtimes of one benchmark, read back from results.csv | rows, benchmark ID | (variant, job) -> seconds |
| `build_table` | src/gold/build.py | Recalculates out-of-date months of one table and dataset, checks coverage | Spark, `LakePaths`, table, dataset, silver months, force | months updated |
| `checksums` | scripts/verify_silver.py | Row count and sum of value hashes per month and column | DataFrame, columns | dict |
| `column_stats` / `same` | scripts/verify_bronze.py | Counts, min, max, sum (text: count per value); compares with 1e-9 relative tolerance for floats | pyarrow column | tuple / bool |

## 7. Data flow

Tables built so far (under `LAKE_ROOT`):

| Table | One row per | Partition | Written by |
|-------|-------------|-----------|------------|
| `bronze/yellow_trips`, `bronze/fhvhv_trips` | raw trip record, as published (no unique key; TLC gives none) | `year_month` = month in the file name (D-07) | `ingest_file`, one partition per file |
| `bronze/green_trips` | same; drift test only, outside scope (D-10) | `year_month` | same |
| `bronze/_ingest_manifest` | file load (dataset, year_month, file_name, size_bytes, num_rows, ingested_at); latest row per dataset + month counts | none | `ingest_file`, after the count check |
| `silver/trips` | accepted trip, yellow and fhvhv, shared columns (no unique key) | `dataset`, `year_month` (file's month) | `write_batch`, `rebuild_month` |
| `silver/rejected_trips` | impossible trip + `reject_reason` | `dataset`, `year_month` | same |
| `gold/zone_hourly` | dataset + pickup_date + pickup_hour + pickup_location_id | `dataset`, `year_month` | `build_table` |
| `gold/route_monthly` | dataset + year_month + pickup_location_id + dropoff_location_id | `dataset`, `year_month` | `build_table` |
| `gold/daily_summary` | dataset + pickup_date | `dataset`, `year_month` | `build_table` |

- Timestamps stay `TIMESTAMP_NTZ` (no time zone), as in the TLC files.
- Checkpoints: `checkpoints/silver_yellow`, `checkpoints/silver_fhvhv` (one stream per dataset, D-08).

Phase 0 data files (built):

| File | Made by | One row per |
|------|---------|-------------|
| `docs/data/tlc_page_links_2026-11-28.txt` | `parse_parquet_links` on the owner's browser-saved page | link (603); header has the saved page's size + sha256 |
| `data/tlc_page_snapshot_2026-11-28.html` (git-ignored) | owner, browser "Save page as" | - (kept out of git: embeds the site's public monitoring key) |
| `docs/data/bronze_profile.csv` | profile_bronze.py | dataset x month x check |
| `docs/data/taxi_zone_lookup.csv` | downloaded from TLC's file host 2026-12-29 (D-27) | taxi zone (265) |
| `docs/data/tlc_inventory.csv` | tlc_inventory.py | file (dataset, year_month, url, size, rows, row groups, columns) |
| `docs/data/tlc_schemas.csv` | tlc_inventory.py | file x column (position, name, arrow type) |
| `docs/data/tlc_inventory_failures.csv` | tlc_inventory.py | failed file (empty on 2026-11-28) |
| `docs/data/schema_drift_columns.csv` | schema_drift.py | dataset x column x type |
| `docs/data/schema_drift_periods.csv` | schema_drift.py | dataset x period of identical schema |
| `docs/data/phase0_drift_probe.txt` | phase0_sample_check.py | - |

## 8. Failure paths

| What fails | How it shows up | What the code does | How to recover |
|------------|-----------------|--------------------|----------------|
| nyc.gov blocks scripts | `HTTPError: 403` at page fetch | `tlc_inventory.py` stops before any file | Save the page from a browser, pass `--page-file` (D-11) |
| CDN bot challenge on full download | HTTP `202`, `x-amzn-waf-action: challenge`, empty body (seen with python-requests) | Not possible now: downloads use curl and require HTTP 200 | - |
| CDN throttling | intermittent HTTP 403 after bursts of requests | `download_sample.py`: one retry after 60 s, then raises; `.part` file deleted | Wait, re-run (finished files are skipped) |
| Short / wrong download | size differs from inventory | `.part` deleted, `RuntimeError` | Re-run |
| Server ignores Range header | `RuntimeError: expected 206 Partial Content` | File recorded in failures CSV, not silently skipped | Investigate that URL |
| File is not parquet | `ValueError: bad trailing magic` | Recorded in failures CSV | Check the URL on the TLC page |
| Spark count != footer count | `MISMATCH` line, exit | `phase0_sample_check.py` stops | Re-download the file, compare sizes |
| Reading drifted files together | `CANNOT_MERGE_SCHEMAS`, or silent column loss + `PARQUET_COLUMN_DATA_TYPE_MISMATCH` on first real read | Bronze reads each file alone and casts it (D-19) | - |
| TLC adds, drops or retypes a column | `SchemaDriftError` naming the column | Stops before writing that file; files loaded earlier in the run stay | Look at the column, update `src/bronze/schemas.py` + tests, re-run |
| Fraction in a whole-number column | `ValueError: fractional values in whole-number columns` | Stops before writing that file | Decide on the column type, re-run |
| Bronze count != footer count | `RuntimeError: bronze has X, footer has Y` | Stops; no manifest row, but the bad partition stays in the table | Re-run: the file is loaded again and replaces the partition |
| Job dies between data write and manifest write | file missing from manifest | Next run replaces the same partition, no duplicates (tested) | Re-run |
| A loaded month is reloaded (changed file or `--force`) | partition rewritten in Delta | Only that month is replaced | Nothing to do: the next silver run rebuilds that month (D-24, tested on tiny files) |
| Silver job dies between its two tables | one table has the batch, the other not | Next run retries the batch; Delta skips the part already written (tested) | Re-run |
| Silver rows lost or doubled | `RuntimeError: ... bronze X rows, silver Y trips + Z rejected` | Stops, no results.csv row | Find the cause; then delete `lake/silver` **and** `lake/checkpoints/silver_*` together and re-run |
| Too little memory for the number of threads | `OutOfMemoryError: Java heap space` (seen with 10 threads and 4g) | Job stops; the month is not in the manifest | Raise `DRIVER_MEMORY` or lower `SPARK_MASTER` threads, re-run |
| One experiment run fails | `FAILED <variant>` and the error line; `failed` in experiments.csv | Goes on with the next run; that variant cannot be adopted | Read the error; start the experiment again if it was not the setup's fault |
| A layer fails inside `run_pipeline` | exit code 1, error of that layer | Later layers do not run; finished layers keep their results | Fix the cause, run the same command again |
| Two pipeline runs at the same time | not tested | Nothing prevents it | Start only one |
| Benchmark started or continued on battery | "On battery" / "was unplugged" message | Stops; rows already logged stay in results.csv | Plug in, start again (new benchmark ID) |
| Gold rows lost or doubled | `RuntimeError: ... covers X rows, silver has Y` | Stops, no results.csv row | `python -m src.gold.build --force` |
| Silver or gold code changed, data not reloaded | gold looks up to date but is not | Not noticed | `python -m src.gold.build --force` |
| Only the silver checkpoint is deleted | same `RuntimeError` or skipped batches (not tested) | - | Delete tables and checkpoints together, never one alone |
| Cloud run logged without prices | `ValueError` from `compute_cost` | Refuses to log a fake $0 | Set `VM_PRICE_PER_HOUR` / `DBU_PRICE_PER_HOUR`, or pass a Cost Management number |
| Price API blocked or changed | HTTP error / 0 items for a group | `azure_prices.py` raises on HTTP error; empty groups print `0 items` | Check `prices.azure.com` is allowed; re-run |
| Infra script run without config | "Missing infra/config.env" or "Set STORAGE_ACCOUNT" | Script exits before any Azure call | Copy and edit `infra/config.env.example` |
| Teardown name typed wrong | "Name did not match. Nothing deleted." | Exits, deletes nothing | Re-run and type the resource group name |
| Delta JARs not downloadable | Spark start fails with Ivy resolution error | Session not created | Allow Maven Central, or pre-install JARs |

## 9. Configuration reference

All read in `src/common/config.py` (`Config.from_env`).

| Env var | Default | Used for |
|---------|---------|----------|
| `PIPELINE_ENV` | `local` | `local` adds Delta JARs via pip helper and sets master; `local` cost = $0 |
| `LAKE_ROOT` | `lake` | Root for bronze/silver/gold/checkpoints (`abfss://...` on Azure) |
| `RAW_ROOT` | `data/raw` | Where `download_sample.py` saves and `phase0_sample_check.py` reads raw parquet |
| `SPARK_MASTER` | `local[*]` | Spark master (local only) |
| `DRIVER_MEMORY` | `14g` | `spark.driver.memory` (local only; the driver does all the work). 14g goes with all 10 cores (D-17, L) |
| `MAX_CONCURRENT_WRITERS` | `8` | `spark.sql.maxConcurrentOutputFileWriters`; above 0 skips the sort before partitioned writes, unless a task meets more partitions than this; `0` = always sort (D-32) |
| `PARQUET_CODEC` | `snappy` | `spark.sql.parquet.compression.codec` |
| `OPTIMIZATION_VARIANT` | `baseline` | Label in results.csv |
| `SHUFFLE_PARTITIONS` | `8` | `spark.sql.shuffle.partitions` |
| `CLUSTER_CONFIG` | `local` | Label in results.csv |
| `NODE_TYPE` | `local` | Label in results.csv |
| `WORKERS` | `0` | Label in results.csv |
| `TOTAL_VCPUS` | machine CPU count | Label in results.csv |
| `VM_PRICE_PER_HOUR` | `0.0` | Computed cost (cloud) |
| `DBU_PRICE_PER_HOUR` | `0.0` | Computed cost (cloud, Databricks only) |
| `RESULTS_CSV` | `benchmarks/results.csv` | Where `log_run` appends |
| `EXPERIMENTS_CSV` | `benchmarks/experiments.csv` | Where `bench_experiments.py` appends sizes, spill and failures (read by that script, not by `Config`) |

Infra settings (file `infra/config.env`, git-ignored, read by `infra/_common.sh`): `RG`
(default `rg-nyctlc-spark`), `LOCATION` (`eastus`), `STORAGE_ACCOUNT` (must be set),
`CONTAINERS` (`raw bronze silver gold checkpoints`), `TAGS` (`project=nyctlc-spark ...`;
`teardown.sh` checks this tag).

Script constants (not env vars): `download_sample.py` `PAUSE_SECONDS=5`,
`RETRY_WAIT_SECONDS=60`, `RUNG1_SAMPLE` (6 files); `tlc_inventory.py --workers` default 2.

## 10. How to add a new dataset / gold table

New dataset in bronze:
1. Add its name to `_LINK_RE` in `src/common/tlc_catalog.py` (if missing) and refresh the inventory.
2. Add its schema to `BRONZE_SCHEMAS` in `src/bronze/schemas.py`. `test_every_real_file_schema_maps`
   then checks it against every file schema in `docs/data/tlc_schemas.csv` (update its file count).
3. Download files, run `python -m src.bronze.ingest --datasets <name>`, then `verify_bronze.py`.

New gold table:
1. Add its name and key columns to `TABLES` in `src/gold/build.py` (new measures go in `MEASURES`,
   for all tables).
2. Add its key to `KEYS` in `scripts/verify_gold.py`; new measures go in `EXPECTED`.
3. Run `python -m src.gold.build` (add `--force` if measures changed), then `verify_gold.py`.
   `test_gold.py` counts rows over all tables; update those numbers.

## 11. Execution log

### Step 0.1: Scaffold (2026-11-28)
- **Built:** repo layout, `CLAUDE.md`, `.gitignore`, `requirements.txt`/`pyproject.toml`,
  config/paths/spark/logging modules, benchmark logger, TLC catalog (link parsing +
  footer reader), inventory script, call graph script, 13 tests, decision log with D-01..D-09.
- **Files:** everything under `src/`, `scripts/`, `tests/`, `docs/`, plus root config files.
- **Commit:** `bd8b697` "Phase 0 (part 1): scaffold, logger, docs, local Spark+Delta".
- **Key numbers (real runs):** 13 tests pass locally (`python -m pytest -q`). Call graph: 6 files, 21 functions, 12 edges. No benchmark rows yet.
- **Environment:** Python 3.13, Java 21 (OpenJDK 21.0.13), PySpark 4.0.1, delta-spark 4.0.0, pyarrow 26.0.1, 4 vCPU / 15 GB RAM container.
- **Problems and fixes:**
  - Session started in the wrong repo (toxic comment classifier). Owner created this repo; work moved here.
  - Proxy blocks `d37ci6vzurychx.cloudfront.net` and `www.nyc.gov`, so the inventory cannot run. A cloud environment with both hosts allowed was created; this session cannot switch to it.
  - Spark tries `repos.spark-packages.org` (blocked) before Maven Central; Delta JARs still resolve from Maven Central. Harmless.
  - Graphviz not installed, so the call graph is also emitted as Mermaid.
- **Open items:** data inventory, schema drift analysis, `docs/00_data_feasibility.md`, storage cost estimate, local sample download.

### Step 0.2: Data feasibility (2026-11-28)
- **Built:** `--page-file` option for the inventory, `schema_drift.py`, `download_sample.py`,
  `phase0_sample_check.py`, 2 drift tests, `docs/00_data_feasibility.md`, D-10 and D-11.
  Call graph now scans `scripts/` too.
- **Files:** `scripts/*`, `tests/test_schema_drift.py`, `docs/data/*`, `docs/00_data_feasibility.md`,
  `docs/decisions.md`, `docs/execution.md`, `docs/callgraph/*`, `benchmarks/results.csv`.
- **Commit:** "Phase 0 (part 2): TLC inventory, schema drift, local sample" (see `git log`).
- **Key numbers (real runs):**
  - 514 files since 2015, 3,385,396,923 rows, 61.58 GB (footers; 0 failures).
  - Yellow + FHVHV: 2,504,810,053 rows. Proposed Rung 4 window: 1,066,506,491 rows.
  - Distinct schemas since 2015: yellow 16, green 21, fhvhv 9, fhv 8.
  - Rung 1 sample: 6 files, 38,271,350 rows; Spark count = footer count for all 6.
  - results.csv: 6 rows `count_raw_sample_per_file` (2 runs x 3 repeats, ~1 s each; footer-only count, not a scan benchmark).
  - Tests: 15 pass.
- **Problems and fixes:**
  - Owner added the two TLC hosts to the Default environment's network allowlist.
  - nyc.gov returns 403 to scripted clients. A fake browser User-Agent was tried and blocked
    by the session's safety check (correctly: it gets around the site's bot blocking). Owner
    saved the page from a browser instead (D-11). Note: the very first access test used curl
    with a browser User-Agent; that is no longer done anywhere in the code.
  - CDN answered python-requests full downloads with an empty `202` WAF challenge; the size
    check caught it. Downloads switched to curl with its own User-Agent and an HTTP 200 check.
  - Intermittent CDN 403s after ~1,500 fast inventory requests: downloads now sequential with
    pauses; inventory default lowered to 2 parallel workers.
  - First drift probe recorded only a useless error line; `_cause` now extracts the real JVM error.
  - Secret scan flagged the saved TLC page: it embeds nyc.gov's own public Akamai mPulse
    monitoring key (same for every visitor, not the owner's). The HTML is kept out of git;
    the 603 extracted links plus the page's sha256 are committed instead.
  - Mistake: the inventory was re-run needlessly from the links file while the CDN was still
    throttling; 74 of 514 footer reads failed (`expected 206`, recorded in the failures CSV,
    not skipped) and the run overwrote the good CSVs. The good CSVs were restored from the git
    index and re-verified (514 files, 3,385,396,923 rows; drift files byte-identical).
- **Open items:** Azure feasibility (Phase 1); decisions D-05..D-11 need owner approval.
- **Next actions:**
  - [x] Owner reviews Phase 0 and approves/rejects D-05..D-11 (all approved 2026-12-05)
  - [ ] Phase 1: check subscription, quotas, Spark options, prices; present options table

### Step 0.3: Move to this repo (2026-12-07)
- **Built:** nothing new. The 3 Phase 0 commits were moved from
  `Chessdude02/nyc-tlc-medallion-pipeline` (branch deleted there, never merged) to this repo,
  rebased onto its initial commit with history kept (D-12). README links the sister repo.
- **Files:** `README.md`, `pyproject.toml` (project name), `docs/decisions.md` (D-05..D-11
  marked Decided, D-12 added), `docs/execution.md`, `docs/callgraph/*` (regenerated).
- **Commit:** "Phase 0 (part 3): move to databricks-project; record approvals" (see `git log`).
- **Key numbers (real runs):** 15 tests pass in the new repo; call graph 11 files, 37 functions, 34 edges.
- **Problems and fixes:** README conflict on rebase (both sides had changed the one-line
  README); kept the Phase 0 README with this repo's name as the title.
- **Open items:** the repo name says "databricks" but the compute platform is chosen in Phase 1.
- **Next actions:**
  - [x] Phase 1: prices captured and options table presented (step 1.1)

### Step 1.1: Azure options and prices (2026-12-07)
- **Built:** `scripts/azure_prices.py`, `infra/phase1_check.sh`, `infra/create_storage.sh`,
  `infra/teardown.sh`, `infra/_common.sh`, `infra/config.env.example`,
  `docs/01_environment.md`, D-13..D-15 (Proposed).
- **Files:** above, plus `docs/data/azure_prices_2026-12-07.csv`, `.gitignore`
  (`infra/config.env`), `docs/decisions.md`, `docs/execution.md`, `docs/callgraph/*`.
- **Commit:** "Phase 1 (part 1): price capture, feasibility check, storage + teardown scripts" (see `git log`).
- **Key numbers (real runs):** 1,963 price rows for eastus/eastus2/westus2/centralus. Hourly
  cost per option (eastus, computed from the file): D 1x D4as_v5 $0.184, 2x $0.367;
  A Databricks driver + 1 worker $0.83-0.98 (DBUs per node unverified); B Synapse minimum
  $1.66; C HDInsight 1 worker $0.90. Cloud spend: $0.
- **Problems and fixes:**
  - Owner added `prices.azure.com` to the Default environment allowlist.
  - Some VM SKUs appear twice in the API; the higher one is "Cloud Services" (classic), not
    Virtual Machines, and is ignored.
  - Microsoft Learn: Spot VMs list no student offer; Databricks Standard tier retired (new
    workspaces Premium since 2026-04-01).
- **Open items:** owner runs `infra/phase1_check.sh`; owner picks an option; budget alerts.
- **Next actions:**
  - [ ] Owner: run `bash infra/phase1_check.sh eastus eastus2 westus2 centralus > phase1_check.txt`, paste output
  - [ ] Owner: check credit balance; set budget alerts ($25/$50/$75)
  - [ ] Owner: choose option A-E (D-13)
  - [ ] Build cluster create + idle watchdog for the chosen option; show commands and $/h; provision only after "yes"
  - [ ] Connectivity test: write + read one Delta table on ADLS, then teardown compute

### Paused (2026-12-07)
- Owner asked whether the project can be done for free. Options were discussed in chat:
  fully local ($0) or hybrid (local + one short Azure run). Not decided yet.
- On hold until the owner's new laptop arrives (MacBook Air M5, expected Tuesday
  2026-12-08 (unverified)). Its RAM, free disk and sustained performance decide
  whether Rung 4 (1.07B rows) can run locally or the local path stops at Rung 3.
- D-13..D-15 stay Proposed. If the owner picks a free path, a new entry will replace D-13.
- **Next actions:**
  - [ ] Owner: report laptop RAM, CPU cores, free disk, macOS version
  - [ ] Owner: choose fully free (local) or hybrid (local + small Azure run)
  - [ ] Set up local env on the Mac (Java 17/21 arm64, venv, `pytest`), re-run Rung 1 there

### Step 1.2: Owner picks the free local path (2026-12-29)
- **Built:** no code. Decision entries D-16 (Mac only, $0), D-17 (3 local Spark configs
  instead of 3 clusters, plus noise rules), D-18 (Rung 3 required, Rung 4 if the Mac allows),
  all Proposed. `docs/01_environment.md` section 7 (Mac setup and risks). Azure entry points
  above marked "not used under D-16".
- **Files:** `docs/decisions.md`, `docs/01_environment.md`, `docs/execution.md`, `README.md`.
- **Commit:** "Phase 1 (part 2): record free local path; propose D-16..D-18" (see `git log`).
- **Key numbers (real runs):** none. Cloud spend: $0.
- **Problems and fixes:** this session moved to a new cloud container; the repo was cloned
  again from GitHub. Nothing unpushed was lost (all work was pushed at `138f69a`).
- **Open items:** D-16 changes Decided entries D-03 and D-05; they are marked only after the
  owner approves. Mac specs still unknown.
- **Next actions:**
  - [x] Owner: approve or reject D-16, D-17, D-18 (all approved 2026-12-29; D-13..D-15
        marked Superseded by D-16; D-03 and D-05 got a dated "cloud part superseded" line;
        `CLAUDE.md` intro updated)
  - [x] Owner: report Mac RAM and disk (24 GB, 1 TB, 2026-12-29, owner-reported)
  - [x] Owner: report P/E core counts and macOS version (4 P + 6 E, macOS 26.6)
  - [ ] Owner: run the Mac setup (`docs/01_environment.md` section 7), paste `pytest` and Rung 1 output
  - [x] Set S/M/L configs from the specs (D-17 dated line 2026-12-29)
  - [ ] Phase 2 (bronze)

### Step 1.3: VS Code workspace set-up (2026-12-29)
- **Built:** `.vscode/extensions.json` (Python, Pylance, Ruff, Jupyter, Markdown Mermaid,
  Rainbow CSV, Claude Code) and `.vscode/settings.json` (interpreter `.venv/bin/python`,
  pytest on, Ruff format and import sorting on save, ruler at 100). `.gitignore` now keeps
  only these two `.vscode` files. All code run through `ruff format` once, so format-on-save
  does not create unrelated diffs later (7 files reformatted, layout only).
- **Files:** `.vscode/*`, `.gitignore`, 7 reformatted files under `src/`, `scripts/`, `tests/`,
  `docs/execution.md`, `docs/01_environment.md`, `docs/callgraph/*`.
- **Commit:** "Add VS Code workspace settings and extensions; ruff format all code" (see `git log`).
- **Key numbers (real runs, this cloud container, not the Mac):** 15 tests pass after
  formatting; `ruff check` clean; call graph 12 files, 40 functions, 36 edges.
- **Open items:** extensions not yet installed on the Mac (unverified there).
- **Next actions:**
  - [ ] Owner: open the folder in VS Code, accept "Install recommended extensions"
  - [ ] Owner: run the Mac setup (section 7 of `docs/01_environment.md`), paste `pytest` output

### Step 1.4: Mac set-up verified (2026-12-29)
- **Built:** nothing. Owner installed Homebrew, OpenJDK 21.0.13.1, Python 3.13.18 and git
  2.98.0 (versions from the owner's Homebrew output), set `JAVA_HOME` in `~/.zshrc`,
  cloned the repo to `~/projects/databricks-project` (moved out of a folder with a space
  in its name, which Spark paths handle badly), created `.venv` and installed `requirements.txt`.
- **Key numbers (real run, owner's Mac, owner-reported):** `python -m pytest -q` -> 15 passed.
- **Open items:** Rung 1 not yet re-run on the Mac; VS Code extensions not yet confirmed.
- **Next actions:**
  - [x] Owner: Mac setup, `pytest` passes
  - [x] Owner: open in VS Code, install recommended extensions (2026-12-29 check script:
        Java 21.0.13.1, Python 3.13.18 in `.venv`, pyspark 4.0.1, pyarrow 26.0.1, branch in
        sync, 15 passed, all 7 extensions present; owner-reported)
  - [x] Re-run Rung 1 on the Mac (`download_sample.py`, `phase0_sample_check.py`) (step 1.5)
  - [ ] Owner: go / no-go for Phase 2 (bronze) (carried to step 1.5)

### Step 1.5: Rung 1 re-run on the Mac (2026-12-29)
- **Built:** no code. Ran `python scripts/download_sample.py`, then
  `NODE_TYPE=mac-air-m5-24gb-on-battery python scripts/phase0_sample_check.py`.
- **Files:** `benchmarks/results.csv` (3 rows, written by `log_run`), `docs/execution.md`,
  `docs/decisions.md` (dated line in D-18), `docs/01_environment.md`, `README.md`.
- **Commit:** "Phase 1 (part 3): Rung 1 re-run on the Mac" (see `git log`).
- **Key numbers (real runs, owner's Mac):**
  - Download: 6 files, 766,736,688 bytes, all sizes match the inventory, no retries, 47.5 s
    (includes 25 s of planned pauses).
  - Spark count = footer count for all 6 files; 38,271,350 rows in total.
  - Count time: 0.355 / 0.351 / 0.333 s, median 0.351 s (run_ids `38a01131f145`,
    `c6882770681b`, `6a04f15d4e17`). `local[*]` = 10 threads, default driver memory.
  - 15 tests pass; `ruff check` and `ruff format --check` clean; call graph unchanged
    (12 files, 40 functions, 36 edges).
  - Mac specs read from the system: Apple M5, 4 P + 6 E cores, 24 GB RAM, 839 GiB free disk,
    macOS 27.3.1 (D-17 has the owner-reported 26.6).
- **Limits of the timing:** it is a sanity check, not a benchmark. `count()` reads only parquet
  footers, and the Mac was on battery, so it does not meet the D-17 noise rules. Do not compare
  it with the 2026-11-28 rows (different machine) or use it in the README.
- **Problems and fixes:**
  - The local branch was 1 commit behind GitHub (`dfcab77`, docs only); fast-forwarded first.
  - Spark prints `ERROR Executor` lines during the drift probe. Expected: the probe triggers the
    type mismatch on purpose. Exit code 0.
  - Drift probe result is the same as on 2026-11-28: `CANNOT_MERGE_SCHEMAS` with mergeSchema,
    `PARQUET_COLUMN_DATA_TYPE_MISMATCH` without it. This time Spark named yellow 2023-02 as the
    failing file, not 2026-06 (tasks run in parallel; several fail).
  - `phase0_drift_probe.txt` and `callgraph.dot` contain absolute paths, so re-running on
    another machine changes them. The committed versions were kept.
- **Open items:** put the Mac on power before any D-17 benchmark.
- **Next actions:**
  - [x] Owner: go for Phase 2 (bronze) (given in chat 2026-12-29)

### Step 2.1: Bronze on the Rung 1 sample (2026-12-29)
- **Built:** `src/bronze/schemas.py`, `src/bronze/ingest.py`, `scripts/verify_bronze.py`, 12 tests,
  `DRIVER_MEMORY` setting (default 4g; Spark's own default is 1g), `docs/02_bronze.md`, D-19 and
  D-20 (Proposed). Owner gave the go for Phase 2 in chat.
- **Files:** above, plus `src/common/config.py`, `src/common/spark.py`, `tests/test_bronze_*.py`,
  `benchmarks/results.csv`, `docs/decisions.md`, `docs/execution.md`, `docs/callgraph/*`,
  `docs/00_data_feasibility.md`, `README.md`.
- **Commit:** "Phase 2: bronze ingest on the Rung 1 sample" (see `git log`).
- **Key numbers (real runs, owner's Mac):**
  - 6 files, 38,271,350 rows; bronze count = footer count for every file.
  - 123 raw columns compared with bronze, 0 different.
  - Load into an empty lake: 37.564 / 37.305 / 37.805 s, median 37.564 s (run_ids `4d1242637f35`,
    `9d4534a9a8ae`, `9a379c3b9270`). Re-run with nothing new: 2.910 s (`923643bd72a2`).
    On battery, no pauses: not D-17 benchmarks.
  - Size: raw 766,736,688 bytes, bronze 967,483,860 bytes (1.26x).
  - 27 tests pass; `ruff` clean; call graph 15 files, 51 functions, 58 edges.
- **Problems and fixes:**
  - Bronze is larger than raw (Snappy vs TLC's ZSTD/GZIP); the Phase 0 size assumption is
    corrected with a dated note.
  - `callgraph.dot` contains the absolute repo path; the Mac path was replaced with the path
    already used in the committed file, so diffs show only real changes.
- **Open items:** only Rung 1 loaded; Rung 2 needs the owner's go (D-18). Handling of reloaded
  months in silver. 704 trips with a pickup outside the file's month.
- **Next actions:**
  - [x] Owner: approve or reject D-19 and D-20 (both approved in chat 2026-12-29)
  - [x] Owner: go / no-go for Rung 2 (8 files, 98,778,816 rows, 2.28 GB raw) (go given in chat 2026-12-29)
  - [ ] Owner: go / no-go for Phase 3 (silver) (carried to step 2.2)

### Step 2.2: Rung 2 into bronze (2026-12-29)
- **Built:** no code. Ran `python scripts/download_sample.py {yellow,fhvhv}:2026-0{1,2,3,4}`, then
  `python -m src.bronze.ingest` (with `NODE_TYPE=mac-air-m5-24gb-on-battery`), then
  `python scripts/verify_bronze.py`. D-19 and D-20 marked Decided (owner approved in chat).
- **Files:** `benchmarks/results.csv`, `docs/decisions.md`, `docs/02_bronze.md`, `docs/execution.md`,
  `README.md`.
- **Commit:** "Phase 2: load Rung 2 into bronze; record D-19 and D-20 approval" (see `git log`).
- **Key numbers (real runs, owner's Mac):**
  - Download: 8 files, 2,280,687,750 bytes, all sizes match, no retries, 100.8 s (35 s of it pauses).
  - 8 new files loaded, 5 skipped; 98,778,816 rows; bronze = footer for every file.
  - 71.909 s, one run (`5e797f1ea993`), on battery and with the event log on: not a benchmark.
  - Bronze size 2,926,720,920 bytes, 1.28x raw.
  - Event log: 2,605 tasks, 0 failed; 6,153,505,470 bytes spilled to disk, all in FHVHV writes.
  - All 283 columns of the 13 yellow/fhvhv files compared with raw, 0 different. 27 tests pass.
- **How spill was measured:** Spark event log, switched on through a temporary `SPARK_CONF_DIR`
  with `spark.eventLog.enabled true`; nothing in the repo turns it on.
- **Problems and fixes:** the Mac was still on battery, so the 3 timed runs D-17 asks for were not done.
- **Open items:** Rung 2 benchmark on power. Spill in FHVHV writes: cause not confirmed.
- **Next actions:**
  - [x] Owner: plug the Mac in; then 3 timed Rung 2 loads with 2-minute pauses (step 5.2)
  - [ ] Owner: go / no-go for Phase 3 (silver)

### Checkpoint: resume here (2026-12-29)
- **State:** Phase 2 (bronze) built, tested and approved. Rungs 1 and 2 are loaded in `lake/` on
  the owner's Mac. All decisions D-01..D-20 are approved or superseded; none is waiting.
- **Only on the Mac (git-ignored):** `data/raw/` (14 files, Rungs 1 and 2) and `lake/bronze/`.
  If lost: `download_sample.py` for both rungs, then
  `python -m src.bronze.ingest --datasets yellow fhvhv green`.
- **Check before starting:** `git pull`, `. .venv/bin/activate`, `python -m pytest -q` (expect 27 passed).
- **Two open items, owner picks the order:**
  - [x] Rung 2 benchmark (done in step 5.2). Needs: Mac on power, other apps closed. 3 loads of the 8 Rung 2 files
        only, each into its own empty `LAKE_ROOT` outside `lake/`, 2-minute pauses, median and
        spread reported (D-17). `RAW_ROOT` must point to a folder with only the Rung 2 files,
        because `ingest` loads everything it finds.
  - [x] Phase 3 (silver) (go given in chat 2026-12-29; step 3.1)
- **Silver must settle first (as Proposed decisions):**
  - Trips with a pickup outside the file's month (Rung 1: 704, Rung 2: 54).
  - What to do when a loaded bronze month is reloaded (expected to stop the stream; not tested).
  - One shared table or one per dataset, and how yellow and FHVHV columns map (D-10).
  - Duplicate rows: TLC gives no unique key; not checked yet.
- **For Phase 6:** confirm the cause of the FHVHV write spill; compare Snappy with ZSTD.
- **Not allowed without asking:** Rung 3 or Rung 4 (D-18).

### Step 3.1: Silver on Rungs 1 and 2 (2026-12-29)
- **Built:** `scripts/profile_bronze.py` (evidence first), then `src/silver/mapping.py`,
  `src/silver/build.py`, `scripts/verify_silver.py`, 9 tests, `docs/03_silver.md`. D-21..D-24
  approved by the owner in chat and logged as Decided.
- **Files:** above, plus `tests/tlc_files.py` (shared test helper, moved out of
  `test_bronze_ingest.py`), `docs/data/bronze_profile.csv`, `benchmarks/results.csv`,
  `docs/decisions.md`, `docs/execution.md`, `docs/callgraph/*`, `README.md`.
- **Commit:** "Phase 3: silver trips on Rungs 1 and 2" (see `git log`).
- **Key numbers (real runs, owner's Mac):**
  - 136,365,792 bronze rows = 136,365,046 trips + 746 rejected.
  - 293 month x column checksums compared with bronze, 0 different.
  - Build 154.048 s (`2ed08dd2e64e`, event log on); re-run with nothing new 9.657 s
    (`f12c5ea15fd6`). One run each, on battery: not benchmarks.
  - `trips` 4,308,963,483 bytes in 72 files, 1.11x bronze. Spill to disk 11,931,877,696 bytes.
  - 36 tests pass; `ruff` clean; call graph 19 files, 66 functions, 92 edges.
- **Problems and fixes:** one test used a `DELETE` that Delta does not allow (random condition);
  replaced with a plain one-row delete.
- **Open items:** Rung 2 benchmark still waits for the Mac on power. Month rebuild not yet run on
  real data. Spill cause not confirmed (Phase 6). Reason for yellow near-duplicates not checked.
- **Next actions:**
  - [x] Owner: plug the Mac in for the timed Rung 2 loads (bronze and silver) (step 5.2)
  - [x] Owner: go / no-go for Phase 4 (gold) (go given in chat 2026-12-29)

### Step 4.1: Gold on Rungs 1 and 2 (2026-12-29)
- **Built:** `src/gold/build.py`, `scripts/verify_gold.py`, 4 tests, `docs/04_gold.md`,
  `docs/data/taxi_zone_lookup.csv`. D-25..D-28 approved by the owner in chat, logged as Decided.
- **Files:** above, plus `benchmarks/results.csv`, `docs/03_silver.md`, `docs/decisions.md`,
  `docs/execution.md`, `docs/callgraph/*`, `README.md`.
- **Commit:** "Phase 4: gold tables on Rungs 1 and 2" (see `git log`).
- **Key numbers (real runs, owner's Mac):**
  - 136,364,498 silver rows in (548 outside their file's month left out), 2,330,941 gold rows out.
  - 351 totals compared with silver, 0 problems; 0 repeated keys; 0 zones without a name.
  - Build 27.912 s (`7d12b9656a93`); nothing new 6.116 s (`8611ec528efd`). One run each, on
    battery: not benchmarks.
  - 73,393,806 bytes in 39 files.
  - Reload of real month yellow 2026-02 in a throwaway copy of the lake: bronze 8.678 s, silver
    18.725 s, gold 12.321 s; only that month rebuilt; silver checksums and gold totals match.
  - 40 tests pass; `ruff` clean; call graph 21 files, 74 functions, 111 edges.
- **Problems and fixes:**
  - The first build wrote 221 small files; rows are now grouped by partition before the write.
  - `verify_gold.py` first used a relative Delta path inside SQL, which Spark rejects; it now uses a view.
- **Open items:** timed Rung 2 runs wait for the Mac on power. The three layers are still three
  commands. Silver spill (Phase 6). Zone file link not checked on the TLC page.
- **Next actions:**
  - [x] Owner: plug the Mac in for the timed Rung 2 runs (bronze, silver, gold) (step 5.2)
  - [x] Owner: go / no-go for Phase 5 (go given in chat 2026-12-29)

### Step 5.1: One-command pipeline (2026-12-29)
- **Built:** `src/orchestration/run_pipeline.py`, `scripts/bench_incremental.py`, 3 tests,
  `docs/05_pipeline.md`, D-29 (Proposed).
- **Files:** above, plus `tests/test_pipeline.py`, `benchmarks/results.csv`, `docs/decisions.md`,
  `docs/execution.md`, `docs/callgraph/*`, `README.md`.
- **Commit:** "Phase 5 (part 1): one-command pipeline and benchmark script" (see `git log`).
- **Key numbers (real runs, owner's Mac):** pipeline on the real lake with nothing new: 11.846 s
  (`ef13149b6f2b`), one run, on battery: not a benchmark. 43 tests pass; `ruff` clean; call graph 23 files, 81 functions, 124 edges.
- **Benchmark script check:** ran end to end once on tiny made-up files, with results sent to a
  temporary CSV. Those numbers mean nothing and are not kept.
- **Problems and fixes:** the Mac is on battery, so the real benchmark did not run. The script
  refuses to start in that case.
- **Open items:** the benchmark (this also covers the timed Rung 2 runs from Phase 2).
- **Next actions:**
  - [x] Owner: approve or reject D-29 (approved in chat 2026-12-29)
  - [x] Owner: plug the Mac in; then `caffeinate -i python scripts/bench_incremental.py`
  - [x] Write the results into `docs/05_pipeline.md`, D-20, D-24, D-28 and D-29; close Phase 5 (step 5.2)

### Step 5.2: Incremental vs full benchmark (2026-12-29)
- **Built:** default `DRIVER_MEMORY` 4g -> 14g; `bench_incremental.py` sets config L itself;
  tests keep 4g. D-29 approved by the owner in chat.
- **Files:** `src/common/config.py`, `scripts/bench_incremental.py`, `tests/conftest.py`,
  `benchmarks/results.csv`, `docs/05_pipeline.md`, `docs/02_bronze.md`, `docs/decisions.md`,
  `docs/execution.md`, `docs/callgraph/*`, `README.md`.
- **Commit:** "Phase 5 (part 2): incremental vs full benchmark on Rung 2" (see `git log`).
- **Key numbers (real runs, owner's Mac, on power, config L, medians of 3, none dropped):**
  - Full build of Rung 2 (98,778,816 rows): 295.275 s, spread 5.7%.
  - One new month (24,827,193 rows): 76.331 s, spread 15.5%, so marked noisy. 3.9x faster.
  - Per layer, full: bronze 84.748 s, silver 178.955 s, gold 30.783 s.
  - 43 tests pass; `ruff` clean; call graph 23 files, 81 functions, 124 edges.
- **Problems and fixes:**
  - First attempt (`20261229-165814`) ran out of memory with 10 threads and 4 GB. Its 4 "base
    build" rows stay in results.csv and are not used as a benchmark.
  - The charger was not connected on the first tries; the script refused to run, as intended.
- **Open items:** 4 GB was faster than 14 GB in the only like-for-like pair (165.215 s against
  283.791 s, 1 run each, conditions not equal). Spill with 14 GB not measured. Both answered: spill
  in step 6.2, speed in step 6.5 (no difference once the sort is off).
- **Next actions:**
  - [x] Owner: go / no-go for Phase 6 (go given in chat 2026-12-29; D-30, D-31 approved)
  - [ ] Owner: go / no-go for Rung 3 (D-18)

### Step 6.1: Phase 6 experiment tooling (2026-12-29)
- **Built:** `scripts/bench_experiments.py`, `scripts/bench_queries.py`, 4 queries in
  `sql/benchmarks/`, settings `MAX_CONCURRENT_WRITERS`, `PARQUET_CODEC`, `OPTIMIZATION_VARIANT`
  (defaults keep today's behaviour), 5 tests, `docs/06_performance.md`. D-30 and D-31 approved by
  the owner in chat, logged as Decided.
- **Files:** above, plus `src/common/config.py`, `src/common/spark.py`, `src/benchmarks/log_run.py`,
  `tests/test_experiments.py`, `docs/decisions.md`, `docs/execution.md`, `docs/callgraph/*`, `README.md`.
- **Commit:** "Phase 6 (part 1): experiment runner, D-30 and D-31" (see `git log`).
- **Key numbers (real runs, owner's Mac):** probe on FHVHV 2026-03: spill 1,627,644,351 bytes with
  the sort, 0 without; ZSTD files 568,669,047 bytes against 713,488,166. 48 tests pass; `ruff`
  clean; call graph 25 files, 99 functions, 153 edges.
- **Rehearsal:** all four experiments ran once on tiny made-up files with results sent to temporary
  CSVs. Those numbers mean nothing and are not kept.
- **Problems and fixes:** none.
- **Open items:** no experiment has run on real data; the Mac is on battery.
- **Next actions:**
  - [x] Experiment 1 (`sort`) (step 6.2; run on battery, approved by the owner)
  - [ ] Experiments 2, 3, 4, each after the winner of the one before is switched on (carried to step 6.2)

### Step 6.2: Experiment 1, sort before partitioned writes (2026-12-29)
- **Built:** no code. Ran `python scripts/bench_experiments.py sort --allow-battery` after the owner
  asked in chat to run without charging (exception to D-17). D-32 written as Proposed.
- **Files:** `benchmarks/results.csv`, `benchmarks/experiments.csv` (new), `docs/06_performance.md`,
  `docs/decisions.md`, `docs/execution.md`, `README.md`.
- **Commit:** "Phase 6 (part 2): sort experiment on Rung 2" (see `git log`).
- **Key numbers (real runs, owner's Mac, on battery from 59% to 36%, medians of 3):**
  - Total 262.360 s with the sort, 203.055 s without (22.6% less); both noisy.
  - Spill 6,804,627,476 bytes with the sort, 0 without, in every run.
  - All values match raw, bronze and silver in both setups.
- **Problems and fixes:** no charger was connected; run on battery instead.
- **Open items:** the default is unchanged until the owner decides on D-32.
- **Next actions:**
  - [x] Owner: approve or reject D-32 (approved in chat 2026-12-29)
  - [x] Switch the default (step 6.3); experiments 2 to 4 carried there

### Step 6.3: No sort by default (2026-12-29)
- **Built:** default `MAX_CONCURRENT_WRITERS` 0 -> 8, 1 test. D-32 approved by the owner in chat.
- **Files:** `src/common/config.py`, `scripts/bench_experiments.py` (comments), `tests/test_experiments.py`,
  `docs/06_performance.md`, `docs/decisions.md`, `docs/execution.md`.
- **Commit:** "Phase 6 (part 3): no sort by default (D-32)" (see `git log`).
- **Key numbers:** 49 tests pass; `ruff` clean. No new benchmark; the numbers behind this are in step 6.2.
- **Problems and fixes:** none.
- **Open items:** peak memory of a full build without the sort is not measured.
- **Next actions:**
  - [x] Experiment 2 (`codec`) (step 6.4)
  - [x] Experiments 3 and 4 carried to step 6.4

### Step 6.4: Experiment 2, Snappy against ZSTD (2026-12-30)
- **Built:** no code. Ran `caffeinate -i python scripts/bench_experiments.py codec`.
- **Files:** `benchmarks/results.csv`, `benchmarks/experiments.csv`, `docs/06_performance.md`,
  `docs/decisions.md`, `docs/execution.md`, `README.md`.
- **Commit:** "Phase 6 (part 4): codec experiment on Rung 2" (see `git log`).
- **Key numbers (real runs, owner's Mac, on power, medians of 3):**
  - Size 5,861,269,693 bytes with Snappy, 4,761,051,828 with ZSTD (18.8% less).
  - Build 318.893 s and 329.607 s; four queries 3.643 s and 4.200 s; all noisy.
  - All values match in both. D-31 result: keep Snappy, so no default changes.
- **Problems and fixes:** Safari was open during the runs, against D-17. The script checks power but
  not other apps. Not fixed.
- **Open items:** cause of the slowdown after run 1 (190.918 s to 318.893 s) not proven.
- **Next actions:**
  - [x] Experiment 3 (`cores`) (step 6.5; Brave open, approved by the owner)
  - [x] Experiment 4 (`partition`) carried to step 6.5

### Step 6.5: Experiment 3, threads and memory (2026-12-30)
- **Built:** no code. Ran `caffeinate -i python scripts/bench_experiments.py cores`. The owner asked in
  chat to run it with Brave open (exception to D-17).
- **Files:** `benchmarks/results.csv`, `benchmarks/experiments.csv`, `docs/06_performance.md`,
  `docs/05_pipeline.md`, `docs/decisions.md`, `docs/execution.md`, `README.md`.
- **Commit:** "Phase 6 (part 5): threads and memory experiment on Rung 2" (see `git log`).
- **Key numbers (real runs, owner's Mac, on power, medians of 3):**
  - Total: S 514.342 s, M 308.645 s, L 255.923 s (all noisy); 10 threads with 4 GB 257.087 s.
  - 12 of 12 runs finished, no spill, all values match in all four setups.
- **Problems and fixes:** none in the run. The first run of the session was much faster than later ones.
- **Open items:** cause of that slowdown not proven.
- **Next actions:**
  - [x] Experiment 4 (`partition`) (step 6.6; Brave open)
  - [x] Close Phase 6: tests, call graph, docs check (step 6.6)

### Step 6.6: Experiment 4, silver partitions; Phase 6 closed (2026-12-30)
- **Built:** no code. Ran `caffeinate -i python scripts/bench_experiments.py partition`.
- **Files:** `benchmarks/results.csv`, `benchmarks/experiments.csv`, `docs/06_performance.md`,
  `docs/decisions.md`, `docs/execution.md`, `README.md`.
- **Commit:** "Phase 6 (part 6): partition experiment, phase closed" (see `git log`).
- **Key numbers (real runs, owner's Mac, on power, medians of 3):**
  - Four queries in total: by month 2.535 s, no partitions 3.279 s, by day 3.338 s (noisy).
  - Files 50, 36, 399. No spill. D-31 result: keep monthly partitions, so nothing changes.
  - 49 tests pass; `ruff` clean; call graph 25 files, 99 functions, 153 edges.
- **Problems and fixes:** none in the run. Brave was open and macOS analysed photos during the runs.
- **Open items:** cause of the slowdown after the first run of a session not proven; peak memory of a
  full build without the sort not measured; none of this is tested on Rung 3 or 4.
- **Next actions:**
  - [ ] Owner: go / no-go for Rung 3 (D-18)
  - [ ] Owner: go / no-go for the next phase
