# databricks-project

Incremental Medallion (bronze / silver / gold) pipeline on open-source Delta Lake and
Spark, built on real NYC TLC trip records. Runs on one laptop (MacBook Air M5), not on a
cloud cluster (D-16): there is no multi-node run and no cloud cost in this repo.

- **Decision log:** [docs/decisions.md](docs/decisions.md)
- **How the code runs:** [docs/execution.md](docs/execution.md)
- **Sister project:** [nyc-tlc-medallion-pipeline](https://github.com/Chessdude02/nyc-tlc-medallion-pipeline):
  the same TLC data on Databricks Free Edition with an ML forecasting model. This repo is the
  raw Spark performance project (D-12).

**Status:** Phase 0 done. Phase 1: free local path chosen and approved (D-16..D-18); Mac set up and the 38,271,350-row sample checked there. Phase 2: bronze built and checked on that sample and on Rung 2 (98,778,816 rows) (see [docs/02_bronze.md](docs/02_bronze.md)); Phase 3: silver built on the same data, 136,365,046 trips (see [docs/03_silver.md](docs/03_silver.md)); Phase 4: three gold tables from it (see [docs/04_gold.md](docs/04_gold.md)). Phase 5: one command runs all three layers; on 98,778,816 rows, adding one month took 76 s against 295 s for a full build (medians of 3; the 76 s has a 15.5% spread; see [docs/05_pipeline.md](docs/05_pipeline.md)). Phase 6: 4 performance experiments done; the sort before partitioned writes is now off, Snappy and monthly partitions stay (see [docs/06_performance.md](docs/06_performance.md)). 3,385,396,923 rows of official TLC data confirmed available (see [docs/00_data_feasibility.md](docs/00_data_feasibility.md)). Every
benchmark time here comes from `benchmarks/results.csv`.

## Run locally
```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m pytest -q
python scripts/download_sample.py yellow:2026-04 fhvhv:2026-04   # one month of both datasets
python -m src.orchestration.run_pipeline                        # bronze, silver, gold
```
