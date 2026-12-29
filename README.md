# databricks-project

Incremental Medallion (bronze / silver / gold) pipeline on open-source Delta Lake and
Spark, built on real NYC TLC trip records. Runs on one laptop (MacBook Air M5), not on a
cloud cluster (D-16, proposed): there is no multi-node run and no cloud cost in this repo.

- **Decision log:** [docs/decisions.md](docs/decisions.md)
- **How the code runs:** [docs/execution.md](docs/execution.md)
- **Sister project:** [nyc-tlc-medallion-pipeline](https://github.com/Chessdude02/nyc-tlc-medallion-pipeline):
  the same TLC data on Databricks Free Edition with an ML forecasting model. This repo is the
  raw Spark performance project (D-12).

**Status:** Phase 0 done. Phase 1: owner chose the free local path; waiting for approval of D-16..D-18 and the Mac set-up. 3,385,396,923 rows of official TLC data confirmed available (see [docs/00_data_feasibility.md](docs/00_data_feasibility.md)). No pipeline results yet. Every
number that appears here later will come from `benchmarks/results.csv`.

## Run locally
```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m pytest -q
```
