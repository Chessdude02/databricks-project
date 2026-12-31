# Decision log

Rules: see `CLAUDE.md`. `Decided` = approved by the owner in chat. `Proposed` = waiting
for approval. Old entries are never deleted; replaced ones are marked `Superseded by D-xx`.

| ID | date | status | decision | related decisions |
|----|------|--------|----------|-------------------|
| D-01 | 2026-11-28 | Decided | Use real NYC TLC trip data, not simulated data | D-02 |
| D-02 | 2026-11-28 | Decided | Medallion architecture on Delta Lake with Spark SQL | D-01, D-06 |
| D-03 | 2026-11-28 | Decided (cloud part superseded by D-16) | Azure for Students ($100 credit, no card) as the cloud | D-04, D-05 |
| D-04 | 2026-11-28 | Decided | $100 credit is a hard wall; plan for at most $60 | D-03, D-05 |
| D-05 | 2026-11-28 | Decided (cloud part superseded by D-16) | Develop/test locally, then scale on cloud with a scale ladder | D-03, D-04 |
| D-06 | 2026-11-28 | Decided | Open-source Delta Lake + Spark, portable across Azure services | D-02, D-09 |
| D-07 | 2026-11-28 | Decided | Partition by `year_month`, not by day | D-02 |
| D-08 | 2026-11-28 | Decided (gold excepted by D-28) | Structured Streaming with `trigger(availableNow=True)` for incremental runs | D-02 |
| D-09 | 2026-11-28 | Decided | Pin Spark 4.0.1 + Delta 4.0.0 for local development | D-06 |
| D-10 | 2026-11-28 | Decided | Scope = Yellow + FHVHV; nested scale ladder ending at 2026-09 (Rung 4 = 1.07B rows) | D-01, D-04, D-05 |
| D-11 | 2026-11-28 | Decided | File list from a browser-saved TLC page snapshot; polite, sequential curl downloads | D-01 |
| D-12 | 2026-12-07 | Decided | This project lives in its own repo (`databricks-project`), separate from the Databricks ML repo | D-03 |
| D-13 | 2026-12-07 | Superseded by D-16 | Compute: self-managed Spark + Delta on Azure VMs (DASv5), created per session and deleted after | D-03, D-04, D-06, D-12 |
| D-14 | 2026-12-07 | Superseded by D-16 | Region: eastus unless the quota check says otherwise; everything in one region and one resource group | D-13 |
| D-15 | 2026-12-07 | Superseded by D-16 | Cost accounting: `computed` from the captured list-price file per run; reconcile with the credit balance after each session | D-04, D-13 |
| D-16 | 2026-12-29 | Decided | Compute: owner's MacBook Air M5 only, $0 cloud spend. Replaces D-13, D-14, D-15 and the cloud parts of D-03 and D-05 | D-03, D-04, D-05, D-13, D-14, D-15 |
| D-17 | 2026-12-29 | Decided | "3 cluster configs" benchmark becomes 3 local Spark configs on one machine; README says plainly there is no multi-node cluster | D-16, D-18 |
| D-18 | 2026-12-29 | Decided | Local scale target: Rung 3 (515M rows) required; Rung 4 (1.07B rows) only if the Mac's RAM and free disk allow; ask before each rung | D-10, D-16 |
| D-19 | 2026-12-29 | Decided | Bronze: one fixed schema per dataset, each file mapped from its own footer; unknown drift stops the load | D-02, D-06, D-10 |
| D-20 | 2026-12-29 | Decided | Bronze loads: batch per file, manifest table, one month replaced at a time | D-06, D-07, D-08 |
| D-21 | 2026-12-29 | Decided | Silver: one shared `trips` table, partitioned by dataset and `year_month` | D-07, D-10 |
| D-22 | 2026-12-29 | Decided | Silver: impossible rows go to `rejected_trips` with a reason; unusual rows stay, flagged | D-02, D-21 |
| D-23 | 2026-12-29 | Decided | Silver does not remove duplicates | D-21, D-22 |
| D-24 | 2026-12-29 | Decided | Stream new months into silver; find reloaded months by load time and rebuild only those | D-08, D-20 |
| D-25 | 2026-12-29 | Decided | Gold: `zone_hourly`, `route_monthly`, `daily_summary`, storing counts and sums only | D-02, D-21 |
| D-26 | 2026-12-29 | Decided | Gold: money nets all rows; trips, miles and time skip negative-fare rows | D-22, D-23 |
| D-27 | 2026-12-29 | Decided | Gold: leave out trips outside the file's month; label fares and tips plainly; add TLC zone names | D-01, D-22 |
| D-28 | 2026-12-29 | Decided | Gold recalculates changed months in batch (exception to D-08) | D-08, D-24 |
| D-29 | 2026-12-29 | Decided | Pipeline runs as one plain Python command, no orchestration tool | D-16, D-20, D-24, D-28 |
| D-30 | 2026-12-29 | Decided | Phase 6 plan: sort, codec, cores and memory, partitioning, in that order, on Rung 2 | D-07, D-17, D-18 |
| D-31 | 2026-12-29 | Decided | Rule for adopting a performance change: 10% better, clear of noise, nothing else 10% worse | D-17, D-30 |
| D-32 | 2026-12-29 | Decided | Switch off the sort before partitioned writes (`MAX_CONCURRENT_WRITERS` = 8) | D-07, D-30, D-31 |

---

## D-01: Real NYC TLC data, not simulated
- **Date / status:** 2026-11-28 / Decided
- **Context:** A portfolio project is only credible if it handles real-world mess (schema
  drift, bad rows, volume).
- **Options considered:**
  - Simulated data (e.g. generated with a faker library): rejected, no real data-quality problems to solve and easy to dismiss in interviews.
  - Other public datasets (e.g. GitHub Archive, Wikipedia dumps): rejected, the owner chose TLC; it has well-known scale and drift.
- **Decision:** Use official TLC parquet files only.
- **Factors:** Real schema drift across years; volume well above 500M rows (to be confirmed in Phase 0); public and free to download.
- **Trade-offs accepted:** Download time and storage cost; we depend on TLC's hosting.
- **Expected effect:** Realistic bronze/silver problems with honest numbers.
- **Actual measured effect:** not measured yet.
  - 2026-11-28 (evidence filled in): 514 official files since 2015 hold 3,385,396,923 rows (footer counts); real schema drift confirmed (4 kinds of type drift, a case-only rename, 2 new columns).
- **Evidence:** not measured yet (Phase 0 inventory, `docs/00_data_feasibility.md`).
  - 2026-11-28: `docs/data/tlc_inventory.csv`, `docs/data/schema_drift_columns.csv`, `docs/data/phase0_drift_probe.txt`.
- **Related decisions:** D-02.

## D-02: Medallion architecture on Delta Lake with Spark SQL
- **Date / status:** 2026-11-28 / Decided
- **Context:** Need a layered design that supports incremental loads, data quality and replay.
- **Options considered:**
  - Plain parquet folders + Spark: rejected, no ACID, no MERGE, no time travel.
  - Apache Iceberg / Hudi: rejected, the owner chose Delta; Delta has the simplest local setup through `delta-spark` on pip.
- **Decision:** Bronze (raw), silver (clean), gold (aggregates) as Delta tables.
- **Factors:** ACID, schema enforcement, MERGE, time travel, OPTIMIZE/ZORDER in open source.
- **Trade-offs accepted:** Delta JAR version must match the Spark version (see D-09).
- **Expected effect:** Re-runnable, auditable pipeline.
- **Actual measured effect:** not measured yet.
- **Evidence:** `tests/test_smoke_delta.py` (Delta write, read, time travel, history and schema enforcement work locally).
- **Related decisions:** D-01, D-06.

## D-03: Azure for Students as the cloud
- **Date / status:** 2026-11-28 / Decided
- **Context:** Need real cluster compute for 500M+ rows without paying out of pocket.
- **Options considered:**
  - Databricks on paid Azure/GCP: rejected, costs money the owner will not spend.
  - GCP free trial: rejected, not viable for the owner.
  - Fully local: rejected, cannot show 500M+ rows at real cluster scale.
- **Decision:** Azure for Students subscription ($100 credit, no card).
- **Factors:** No card needed; credit covers a short, planned cloud phase.
- **Trade-offs accepted:** Low vCPU quotas and restricted services (unverified until Phase 1 checks `az vm list-usage`).
- **Expected effect:** Enough compute for at least Rung 2-3 of the scale ladder.
- **Actual measured effect:** not measured yet.
- **Evidence:** not measured yet (Phase 1 feasibility gate).
- **Related decisions:** D-04, D-05, D-16.
  - 2026-12-29: cloud part superseded by D-16 (owner chose the free local path; no Azure use).

## D-04: Hard budget, plan for at most $60
- **Date / status:** 2026-11-28 / Decided
- **Context:** Credit is the scarce resource; no overdraft protection from the owner.
- **Options considered:**
  - Plan to use the full $100: rejected, leaves no margin for Cost Management lag or mistakes.
  - Plan for under $20: rejected, likely too little to reach 500M rows on a cluster.
- **Decision:** Plan at most $60; stop and ask at $40 cumulative spend.
- **Factors:** Cost Management lags by hours, so real spend can overshoot what we see.
- **Trade-offs accepted:** May have to stop at Rung 3 instead of 1B+ rows.
- **Expected effect:** Never exceed the credit.
- **Actual measured effect:** not measured yet.
- **Evidence:** not measured yet (cost report in Phase 8).
- **Related decisions:** D-03, D-05.

## D-05: Develop locally, then scale on cloud with a scale ladder
- **Date / status:** 2026-11-28 / Decided (owner approved in chat 2026-12-05)
- **Context:** Every cloud hour costs credit; debugging on the cloud wastes it.
- **Options considered:**
  - Develop directly on the cloud cluster: rejected, burns credit on debugging.
  - One big cloud run at full size: rejected, a single failure costs the most money, and there is no data on how cost grows with size.
- **Decision:** Build and test on ~10M-40M rows locally (Rung 1), then run on cloud at ~100M (Rung 2), ~500M (Rung 3), full (Rung 4, if budget allows), asking before each rung.
- **Factors:** Zero-cost local loop; each rung predicts the cost of the next.
- **Trade-offs accepted:** Local machine differs from the cluster; some problems only show at scale.
- **Expected effect:** Most bugs found at $0; cloud spend goes to measured runs.
- **Actual measured effect:** not measured yet.
- **Evidence:** not measured yet.
- **Related decisions:** D-03, D-04, D-16.
  - 2026-12-29: cloud part superseded by D-16 (owner chose the free local path; no Azure use).

## D-06: Open-source Delta Lake and Spark, portable across Azure services
- **Date / status:** 2026-11-28 / Decided (owner approved in chat 2026-12-05)
- **Context:** The Azure compute option is not chosen yet (Phase 1). Code must not lock into one service.
- **Options considered:**
  - Databricks-only features (Auto Loader, Unity Catalog, Photon): rejected, may be unavailable on a student subscription and not reproducible locally.
  - Service-specific SDKs in pipeline code: rejected, ties the code to one platform.
- **Decision:** Only open-source Spark + `delta-spark` APIs in `src/`. Platform-specific bits live in `infra/` and config.
- **Factors:** Same code runs in local tests and on the cloud.
- **Trade-offs accepted:** We give up Auto Loader and must build our own file manifest for incremental ingest.
- **Expected effect:** Phase 1 platform choice does not force a rewrite.
- **Actual measured effect:** not measured yet.
- **Evidence:** not measured yet.
- **Related decisions:** D-02, D-09.

## D-07: Partition by `year_month`, not by day
- **Date / status:** 2026-11-28 / Decided (owner approved in chat 2026-12-05)
- **Context:** Partitioning affects file counts and query speed. Partitioning by day across ~10 years gives ~3,650+ partitions per table, each split again into files: the small-files problem.
- **Options considered:**
  - Partition by `pickup_date` (day): rejected for now, too many small files at this volume (to be measured in Phase 6).
  - No partitioning: rejected for now, every query scans everything and incremental `replaceWhere` has no boundary to work on.
- **Decision:** Partition bronze/silver by `year_month` (matches the monthly TLC files).
- **Factors:** One TLC file = one month, so a new file maps to one partition; ~120 partitions in total.
- **Trade-offs accepted:** Day-level filters scan a whole month (mitigated later with ZORDER/clustering).
- **Expected effect:** Fewer, larger files; simple incremental boundaries.
- **Actual measured effect:** 2026-12-30, silver on Rung 2, medians of 3, four queries in total: by month 2.535 s, no partitions 3.279 s, by day 3.338 s. Files: 50, 36, 399. Monthly stays (benchmark `20261230-183515`, `docs/06_performance.md`).
- **Evidence:** not measured yet.
- **Related decisions:** D-02.

## D-08: Structured Streaming with `trigger(availableNow=True)`
- **Date / status:** 2026-11-28 / Decided (owner approved in chat 2026-12-05)
- **Context:** Each run must process only new data.
- **Options considered:**
  - Batch jobs with hand-written "last processed" bookkeeping: rejected, more custom code that is easy to get wrong.
  - Always-on streaming: rejected, keeps compute running and burns credit.
- **Decision:** Streaming reads from Delta with checkpoints, run as `availableNow` (process what is new, then stop).
- **Factors:** Checkpoints track progress for us; the job stops by itself, so no idle compute.
- **Trade-offs accepted:** Streaming semantics (watermarks, foreachBatch) are harder to explain and test than batch.
- **Expected effect:** Incremental run cost scales with new data, not total data.
- **Actual measured effect:** not measured yet (Phase 5 incremental vs full benchmark).
  - 2026-12-29: one new month (25.1% of the rows) took 25.9% of the full build time over all three layers; 295.275 s full, 76.331 s for one new month (medians of 3, on power; the second is noisy, 15.5% spread). Benchmark `20261229-170832` in results.csv.
- **Evidence:** not measured yet.
- **Related decisions:** D-02.
  - 2026-12-29: silver to gold does not stream (D-28). Bronze to silver still does.

## D-09: Pin Spark 4.0.1 + Delta 4.0.0 for local development
- **Date / status:** 2026-11-28 / Decided (owner approved in chat 2026-12-05)
- **Context:** Delta JARs must match the Spark version. The dev container runs Python 3.13 and Java 21.
- **Options considered:**
  - Spark 3.5.x + Delta 3.x: not chosen for now. Many managed Spark services ran 3.x (unverified for what the student subscription offers). But Python 3.13 support on PySpark 3.5 is doubtful (unverified), so local dev would need an older Python.
  - Spark 4.0.1 + Delta 4.0.0: chosen, installs and runs on this container's Python 3.13 + Java 21.
- **Decision:** Pin `pyspark==4.0.1`, `delta-spark==4.0.0` in `requirements.txt`.
- **Factors:** Works locally today (smoke test passes); newest open-source Delta features.
- **Trade-offs accepted:** **Risk:** if the Phase 1 cloud option only offers Spark 3.x, this must be superseded and re-tested on 3.5 + Delta 3.x. The code uses only stable DataFrame/Delta APIs to keep that cheap.
- **Expected effect:** Stable local dev; version may change after Phase 1.
- **Actual measured effect:** Local Spark 4.0.1 + Delta 4.0.0 session starts and passes Delta tests (2026-11-28).
- **Evidence:** `tests/test_smoke_delta.py`, `requirements.txt`.
- **Related decisions:** D-06.

## D-10: Scope = Yellow + FHVHV, nested scale ladder ending at 2026-09
- **Date / status:** 2026-11-28 / Decided (owner approved in chat 2026-12-05)
- **Context:** Phase 0 measured 3.39B rows across 4 datasets. The scale run needs a fixed, comparable set of data per rung, inside the budget (D-04).
- **Options considered:**
  - All 4 datasets: not chosen. FHV has only 7 columns (no fare, distance or tip), so it cannot feed fare/tip gold tables; Green is 2% of rows but adds 21 schema variants.
  - Yellow only: not chosen. 835M rows in total, and only 161.8M in 2023-01..2026-09, so reaching 1B would need data back to 2015 with the most drift.
  - Non-nested rungs (different months per rung): not chosen. Rung results would not be comparable, and later rungs could not reuse earlier loads.
- **Decision:** Yellow + FHVHV. Rung 1 = 6-file local drift sample (38.3M rows). Rung 2 = 2026-01..2026-04 (98.8M). Rung 3 = 2025-01..2026-09 (515.1M). Rung 4 = 2023-01..2026-09 (1,066.5M). Past Rung 4 (up to 2.50B rows) only if Rung 3 cost data shows it fits.
- **Factors:** Both datasets have fares, so gold tables work for both; nested windows ending at the newest month mean each rung is an incremental load on top of the last one.
- **Trade-offs accepted:** 84-85% of Rung 2-4 rows are FHVHV, so "1B rows" is mostly app-based trips (must be stated in the README). Yellow and FHVHV schemas differ, so silver needs a mapping (Phase 3). Rung 1 is not inside Rung 2's window (it is picked for drift coverage, not volume).
- **Expected effect:** 500M+ (Rung 3) and 1B+ (Rung 4) are reachable on data; whether they are affordable is decided in Phase 1/6.
- **Actual measured effect:** not measured yet (row counts per rung are from footers; processing not run).
- **Evidence:** `docs/00_data_feasibility.md` section 2; `docs/data/tlc_inventory.csv`.
- **Related decisions:** D-01, D-04, D-05.

## D-11: File list from a browser-saved TLC page; polite, sequential curl downloads
- **Date / status:** 2026-11-28 / Decided (owner approved in chat 2026-12-05)
- **Context:** nyc.gov returns 403 to scripted clients. The TLC file CDN answers Python `requests` full downloads with an empty `202` bot challenge, and started returning intermittent 403s after about 1,500 fast requests. Footer range requests with `requests` did work.
- **Options considered:**
  - Pretend to be a browser (fake User-Agent): rejected. It deliberately gets around the site's bot blocking.
  - Guess URLs from the pattern and probe the CDN: not chosen. It proves a file exists, not that TLC lists it.
  - Third-party mirrors of the data: rejected. They break D-01 (official files only).
- **Decision:** The owner saves the TLC page from a browser and the inventory reads links from it. The extracted links plus the page's sha256 are committed (`docs/data/tlc_page_links_2026-11-28.txt`); the HTML is not, because it embeds the site's public monitoring key. Footers are read with 2 range requests per file. Full downloads use curl with its own honest User-Agent, one file at a time, a 5 s pause between files, one retry after 60 s, and a byte-size check against the inventory.
- **Factors:** Official source, a dated record of what TLC listed, and no attempt to get around bot protection.
- **Trade-offs accepted:** The page snapshot must be refreshed by hand to pick up new months. Downloads are slower. The CDN may still throttle bulk downloads from Azure (to be tested at Rung 2).
- **Expected effect:** Repeatable, honest data access at Rung 1-2 sizes.
- **Actual measured effect:** 514 footers read with 0 failures in 15.6 s (8 parallel workers, before the throttling was seen). 6 sample files (766.8 MB) downloaded in 56 s, sizes matching the inventory exactly (2026-11-28; timings from the terminal, not results.csv).
- **Evidence:** `scripts/tlc_inventory.py`, `scripts/download_sample.py`, `docs/data/tlc_inventory_failures.csv` (empty).
- **Related decisions:** D-01.

## D-12: This project lives in its own repo, separate from the Databricks ML project
- **Date / status:** 2026-12-07 / Decided (owner chose this repo in chat 2026-12-07)
- **Context:** Phase 0 was first committed to `Chessdude02/nyc-tlc-medallion-pipeline`. Other sessions then built a different project there (Databricks Free Edition, ML forecasting), and that repo's own D-10 (Decided 2026-11-28) says the Azure Spark/Delta project belongs in a separate repo with READMEs linking each other. The Phase 0 branch there was deleted and never merged.
- **Options considered:**
  - Keep building in `nyc-tlc-medallion-pipeline`: rejected, conflicts with that repo's D-10 and mixes two projects.
  - Drop this project: not chosen by the owner.
- **Decision:** Move the 3 Phase 0 commits (history kept, rebased) to `Chessdude02/databricks-project` and continue here. The README links to the other repo.
- **Factors:** One clear story per repo; nothing from Phase 0 is lost.
- **Trade-offs accepted:** The repo name says "databricks" although the compute platform is not chosen yet (Phase 1); a rename may be needed later. Decision IDs here are independent of the other repo's IDs (both have a D-10 meaning different things).
- **Expected effect:** Each repo reads on its own.
- **Actual measured effect:** 3 commits moved; 15 tests pass in the new repo (2026-12-07).
- **Evidence:** git history of this repo; `docs/execution.md` step 0.3.
- **Related decisions:** D-03.

## D-13: Compute = self-managed Spark + Delta on Azure VMs, created per session
- **Date / status:** 2026-12-07 / Superseded by D-16 (2026-12-29)
- **Context:** Phase 1 gate. Must fit an unknown student vCPU quota and a $40 stop line. Prices captured 2026-12-07 (`docs/data/azure_prices_2026-12-07.csv`, eastus list).
- **Options considered:**
  - A. Azure Databricks Premium jobs compute ($0.83-0.98/h for driver + 1 worker, DBUs per node unverified): not chosen, 2.3-2.7x the cost per core, may be blocked on student subscriptions (unverified), and the sister repo already covers Databricks.
  - B. Synapse serverless Spark ($1.66/h minimum, 12 vCores): not chosen, most expensive and may exceed a student quota.
  - C. HDInsight Spark ($0.90/h with 1 worker): not chosen, cannot pause, 2 head nodes do no Spark work.
  - E. Local only: not chosen, cannot show cluster scale or real cloud cost.
- **Decision:** Spark standalone + open-source Delta on DASv5 VMs (D4as_v5 / D8as_v5), $0.18-0.55/h for 4-12 vCPUs. VMs and disks are created per work session and deleted after; data lives in ADLS.
- **Factors:** Lowest cost per vCPU-hour ($0.046); needs only VM quota; same code as local (D-06).
- **Trade-offs accepted:** We build cluster setup, the 10-minute idle watchdog and auto-shutdown ourselves. No managed UI. Each session pays a few minutes of cluster start-up.
- **Expected effect:** Phase 6 benchmarks fit in ~$19-25 total (estimate; hours are guesses until Rung 2).
- **Actual measured effect:** not measured yet.
- **Evidence:** `docs/01_environment.md` sections 2-4.
- **Related decisions:** D-03, D-04, D-06, D-12.

## D-14: Region eastus (pending quota check), one region, one resource group
- **Date / status:** 2026-12-07 / Superseded by D-16 (2026-12-29)
- **Context:** Region sets price and quota. Student subscriptions may restrict regions (unverified until `infra/phase1_check.sh` runs).
- **Options considered:**
  - eastus2 / westus2: same DASv5 list prices as eastus (D4as_v5 $0.172/h, D8as_v5 $0.344/h, price file 2026-12-07); kept as equal fallbacks if eastus quota is too small.
  - centralus: not chosen, about 13% dearer (D4as_v5 $0.194/h, D8as_v5 $0.389/h).
  - Region closest to the owner: rejected unless cheaper; latency does not matter for batch jobs.
- **Decision:** eastus if the check shows it allowed with enough DASv5 quota; otherwise the cheapest allowed region with quota. Storage and compute in the same region (no cross-region transfer cost). Everything in resource group `rg-nyctlc-spark` so teardown is one command.
- **Factors:** Common region with full VM catalogue; one group makes cleanup verifiable.
- **Trade-offs accepted:** Final region depends on the check output.
- **Expected effect:** No cross-region charges; one-command teardown.
- **Actual measured effect:** not measured yet.
- **Evidence:** `infra/config.env.example`, `infra/teardown.sh`.
- **Related decisions:** D-13.

## D-15: Cost accounting from the captured price file; reconcile with the credit balance
- **Date / status:** 2026-12-07 / Superseded by D-16 (2026-12-29)
- **Context:** Cost Management data lags by hours and student credit is shown on a separate page; benchmarks need a cost per run right away.
- **Options considered:**
  - Only Azure Cost Management numbers: not chosen as the only source, lags and is per day/resource, not per run.
  - Prices typed by hand into config: rejected, no audit trail.
- **Decision:** Each cloud run logs `cost_source=computed` = runtime hours x (sum of VM + IP + disk $/h for the cluster) from `docs/data/azure_prices_<date>.csv`, with the file name in the run notes. After each session the credit balance is read and logged as an `azure_cost_mgmt` row for the session total, so the two can be compared.
- **Factors:** Traceable per-run cost now; real billed cost as the check.
- **Trade-offs accepted:** Computed cost ignores storage transactions and start-up minutes outside timed jobs, so it will be lower than the bill; the gap is reported, not hidden.
- **Expected effect:** Every cost figure has a source and a label.
- **Actual measured effect:** not measured yet.
- **Evidence:** `scripts/azure_prices.py`, `src/benchmarks/log_run.py`.
- **Related decisions:** D-04, D-13.

## D-16: Compute = owner's MacBook Air M5 only, no cloud spend
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** The owner chose "fully free, local" in chat on 2026-12-29. D-13..D-15 were never approved. D-03 (Azure) and D-05 (scale on cloud) are `Decided`, so this entry changes Decided decisions and needs the owner's explicit approval before those are marked superseded.
- **Options considered:**
  - D-13 self-managed Spark on Azure VMs: not chosen, the owner does not want to use the credit; it would also need cluster scripts and a watchdog we have not built.
  - Hybrid (local + one short Azure run for ~$2-5, estimate): not chosen by the owner; it is the only way to show a real multi-node run, and stays open as a later add-on.
  - This cloud container: not chosen, limited disk; fits Rung 3 at most and the owner cannot rerun it.
  - Databricks Free Edition: not chosen, no control over cluster size, and the sister repo already uses it (D-12).
- **Decision:** All runs on the owner's Mac with Spark `local[N]` and open-source Delta (D-06, D-09). Every benchmark row uses `cost_source=local_free`. No Azure resource is created. The `infra/` scripts and the price file stay in the repo as Phase 1 work, marked "not used".
- **Factors:** $0; same code path as already tested; full control over cores and memory.
- **Trade-offs accepted:**
  - No multi-node cluster, no network shuffle, no cloud storage. Claims about "cluster scale" and "cloud cost" are dropped, not faked (README must say so).
  - A fanless laptop slows down when hot, so run times are noisier than on a server (D-17 handles this).
  - Run length is limited by the owner keeping the laptop on.
- **Expected effect:** Cloud spend stays at $0. Benchmarks show single-machine parallel scaling and Delta optimisation effects.
- **Actual measured effect:** not measured yet.
- **Evidence:** owner's message in chat 2026-12-29 ("Fully free local").
- **Related decisions:** D-03, D-04, D-05, D-13, D-14, D-15. If approved: D-13, D-14, D-15 become `Superseded by D-16`; D-03 and D-05 get a dated line "cloud part superseded by D-16".
  - 2026-12-29: owner approved; the markings above are done.

## D-17: Benchmark 3 local Spark configs instead of 3 clusters
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** The brief asks for 3 cluster configs. With D-16 there is one machine.
- **Options considered:**
  - Drop the config comparison: not chosen, loses the "how does it scale with cores" result, which is still real on one machine.
  - Fake a cluster with Spark standalone master + workers on the same laptop: not chosen, same cores and memory, adds process overhead, and would look like a cluster when it is not.
- **Decision:** Three configs, all on the Mac, same data and query:
  - S: `local[2]`, small driver memory
  - M: `local[N/2]`, medium driver memory
  - L: `local[N]` (all cores), largest driver memory the Mac allows
  - Exact cores and memory set once the owner reports the Mac's specs. Each config: at least 3 runs, median reported, spread reported too.
- **Factors:** Honest; shows parallel scaling and memory pressure (spill) on real data.
- **Trade-offs accepted:** Says nothing about network shuffle or adding machines. The M5 has two core types (performance and efficiency), so "2x cores" is not "2x compute"; we report this, not hide it.
- **Expected effect:** A clear speed-up curve from S to L, flattening as cores or memory run out (expectation, not a result).
- **Actual measured effect:** 2026-12-30, full Rung 2 build, medians of 3: S 514.342 s, M 308.645 s, L 255.923 s, all noisy; 10 threads with 4 GB 257.087 s. Curve flattens after 4 threads. Brave was open (exception approved by the owner in chat).
- **Evidence:** benchmark `20261230-165806` in results.csv and experiments.csv; `docs/06_performance.md`.
- **Benchmark noise rules (part of this decision):** laptop on power, other apps closed, the same power mode for every run, 2 minutes pause between runs, first run dropped if it is a cold-cache outlier (and said so). If the spread between runs is above ~15%, the result is marked "noisy".
- **Related decisions:** D-16, D-18.
  - 2026-12-29: owner reported 24 GB RAM, 1 TB disk (owner-reported, unverified). Planned Spark memory (`spark.driver.memory`; in local mode the driver does all the work): S 4g, M 8g, L 14g, leaving ~10 GB for macOS. Core counts per config wait for the P/E core numbers.
  - 2026-12-29: owner reported 4 performance + 6 efficiency cores, macOS 26.6 (owner-reported, unverified). Configs: S = `local[2]` + 4g, M = `local[4]` + 8g, L = `local[10]` + 14g. macOS decides which core type runs each thread; Spark cannot pin threads to performance cores, so M is "4 threads", not "the 4 fast cores". L adds 6 slower cores, so less than 2.5x over M is expected (expectation, not a result).
  - 2026-12-29: 10 threads with 4 GB ran out of memory in bronze on Rung 2 (sort before the partitioned write). Default `DRIVER_MEMORY` changed from 4g to 14g so the default run is config L. S (2 threads, 4g) is not affected as far as we know (not tested).
  - 2026-12-29: owner approved an exception in chat: experiment 1 of Phase 6 ran on battery. Its rows are labelled `on-battery`.

## D-18: Local scale target: Rung 3 required, Rung 4 if the Mac allows
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** D-10 set the ladder up to Rung 4 (1,066,506,491 rows, 24.89 GB of raw parquet). The brief wants 500M+ rows, ideally 1B+. A laptop's RAM and disk now set the ceiling.
- **Options considered:**
  - Rung 4 required: not chosen yet, may not fit a 16 GB Mac or its free disk; decided after the specs are known.
  - Stop at Rung 2 (98.8M rows): not chosen, below the brief's 500M floor.
- **Decision:** Rung 1 (re-run on the Mac) -> Rung 2 -> Rung 3 (515,066,077 rows, 11.96 GB raw) is the required target. Rung 4 only if the Mac has enough RAM and free disk; the owner is asked before each rung.
- **Factors:** Rung 3 already meets the 500M floor from real data; Spark can spill to disk, so RAM limits speed more than whether it runs (unverified until a run).
- **Trade-offs accepted:** If we stop at Rung 3, the README says "515M rows", not "1B+".
- **Expected effect:** Disk need for bronze + silver + gold Delta copies is not measured; it is measured at Rung 2 and used to decide on Rung 4.
- **Actual measured effect:** not measured yet.
- **Evidence:** `docs/00_data_feasibility.md` (rung sizes from footers).
- **Related decisions:** D-10, D-16.
  - 2026-12-29: with 24 GB RAM and 1 TB disk (owner-reported, unverified), Rung 4 is planned, not optional. Still ask before each rung; drop back to Rung 3 if Rung 2 shows heavy spill or the Delta copies are far larger than expected.
  - 2026-12-29: Rung 1 re-run on the Mac: 6 files, 38,271,350 rows, Spark count = footer count for every file (results.csv run_ids `38a01131f145`, `c6882770681b`, `6a04f15d4e17`; execution log step 1.5). Read from the system: 24 GB RAM, 839 GiB free disk. Delta copy sizes still not measured.
  - 2026-12-29: Rung 2 loaded into bronze: 8 files, 98,778,816 rows, bronze 2,926,720,920 bytes = 1.28x raw. Spill to disk: 6,153,505,470 bytes, all in the 4 FHVHV file writes (about 1.4-1.6 GB each); yellow did not spill. Files load one at a time, so spill per file is not expected to grow with the rung (expectation). Silver and gold sizes and spill not measured, so the Rung 4 call stays open. Evidence: run_id `5e797f1ea993`, execution log step 2.2.

## D-19: Bronze uses one fixed schema per dataset and stops on unknown drift
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** TLC files change types, names (case only) and column lists. Phase 0 showed that reading them together either fails (`mergeSchema`) or silently drops columns (no `mergeSchema`).
- **Options considered:**
  - Spark/Delta `mergeSchema`: not chosen, fails on BIGINT vs INT and DOUBLE vs BIGINT.
  - Load every column as text and cast in silver: not chosen, loses types and statistics, and only moves the problem.
  - Accept new columns automatically: not chosen, a renamed column would become a second, half-empty column without anyone noticing.
- **Decision:** `src/bronze/schemas.py` lists the target columns and types. Each file is read alone and mapped by column name, ignoring case. IDs, counts and `trip_time` are `bigint`; a double becomes `bigint` only after checking that no value has a fraction. Known later or partly missing columns (`airport_fee`, `congestion_surcharge`, `cbd_congestion_fee`, `request_source`) load as NULL when absent. Anything else stops the load. Green has a schema only for the Rung 1 drift test.
- **Factors:** No silent loss; every rule can be tested against the 374 real file schemas without downloading data.
- **Trade-offs accepted:** A new TLC column stops the load until someone edits the schema. `bigint` IDs are wider than TLC's newer `int32`.
- **Expected effect:** All Rung 2-4 files load without schema work (their footers already fit).
- **Actual measured effect:** 2026-12-29: 6 files with 6 different schemas loaded; 123 columns compared with raw, 0 different.
  - 2026-12-29: 8 Rung 2 files loaded with no schema changes; 180 more columns compared, 0 different.
- **Evidence:** `tests/test_bronze_schemas.py`, `tests/test_bronze_ingest.py`, `scripts/verify_bronze.py`, `docs/02_bronze.md`.
- **Related decisions:** D-02, D-06, D-10.

## D-20: Bronze loads file by file in batch, with a manifest, replacing one month at a time
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** Re-runs must not duplicate rows and should load only new files. D-06 already says we build our own file manifest. D-08 chooses streaming over hand-written bookkeeping, but for reads from Delta (bronze to silver onward). This entry covers only raw files to bronze.
- **Options considered:**
  - Spark file-source streaming with a checkpoint: not chosen, one stream has one schema, and these files have many; it also ignores a file that TLC republishes under the same name.
  - Plain append plus manifest: not chosen, a crash between the two writes would duplicate a month.
- **Decision:** Each file overwrites only its own `year_month` partition (`replaceWhere`), the count is checked against the parquet footer, then a manifest row is written. A file is skipped if the manifest has the same size for that dataset and month. `year_month` is the month in the file name (D-07).
- **Factors:** Safe to re-run at any point; a republished month can be replaced alone.
- **Trade-offs accepted:** A file changed without a size change is missed (use `--force`). Files load one after another. Reloading a month is expected to stop a stream reading bronze (not tested), so silver needs a plan. `year_month` can differ from the pickup month.
- **Expected effect:** Load time grows with new files, not with all files.
- **Actual measured effect:** 2026-12-29: Rung 1 load median 37.564 s (3 runs); re-run with nothing new 2.910 s (1 run). On battery, not D-17 benchmarks.
  - 2026-12-29, on power, config L, medians of 3: bronze 84.748 s for all of Rung 2, 24.959 s for one new month (noisy). Benchmark `20261229-170832`.
  - 2026-12-29: Rung 2 on top of Rung 1: 13 files found, only the 8 new ones loaded, 71.909 s (1 run, on battery; run_id `5e797f1ea993`).
- **Evidence:** results.csv run_ids `4d1242637f35`, `9d4534a9a8ae`, `9a379c3b9270`, `923643bd72a2`; `tests/test_bronze_ingest.py` (re-run, reload, lost manifest, stream picks up only a new month).
- **Related decisions:** D-06, D-07, D-08.

## D-21: One shared silver trip table for yellow and FHVHV
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** Yellow and FHVHV describe the same things with different names (`trip_distance` / `trip_miles`). Gold needs both (D-10).
- **Options considered:**
  - One silver table per dataset: not chosen, every gold query would have to repeat the name mapping and a union.
  - Shared table with only the common columns: not chosen, loses `driver_pay`, `passenger_count` and others for good.
- **Decision:** `silver/trips` with shared names, all bronze columns kept, NULL where a dataset has no such column. Partitioned by `dataset`, then `year_month` (extends D-07; still the file's month).
- **Factors:** One place for rules; a month of one dataset can be replaced alone.
- **Trade-offs accepted:** Wide table with empty columns. `fare_amount` is not exactly the same thing in both datasets. FHVHV `total_amount` stays NULL because TLC gives none.
- **Expected effect:** Gold reads one table.
- **Actual measured effect:** 2026-12-29, Rungs 1+2: 136,365,046 rows, 4,308,963,483 bytes = 1.11x bronze; 293 month x column checksums equal to bronze.
- **Evidence:** `src/silver/mapping.py`, `tests/test_silver.py`, `scripts/verify_silver.py`, `docs/03_silver.md`.
- **Related decisions:** D-07, D-10.

## D-22: Impossible rows are set aside with a reason, unusual rows are flagged
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** The bronze profile found a few impossible rows and many unusual ones.
- **Options considered:**
  - Delete bad rows: not chosen, nobody could check later what was removed.
  - Keep everything and only flag: not chosen, every gold query would have to remember the filter.
  - Also reject negative fares and zero distances: not chosen, they are common (290,895 negative yellow fares) and may be real corrections (not checked).
- **Decision:** To `silver/rejected_trips` with `reject_reason`: missing pickup or dropoff time, dropoff before pickup, longer than 24 hours, pickup more than one calendar month from the file's month. Flagged and kept: negative fare, zero distance, over 200 miles, pickup outside the file's month.
- **Factors:** trips + rejected = bronze can be checked on every run.
- **Trade-offs accepted:** The 24-hour, one-month and 200-mile limits are judgement calls. A row with two problems stores only the first reason.
- **Expected effect:** Very few rows leave the main table.
- **Actual measured effect:** 2026-12-29, Rungs 1+2: 746 of 136,365,792 rows rejected (410 / 199 / 137, none for missing time), all yellow.
- **Evidence:** `docs/data/bronze_profile.csv`, `tests/test_silver.py`, `docs/03_silver.md`.
- **Related decisions:** D-02, D-21.

## D-23: Silver does not remove duplicates
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** TLC gives no unique trip ID. Profile: 1 exact duplicate row in 136,365,792; 191,600 extra yellow rows share times, zones and vendor with another row but differ elsewhere.
- **Options considered:**
  - Remove rows with the same times, zones and vendor: not chosen, they differ in other columns and may be fare corrections (not checked).
  - Remove exact duplicates only: not chosen, a full shuffle of every month to remove 1 row.
- **Decision:** Keep all rows. Loading twice is already prevented by D-20 and D-24.
- **Factors:** No real data lost on a guess; no extra shuffle.
- **Trade-offs accepted:** Trip counts may be slightly high; gold must state how it treats negative fares.
- **Expected effect:** Silver build needs no shuffle for deduplication.
- **Actual measured effect:** not measured (no comparison run with deduplication).
- **Evidence:** `docs/data/bronze_profile.csv` (`exact_duplicate_extra_rows`, `same_trip_key_extra_rows`).
- **Related decisions:** D-21, D-22.

## D-24: Stream new months, rebuild reloaded months
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** Reloading a bronze month rewrites its partition (D-20). Tested on a small table: the default stream stops with `DELTA_SOURCE_TABLE_IGNORE_CHANGES`; with `skipChangeCommits` it goes on but silently keeps the old rows of that month.
- **Options considered:**
  - Default stream: not chosen, one reloaded month blocks all new data.
  - `skipChangeCommits` alone: not chosen, silver would be out of date without anyone knowing.
  - Rebuild all of silver after a reload: not chosen, cost grows with total data.
- **Decision:** Stream with `skipChangeCommits` and `availableNow` (D-08). Silver stores bronze's load time per row; after the stream, months whose load time differs from bronze are replaced alone. Then every month's row count must match bronze.
- **Factors:** Also repairs a month after a crash. Each streamed batch is written with a Delta transaction ID, so a retry does not duplicate rows.
- **Trade-offs accepted:** More code than a plain stream, and a per-month check on every run that reads one column of bronze and silver. Gold will need the same idea.
- **Expected effect:** Run cost follows new and changed months, plus the check.
- **Actual measured effect:** 2026-12-29: re-run with nothing new 9.657 s against 154.048 s for the full build (1 run each, on battery, not D-17 benchmarks). Month rebuild tested on tiny files only.
  - 2026-12-29, on power, config L, medians of 3: silver 178.955 s for all of Rung 2, 37.729 s for one new month. Benchmark `20261229-170832`.
  - 2026-12-29: rebuild run on real data (yellow 2026-02, in a throwaway copy of the lake): 1 month rebuilt, 293 checksums still equal to bronze (run_id `bbb94493fd18`).
- **Evidence:** `tests/test_silver.py`, results.csv run_ids `2ed08dd2e64e`, `f12c5ea15fd6`.
- **Related decisions:** D-08, D-20.

## D-25: Three gold tables of counts and sums
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** Gold should answer demand, route and trend questions without reading 136M+ trips.
- **Options considered:**
  - One table at the finest detail (date, hour, both zones): not chosen, far more rows, and most questions need only part of it.
  - Store averages: not chosen, averages cannot be combined correctly across days or zones.
- **Decision:** `zone_hourly` (dataset, date, hour, pickup zone), `route_monthly` (dataset, month, both zones), `daily_summary` (dataset, date). Same measures in each. Partitioned by dataset and `year_month`, like silver.
- **Factors:** Small, and any average can be worked out from the sums.
- **Trade-offs accepted:** No medians or percentiles. `daily_summary` has very small files.
- **Expected effect:** Questions read a few MB instead of the silver table.
- **Actual measured effect:** 2026-12-29, Rungs 1+2: 1,752,075 / 578,475 / 391 rows, 73,393,806 bytes in total. Query speed not measured (Phase 6).
- **Evidence:** `src/gold/build.py`, `scripts/verify_gold.py`, `docs/04_gold.md`.
- **Related decisions:** D-02, D-21.

## D-26: Money nets all rows, trips skip negative fares
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** Silver keeps negative fares (D-22). Of 290,886 negative yellow fares, 182,820 have an exact opposite charge with the same vendor, times and zones, so they look like reversals.
- **Options considered:**
  - Drop negative rows: not chosen, the original charge would stay in the totals.
  - Remove matched pairs in silver: not chosen, 37% of the negative rows have no match, and it needs a shuffle.
- **Decision:** Money sums use every row. `trip_count`, miles and time use only rows without a negative fare. `negative_fare_rows` counts the rest.
- **Factors:** A charge and its reversal give 0 money and one trip.
- **Trade-offs accepted:** 45,406 FHVHV trips with a negative fare are not counted as trips, though 21,092 of them have driver pay and may be real (0.04% of FHVHV). A fully reversed trip still counts as a trip.
- **Expected effect:** Trip counts are not inflated by reversals.
- **Actual measured effect:** 2026-12-29: 351 totals equal to silver under this rule.
- **Evidence:** `tests/test_gold.py`, `scripts/verify_gold.py`. The pair count came from a one-off query on silver, not a script in the repo.
- **Related decisions:** D-22, D-23.

## D-27: Gold dates, labels and zone names
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** `year_month` is the file's month, so a stray trip could give one date two rows. Fares and tips also mean different things per dataset.
- **Options considered:**
  - Keep stray trips and let queries add up the rows: not chosen, easy to get wrong.
  - Partition gold by pickup month: not chosen, one changed file could then touch several gold months.
- **Decision:** Leave out trips flagged `is_outside_file_month`. Name the tip column `recorded_tip_sum`. Never add yellow and FHVHV fares together. Join names from TLC's `taxi_zone_lookup.csv` by zone ID.
- **Factors:** One row per date; honest labels.
- **Trade-offs accepted:** 548 yellow trips are missing from gold. The zone file is a fixed copy and must be refreshed by hand if TLC changes it.
- **Expected effect:** Unique keys.
- **Actual measured effect:** 2026-12-29: 0 repeated keys, 0 zones without a name.
- **Evidence:** `scripts/verify_gold.py`; `docs/data/taxi_zone_lookup.csv` (265 zones, sha256 `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed`, from `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv`, the host TLC uses for its trip files; the link itself was not checked on the TLC page (unverified)).
- **Related decisions:** D-01, D-22.

## D-28: Gold recalculates changed months in batch
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** D-08 chose streaming between Delta tables. A rebuilt silver month (D-24) is a rewrite, which a stream stops on or skips. This entry is an exception to D-08 for silver to gold only.
- **Options considered:**
  - Stream from silver plus rebuilds, as in D-24: not chosen, sums would need a merge for new rows and a rebuild for changed ones; two code paths for tables this small.
  - Recalculate everything each run: not chosen, cost grows with total data.
- **Decision:** Per table and dataset, compare each month's load time with silver and overwrite only the months that differ. Then the rows covered must equal silver's. `--force` recalculates everything, e.g. after a code change.
- **Factors:** One simple code path; safe to re-run after a crash.
- **Trade-offs accepted:** A small change recalculates its whole month. A change in silver's code without a bronze reload is not noticed (use `--force`).
- **Expected effect:** Run cost follows changed months.
- **Actual measured effect:** 2026-12-29 (1 run each, on battery, not D-17 benchmarks): all 13 months 27.912 s; one reloaded month 12.321 s; nothing new 6.116 s.
  - 2026-12-29, on power, config L, medians of 3: gold 30.783 s for all of Rung 2, 12.343 s for one new month (noisy). Benchmark `20261229-170832`.
- **Evidence:** `tests/test_gold.py`; results.csv run_ids `7d12b9656a93`, `618b549016ea`, `8611ec528efd`.
- **Related decisions:** D-08, D-24.

## D-29: One plain Python command runs the pipeline
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** Three layers have to run in order on one laptop, about once a month when TLC publishes files.
- **Options considered:**
  - Airflow or Dagster: not chosen, a service to install and keep running for three steps in a row.
  - A shell script calling the three commands: not chosen, starts Spark three times and is harder to test.
- **Decision:** `src/orchestration/run_pipeline.py` calls the three layers in one Spark session and stops at the first failure. Downloading stays a separate command (D-11). The three single-layer commands stay available.
- **Factors:** Simple, tested, and each layer is already safe to re-run.
- **Trade-offs accepted:** No schedule, automatic retry or alerts. Nothing stops two runs from being started at the same time.
- **Expected effect:** An update costs time for the new months plus a fixed check, not for all data.
- **Actual measured effect:** 2026-12-29, Rung 2: 295.275 s full, 76.331 s for one new month (medians of 3, on power; the second is noisy, 15.5% spread).
- **Evidence:** `tests/test_pipeline.py`; `scripts/bench_incremental.py`, benchmark `20261229-170832` in results.csv.
- **Related decisions:** D-16, D-20, D-24, D-28.

## D-30: Phase 6 experiments and their order
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** D-07 and D-17 promise a partitioning and an S/M/L comparison. Phase 5 added a crash in the sort before a partitioned write, and an open question about 4 GB against 14 GB.
- **Options considered:**
  - Test everything on Rung 3: not chosen, about 5 times the data and time per run.
  - Try all combinations of settings: not chosen, too many runs for one laptop.
- **Decision:** On Rung 2: (1) sort on/off, (2) Snappy against ZSTD, (3) S, M, L plus 10 threads with 4 GB, (4) silver without partitions, by month, by day. One at a time; a winner is switched on before the next.
- **Factors:** Each result has one cause; sessions can run on different days.
- **Trade-offs accepted:** Results may not hold exactly at Rung 3 or 4. Effects between settings can be missed.
- **Expected effect:** Less spill, and a safer memory setting for Rung 3 and 4.
- **Actual measured effect:** 2026-12-29: experiment 1 done, spill 6,804,627,476 bytes to 0 (see D-32). Experiments 2 to 4 not measured yet. 2026-12-30: experiment 2 done, Snappy stays (benchmark `20261230-150109`; Safari was open, so D-17 was not fully met). Experiments 3 and 4 not measured yet. 2026-12-30: experiment 3 done (benchmark `20261230-165806`, numbers in D-17): without the sort, 4 GB is as fast as 14 GB on Rung 2. Experiment 4 not measured yet. 2026-12-30: experiment 4 done, monthly partitions stay (numbers in D-07). All four are done.
- **Evidence:** `scripts/bench_experiments.py`, `docs/06_performance.md`.
- **Related decisions:** D-07, D-17, D-18.

## D-31: When a performance change is adopted
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** Run times on this laptop vary by up to about 15%, so a small difference can be noise.
- **Options considered:**
  - Adopt whatever has the lower median: not chosen, noise would decide.
  - Statistical test: not chosen, 3 runs are too few for a useful one.
- **Decision:** Adopt if the target is at least 10% better (time for the sort, size for ZSTD, query time for partitioning); for time, the slowest new run beats the fastest old run; total build time, total query time and total size are not more than 10% worse; value checks pass. Otherwise keep today's setup and still log the result. Exception: dropping the sort is adopted if it is not slower, because bronze ran out of memory there.
- **Factors:** The rule is fixed before the runs and applied by code.
- **Trade-offs accepted:** Small real gains are turned down.
- **Expected effect:** Fewer changes, each one defensible.
- **Actual measured effect:** 2026-12-29: first use, experiment 1: adopt (22.6% faster, ranges do not overlap). 2026-12-30: experiment 2: keep Snappy (ZSTD is 18.8% smaller, but the queries take 15.3% longer). 2026-12-30: experiment 4: keep monthly partitions (both others make the queries slower).
- **Evidence:** `judge()` in `scripts/bench_experiments.py`, `tests/test_experiments.py`.
- **Related decisions:** D-17, D-30.

## D-32: Switch off the sort before partitioned writes
- **Date / status:** 2026-12-29 / Decided (owner approved in chat 2026-12-29)
- **Context:** Spark sorts rows by partition before a partitioned write. That sort spilled 6.8 GB on Rung 2 and is where bronze ran out of memory with 4 GB. Each bronze file is a single month, so there the sort does nothing useful.
- **Options considered:**
  - Keep the sort: not chosen, slower in experiment 1 and the known crash point.
  - More memory: not chosen, it still spilled 6.8 GB with 14 GB.
  - Write without partitions: not chosen here, loses month replacement (D-20, D-24); experiment 4 measures it.
- **Decision:** Default `MAX_CONCURRENT_WRITERS` = 8 (`spark.sql.maxConcurrentOutputFileWriters`): a task may keep 8 partition files open instead of sorting.
- **Factors:** Passes D-31; no spill; same number of files; all values match.
- **Trade-offs accepted:** Each open file needs memory. A task that meets more than 8 partitions falls back to sorting. 2026-12-30: 10 threads with 4 GB finished 3 of 3 full builds. Spark marks this as an internal setting (unverified), so a new version may change it.
- **Expected effect:** Faster builds without spill, also at Rung 3 and 4.
- **Actual measured effect:** 2026-12-29, Rung 2, medians of 3 on battery: 262.360 s to 203.055 s (22.6% less), both noisy; spill 6,804,627,476 bytes to 0.
- **Evidence:** benchmark `20261229-193938` in results.csv and experiments.csv; `docs/06_performance.md`. 2026-12-29: default changed in `src/common/config.py`, `test_no_sort_is_the_default`.
- **Related decisions:** D-07, D-30, D-31.
