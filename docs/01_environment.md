# Phase 1: Azure feasibility gate and environment

**Status (2026-12-29): owner chose the free local path (D-16, Decided 2026-12-29).** Sections 1-6
below are the Azure study from 2026-12-07. It is kept as a record but is **not used** while
D-16 stands. The local plan is in section 7.

Nothing has been created in Azure. Cloud spend so far: **$0**.

## 1. What we know (with sources)

| Fact | Source (checked 2026-12-07) |
|---|---|
| Azure for Students: $100 credit, valid 1 year, no credit card | learn.microsoft.com/azure/education-hub/about-azure-for-students (updated 2026-08-03) |
| That page does **not** state quotas, region limits, or what happens when credit runs out | same page |
| Spot VMs: supported offer list is EA, Pay-as-you-go, Sponsored, CSP. Azure for Students is not listed | learn.microsoft.com/azure/virtual-machines/spot-vms (updated 2026-11-20) |
| Azure Databricks Standard tier: new workspaces must be Premium since 2026-04-01; remaining Standard workspaces auto-upgraded from 2026-10-01 | learn.microsoft.com/azure/databricks/admin/account-settings/standard-tier (updated 2026-11-12) |
| All prices below | Azure Retail Prices API, captured 2026-12-07 by `python scripts/azure_prices.py`, saved in `docs/data/azure_prices_2026-12-07.csv` (pay-as-you-go list prices, USD, eastus) |

Unknown until the check script runs: vCPU quota per region and per VM family, allowed
regions, whether `Microsoft.Databricks` / `Microsoft.Synapse` / `Microsoft.HDInsight` can be
used, and the subscription's spending-limit setting.

## 2. Options

Prices are eastus list prices. "Per hour" = while compute exists. Storage is extra and the
same for all options (section 4).

| Option | What it needs | $/hour (computed from price file) | Fits quota? | Risk |
|---|---|---|---|---|
| **A. Azure Databricks (Premium, jobs compute)** | `Microsoft.Databricks` allowed; VM quota for driver + workers; workspace setup | single node D4s_v5: **$0.42-0.49**; driver + 1 worker: **$0.83-0.98** (VM $0.192 + 0.75-1.0 DBU x $0.30; DBUs per node **(unverified)**) | unknown | 2.3-2.7x the cost of D per core; may be blocked on student subscriptions **(unverified)**; overlaps the sister repo (already Databricks) |
| **B. Synapse serverless Spark pool** | `Microsoft.Synapse` allowed; Synapse workspace; Spark vCore quota | minimum pool 3 x Small (4 vCores) = 12 vCores x $0.138 = **$1.66** (3-node minimum **(unverified)**) | unknown (separate Synapse vCore quota) | Most expensive per hour; auto-pause is good, but 12 vCores minimum may exceed a student quota |
| **C. HDInsight Spark** | `Microsoft.HDInsight` allowed; quota for 2 head + workers | 2 head (E4 v3, $0.328) + 1 worker (D4a v4, $0.24) = **$0.90**; +1 worker $1.14 | unknown | Cannot pause: bills until deleted; slow to create **(unverified)**; 2 head nodes do no Spark work |
| **D. Self-managed Spark + Delta on VMs (recommended)** | VM quota only (DASv5 family); our own install scripts | 1 x D4as_v5 (4 vCPU) **$0.184**; 2 x D4as_v5 (8 vCPU) **$0.367**; 1 x D8as_v5 (8 vCPU) **$0.356**; 3 x D4as_v5 (12 vCPU) **$0.551** (VM + $0.005 public IP + E6 64 GB disk $4.80/month prorated, per node) | unknown | More setup work (install, networking, idle shutdown are ours to build); no managed UI |
| E. Local only | nothing | $0 | yes | Cannot show cluster scale or cloud cost; would cap the honest claim at local runs |

### Recommendation: D (self-managed Spark on VMs)
- **Cheapest per core:** about $0.046 per vCPU-hour, against ~$0.10-0.12 for A and $0.14 for B.
- **Matches the repo split:** the sister repo already shows Databricks; this repo's job is raw
  Spark performance and cost (D-12, sister repo D-10). Tuning executors, shuffle and file
  layout on plain Spark shows more than tuning a managed service.
- **Only needs VM quota**, the one service a student subscription is most likely to allow (unverified until the check).
- **Honest weak point:** more of our own code, and "auto-terminate" must be built by us
  (section 3). If the check shows Databricks is allowed and you value the managed UI more
  than cost, choose A and expect to reach Rung 3 rather than Rung 4 within $40.

## 3. Auto-terminate and teardown (design for option D)
- **Cluster per session:** VMs and their disks are created at the start of a work session and
  **deleted** at the end; all data lives in ADLS. This avoids paying for stopped-VM disks
  ($4.80-9.60 per disk per month even when the VM is off).
- **10-minute idle stop:** a small watchdog on the driver VM deletes (or at least deallocates)
  the cluster VMs when no Spark application and no SSH session has been active for 10
  minutes. Note: shutting down from inside Linux does *not* stop billing; the VM must be
  deallocated through Azure. (To be built after you choose; not built yet.)
- **Backstop:** Azure's built-in daily auto-shutdown (deallocate) on every VM at a fixed time.
- **One-command teardown:** `bash infra/teardown.sh` deletes the whole resource group and then
  checks that nothing tagged for this project and no VM remains.

## 4. Cost plan (estimates, to be replaced by real numbers)

| Item | Assumption | Estimate |
|---|---|---|
| Storage | Rung 4: ~75 GB stored (3x raw 24.89 GB, assumption from Phase 0) x $0.021/GB-month (Hot LRS first tier, price file) x 2 months | ~$3.2 |
| Compute, Phase 1 connectivity test | 0.5 h x $0.184 | ~$0.1 |
| Compute, Phases 2-5 on cloud (Rung 2) | ~6 h at ~$0.37 **(guess)** | ~$2.2 |
| Compute, Phase 6 (Rungs 3-4, 3 cluster configs x 3 runs, optimization benchmarks) | ~35 h at ~$0.37-0.55 **(guess: runtime per run is not measured yet)** | ~$13-19 |
| Storage transactions, IPs, misc | not estimated **(unverified)** | small |
| **Total (option D)** | | **~$19-25 planned**, stop-and-ask at $40, hard plan max $60 |

The hours are guesses until Rung 2 gives a real runtime; the plan is re-done then. The same
hours on option A would cost 2.3-2.7x as much compute.

## 5. Budget alerts (owner does this in the portal; Claude cannot)
1. Azure portal > **Cost Management + Billing** > select the Azure for Students subscription > **Budgets** > **+ Add**.
2. Scope: the subscription. Reset period: **Annually** (the credit is a one-year total). Amount: **$100**.
3. Alert conditions (type **Actual**): **25%, 50%, 75%** ($25, $50, $75). Add your email.
4. If Budgets is greyed out for this offer type **(unverified whether students can use it)**,
   use the credit page instead: https://www.microsoftazuresponsorships.com/Balance, checked
   after every cloud session.

**Budgets only send emails. They do not stop spending.** Cost data also lags by hours. That is
why compute is deleted after every session, the idle watchdog exists, and the teardown script
verifies that nothing is left running.

## 6. Scripts written in Phase 1 (none run against Azure yet)

| Script | What it does | Changes Azure? |
|---|---|---|
| `infra/phase1_check.sh` | quotas, regions, offer type, providers, VM size availability | no (read-only) |
| `infra/create_storage.sh` | resource group + ADLS Gen2 (LRS, hot, HNS) + containers raw/bronze/silver/gold/checkpoints; dry run unless `--yes` | yes, only with `--yes` |
| `infra/teardown.sh` | delete the resource group after typing its name; verify nothing left | yes (delete) |
| cluster create / idle watchdog / connectivity test | **not built yet**: depends on your option choice | - |

## 7. Free local path on the owner's Mac (D-16, D-17, D-18)

### What changes
- All compute runs on the owner's MacBook Air M5 with Spark `local[N]`. No Azure resource is created.
- Every benchmark row is `cost_source=local_free`. There is no cloud cost to report.
- The "3 cluster configs" benchmark becomes 3 local configs: S / M / L cores and memory (D-17).
- Target size: Rung 3 (515,066,077 rows) required, Rung 4 (1,066,506,491 rows) if the Mac allows (D-18).
- README must say plainly: single machine, no multi-node cluster, no cloud run.

### What we still need from the owner
- Mac specs: RAM, number of performance and efficiency cores, free disk, macOS version.
- These set the S/M/L configs and whether Rung 4 is attempted.

### Mac setup (run in Terminal, zsh)
1. Install Homebrew if missing (see brew.sh), then Java 21 and Python 3.13:
   `brew install openjdk@21 python@3.13 git`
2. Point Spark at Java 21 (add the line to `~/.zshrc` to keep it):
   `export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"`
3. Clone and set up:
   `git clone -b claude/serene-turing-a3vkaa https://github.com/Chessdude02/databricks-project.git`
   `cd databricks-project && python3.13 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`
4. Check: `python -m pytest -q` (expect 15 passed; the first run downloads the Delta JARs).
5. Re-run Rung 1 on the Mac: `python scripts/download_sample.py`, then
   `python scripts/phase0_sample_check.py`.
6. Open in VS Code: `code .` (if `code` is not found: in VS Code press Cmd+Shift+P, run
   "Shell Command: Install 'code' command in PATH"). Click **Install** on the "recommended
   extensions" pop-up (list in `.vscode/extensions.json`). Pick the `.venv` interpreter if asked.
7. For long runs keep the Mac awake: put `caffeinate -i` in front of the command.

Steps 1-4 ran on the owner's Mac on 2026-12-29: 15 tests passed (owner-reported). Step 5 ran there the same day: all 6 row counts match (execution log step 1.5). Clone into a folder path with no spaces (we use `~/projects`).

### Risks of the local path
| Risk | Effect | What we do |
|---|---|---|
| 16 GB RAM | Spark spills to disk at Rung 3-4; slower, may fail at Rung 4 | Measure at Rung 2; decide Rung 4 from that (D-18) |
| Free disk | Raw (11.96 GB at Rung 3, 24.89 GB at Rung 4) plus bronze/silver/gold copies (not measured) | Measure Delta sizes at Rung 2 before going on |
| Fanless, slows down when hot | Noisy run times | Noise rules in D-17; report spread, not only the median |
| Two core types (P and E cores) | Speed-up per core is uneven | Report it in Phase 6, do not hide it |

## Interview bullets
- **Decision:** Priced 4 Azure Spark options from the live Retail Prices API before spending anything; self-managed Spark on VMs was 2.3-2.7x cheaper per core than Azure Databricks.
- **Trade-off:** Took on cluster setup and our own idle shutdown to stretch a $100 credit, instead of a managed service with a UI.
- **Result:** not measured yet (filled in after the connectivity test and first cloud run).
