# Phase 3: Silver

One clean trip table for yellow and FHVHV, built from bronze. Run on Rungs 1 and 2
(136,365,792 bronze rows; the green drift-test file is not used).

## What it does
- One table, `silver/trips`, shared column names, partitioned by dataset and month (D-21).
  Every bronze column is kept; a column only one dataset has is NULL for the other.
- Adds `pickup_date`, `duration_seconds` and 4 flags.
- Impossible rows go to `silver/rejected_trips` with a reason. Unusual rows stay, flagged (D-22).
- Duplicates are not removed (D-23).
- New months stream in; a reloaded month is rebuilt alone (D-24).

## What bronze looked like (`scripts/profile_bronze.py`, `docs/data/bronze_profile.csv`)

| Finding | yellow (32,831,492 rows) | fhvhv (103,534,300 rows) |
|---|---|---|
| Dropoff before pickup | 410 | 0 |
| Longer than 24 hours | 199 | 0 |
| Pickup more than 1 month from the file's month | 137 | 0 |
| Pickup outside the file's month (any distance) | 685 | 0 |
| Negative fare | 290,895 | 45,406 |
| Zero distance | 778,899 | 12,502 |
| Over 200 miles | 706 | 610 |
| Exact duplicate rows | 0 | 1 |
| Extra rows with the same times, zones and vendor | 191,600 | 260 |
| `passenger_count` missing | 5,516,047 | no such column |

- The first three rows of this table are the reject rules.
- Why yellow has 191,600 near-duplicates is not checked; fare corrections are one possible reason.

## Results (real runs, owner's Mac, 2026-12-29)

| Check | Result |
|---|---|
| Rows | 136,365,792 in = 136,365,046 trips + 746 rejected; also equal for every month |
| Rejected | 410 dropoff before pickup, 199 over 24 h, 137 over 1 month off; all yellow |
| Values | 293 month x column checksums, bronze vs silver, 0 different |
| Build time, empty silver | 154.048 s, **one run, on battery: not a benchmark** (`2ed08dd2e64e`) |
| Re-run, nothing new | 0 rows, 9.657 s, one run, on battery (`f12c5ea15fd6`) |
| Size | bronze 3,880,325,635 bytes -> trips 4,308,963,483 bytes (1.11x), 72 files |
| Spill to disk | 11,931,877,696 bytes (Spark event log, 4 GB driver memory) |

- Reloading a month was later run on real data too (yellow 2026-02, see `docs/04_gold.md`).

## For Phase 4 (gold)
- Negative fares are still in `trips`. Each gold table must say whether it counts them.
- FHVHV has no total amount from TLC, so `total_amount` is NULL there. `fare_amount` is the
  metered fare for yellow and the base passenger fare for FHVHV: similar, not identical.
- A rebuilt silver month rewrites its partition, so a stream from silver would skip it the same
  way. Gold recalculates changed months instead (D-28).

## Interview bullets
- **Decision:** Stream new months, and compare bronze and silver load times per month to find
  reloaded ones, because Delta's stream either stops on a rewrite or silently skips it.
- **Trade-off:** One wide shared table has empty columns, in exchange for one place to query and
  one set of rules.
- **Result:** 136,365,792 rows in, every one accounted for (746 rejected with a reason),
  0 checksum differences against bronze.
