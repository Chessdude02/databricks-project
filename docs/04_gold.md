# Phase 4: Gold

Three small summary tables built from silver. Run on Rungs 1 and 2 (136,365,046 silver trips).

## The tables (`src/gold/build.py`)

| Table | One row per | Rows |
|---|---|---|
| `gold/zone_hourly` | dataset, date, hour, pickup zone | 1,752,075 |
| `gold/route_monthly` | dataset, month, pickup zone, dropoff zone | 578,475 |
| `gold/daily_summary` | dataset, date | 391 |

All three have the same measures: `trip_count`, `negative_fare_rows`, `trip_miles_sum`,
`duration_seconds_sum`, `fare_sum`, `recorded_tip_sum`, `tolls_sum`, `total_amount_sum` (yellow
only), `driver_pay_sum` (FHVHV only).

## How to read them
- **Averages:** divide the sums, e.g. `sum(fare_sum) / sum(trip_count)`. Never average averages.
- **Negative fares (D-26):** money adds up every row, so a charge and its reversal cancel out.
  Trips, miles and time skip negative rows. 182,820 of 290,886 negative yellow fares in silver
  have an exact opposite charge with the same vendor, times and zones.
- **Fares are not the same thing:** yellow is the metered fare, FHVHV the base passenger fare.
  Compare trends, do not add them together.
- **Tips are recorded tips:** yellow cash trips show almost none (752 of 4,664,897 have one).
- **Left out:** 548 yellow trips dated outside their file's month (D-27). They are in silver.
- **Zone names are labels:** two names belong to more than one zone ID, so group by ID.
- **Not every month is loaded:** Rungs 1 and 2 are separate months, not a full time series.

## Results (real runs, owner's Mac, 2026-12-29)

| Check | Result |
|---|---|
| Totals vs silver | 351 compared (3 tables x 13 dataset-months x 9 measures), 0 problems |
| Keys and names | 0 repeated keys, 0 zones without a name |
| Build, empty gold | 27.912 s, **one run, on battery: not a benchmark** (`7d12b9656a93`) |
| Re-run, nothing new | 0 rows, 6.116 s, one run, on battery (`8611ec528efd`) |
| Size | 73,393,806 bytes in 39 files; no spill to disk in the first build |

- The first build wrote 221 files (80,472,624 bytes, 28.378 s, `eb093a03975f`). Grouping rows by
  partition before the write gives one file per partition.
- **Reload on real data:** yellow 2026-02 was reloaded in a throwaway copy of the lake. Only that
  month was rebuilt in silver (3,399,866 rows) and gold (152,240 rows); all silver checksums and
  gold totals still matched. Run_ids `af4896de9ebe`, `bbb94493fd18`, `618b549016ea`.

## Interview bullets
- **Decision:** Gold stores counts and sums, not averages, and recalculates whole months instead
  of streaming, so a corrected source month always reaches the summaries.
- **Trade-off:** A one-row correction recalculates its whole month, and medians are not possible.
- **Result:** 136 million trips became 3 tables of 73 MB; 351 totals match silver.
