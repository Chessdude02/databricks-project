"""How bronze columns become the one shared silver trip table (D-21), and which rows are
rejected or flagged (D-22).

Every bronze column is kept. A column only one dataset has is NULL for the other.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# target column -> (type, yellow source, fhvhv source). None = this dataset has no such column.
COLUMNS: dict[str, tuple[str, str | None, str | None]] = {
    "vendor": ("string", "VendorID", "hvfhs_license_num"),
    "request_at": ("timestamp_ntz", None, "request_datetime"),
    "on_scene_at": ("timestamp_ntz", None, "on_scene_datetime"),
    "pickup_at": ("timestamp_ntz", "tpep_pickup_datetime", "pickup_datetime"),
    "dropoff_at": ("timestamp_ntz", "tpep_dropoff_datetime", "dropoff_datetime"),
    "pickup_location_id": ("bigint", "PULocationID", "PULocationID"),
    "dropoff_location_id": ("bigint", "DOLocationID", "DOLocationID"),
    "trip_miles": ("double", "trip_distance", "trip_miles"),
    "reported_trip_seconds": ("bigint", None, "trip_time"),
    "passenger_count": ("bigint", "passenger_count", None),
    "rate_code_id": ("bigint", "RatecodeID", None),
    "payment_type": ("bigint", "payment_type", None),
    # Yellow: metered fare. FHVHV: base passenger fare before tolls, tips, taxes and fees.
    "fare_amount": ("double", "fare_amount", "base_passenger_fare"),
    "tip_amount": ("double", "tip_amount", "tips"),
    "tolls_amount": ("double", "tolls_amount", "tolls"),
    "congestion_surcharge": ("double", "congestion_surcharge", "congestion_surcharge"),
    "airport_fee": ("double", "airport_fee", "airport_fee"),
    "cbd_congestion_fee": ("double", "cbd_congestion_fee", "cbd_congestion_fee"),
    "extra": ("double", "extra", None),
    "mta_tax": ("double", "mta_tax", None),
    "improvement_surcharge": ("double", "improvement_surcharge", None),
    # TLC gives no total for FHVHV; it stays NULL instead of being made up.
    "total_amount": ("double", "total_amount", None),
    "black_car_fund": ("double", None, "bcf"),
    "sales_tax": ("double", None, "sales_tax"),
    "driver_pay": ("double", None, "driver_pay"),
    "store_and_fwd_flag": ("string", "store_and_fwd_flag", None),
    "request_source": ("string", "request_source", None),
    "dispatching_base_num": ("string", None, "dispatching_base_num"),
    "originating_base_num": ("string", None, "originating_base_num"),
    "shared_request_flag": ("string", None, "shared_request_flag"),
    "shared_match_flag": ("string", None, "shared_match_flag"),
    "access_a_ride_flag": ("string", None, "access_a_ride_flag"),
    "wav_request_flag": ("string", None, "wav_request_flag"),
    "wav_match_flag": ("string", None, "wav_match_flag"),
}
DATASETS = ["yellow", "fhvhv"]  # project scope (D-10)

# Impossible rows. The first rule that matches is the reason stored with the row.
REJECT_RULES = [
    ("missing_timestamp", "pickup_at IS NULL OR dropoff_at IS NULL"),
    ("dropoff_before_pickup", "dropoff_at < pickup_at"),
    ("duration_over_24h", "duration_seconds > 86400"),
    (
        "pickup_over_1_month_off",
        "abs(months_between(trunc(pickup_at, 'MM'), to_date(year_month || '-01'))) > 1",
    ),
]
# Unusual but possible rows: kept, marked.
FLAGS = {
    "is_negative_fare": "fare_amount < 0",
    "is_zero_distance": "trip_miles = 0",
    "is_over_200_miles": "trip_miles > 200",
    "is_outside_file_month": "date_format(pickup_at, 'yyyy-MM') <> year_month",
}


def source_columns(dataset: str) -> dict[str, str | None]:
    """target column -> bronze column of this dataset (or None)."""
    i = 1 + DATASETS.index(dataset)
    return {target: spec[i] for target, spec in COLUMNS.items()}


def to_silver(bronze: DataFrame, dataset: str) -> DataFrame:
    """Bronze rows in the shared layout, plus flags and `reject_reason` (NULL = good row)."""
    columns = [
        (F.col(src) if src else F.lit(None)).cast(COLUMNS[target][0]).alias(target)
        for target, src in source_columns(dataset).items()
    ]
    df = bronze.select(
        *columns,
        "_source_file",
        F.col("_ingested_at").alias("_bronze_ingested_at"),
        F.lit(dataset).alias("dataset"),
        "year_month",
    ).withColumns(
        {
            "pickup_date": F.expr("to_date(pickup_at)"),
            "duration_seconds": F.expr("timestampdiff(SECOND, pickup_at, dropoff_at)"),
        }
    )
    reason = "CASE " + " ".join(f"WHEN {sql} THEN '{name}'" for name, sql in REJECT_RULES) + " END"
    return df.withColumns(
        {name: F.expr(f"coalesce({sql}, false)") for name, sql in FLAGS.items()}
        | {"reject_reason": F.expr(reason)}
    )
