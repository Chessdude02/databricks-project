"""Target bronze schema per dataset, and the mapping from a drifted file onto it.

TLC changed column types, names (case only) and column lists over the years (see
docs/00_data_feasibility.md section 3). Each file is mapped on its own, from the
types in its own parquet footer. Anything not listed here stops the load: new drift
must be looked at by a person, never dropped or guessed (D-19).
"""

from __future__ import annotations

from dataclasses import dataclass

_YELLOW = {
    "VendorID": "bigint",
    "tpep_pickup_datetime": "timestamp_ntz",
    "tpep_dropoff_datetime": "timestamp_ntz",
    "passenger_count": "bigint",
    "trip_distance": "double",
    "RatecodeID": "bigint",
    "store_and_fwd_flag": "string",
    "PULocationID": "bigint",
    "DOLocationID": "bigint",
    "payment_type": "bigint",
    "fare_amount": "double",
    "extra": "double",
    "mta_tax": "double",
    "tip_amount": "double",
    "tolls_amount": "double",
    "improvement_surcharge": "double",
    "total_amount": "double",
    "congestion_surcharge": "double",
    "airport_fee": "double",  # "Airport_fee" in files from 2023-02
    "cbd_congestion_fee": "double",  # from 2025-01
    "request_source": "string",  # from 2026-06
}

_FHVHV = {
    "hvfhs_license_num": "string",
    "dispatching_base_num": "string",
    "originating_base_num": "string",
    "request_datetime": "timestamp_ntz",
    "on_scene_datetime": "timestamp_ntz",
    "pickup_datetime": "timestamp_ntz",
    "dropoff_datetime": "timestamp_ntz",
    "PULocationID": "bigint",
    "DOLocationID": "bigint",
    "trip_miles": "double",
    "trip_time": "bigint",
    "base_passenger_fare": "double",
    "tolls": "double",
    "bcf": "double",
    "sales_tax": "double",
    "congestion_surcharge": "double",
    "airport_fee": "double",
    "tips": "double",
    "driver_pay": "double",
    "shared_request_flag": "string",
    "shared_match_flag": "string",
    "access_a_ride_flag": "string",
    "wav_request_flag": "string",
    "wav_match_flag": "string",
    "cbd_congestion_fee": "double",  # from 2025-01
}

# Green is outside the project scope (D-10). It is here only so the Rung 1 drift
# sample can test ID/count columns stored as double.
_GREEN = {
    "VendorID": "bigint",
    "lpep_pickup_datetime": "timestamp_ntz",
    "lpep_dropoff_datetime": "timestamp_ntz",
    "store_and_fwd_flag": "string",
    "RatecodeID": "bigint",
    "PULocationID": "bigint",
    "DOLocationID": "bigint",
    "passenger_count": "bigint",
    "trip_distance": "double",
    "fare_amount": "double",
    "extra": "double",
    "mta_tax": "double",
    "tip_amount": "double",
    "tolls_amount": "double",
    "ehail_fee": "double",
    "improvement_surcharge": "double",
    "total_amount": "double",
    "payment_type": "bigint",
    "trip_type": "bigint",
    "congestion_surcharge": "double",
    "cbd_congestion_fee": "double",
    "request_source": "string",
}

BRONZE_SCHEMAS = {"yellow": _YELLOW, "fhvhv": _FHVHV, "green": _GREEN}

# Columns that must be in every file. The rest were added by TLC over time, so a
# file without them is normal and gets NULL.
OPTIONAL_COLUMNS = {
    "airport_fee",
    "congestion_surcharge",
    "cbd_congestion_fee",
    "request_source",
}

# File type (arrow name, as in docs/data/tlc_schemas.csv) -> bronze types it may become.
# double -> bigint is only safe for whole numbers; ingest checks the values first.
_ALLOWED = {
    "null": {"bigint", "double", "string", "timestamp_ntz"},
    "int32": {"bigint"},
    "int64": {"bigint"},
    "double": {"double", "bigint"},
    "string": {"string"},
    "large_string": {"string"},
    "timestamp[us]": {"timestamp_ntz"},
}


class SchemaDriftError(ValueError):
    """A file does not fit the known bronze schema."""


@dataclass(frozen=True)
class ColumnPlan:
    target: str
    target_type: str
    source: str | None  # None = column not in this file, load NULL
    needs_whole_number_check: bool = False


def plan_columns(dataset: str, file_columns: list[tuple[str, str]]) -> list[ColumnPlan]:
    """Map one file's (name, arrow type) columns onto the bronze schema of `dataset`."""
    target = BRONZE_SCHEMAS[dataset]
    by_lower: dict[str, tuple[str, str]] = {}
    for name, arrow_type in file_columns:
        if name.lower() in by_lower:
            raise SchemaDriftError(f"{dataset}: column {name} appears twice (ignoring case)")
        by_lower[name.lower()] = (name, arrow_type)

    problems = []
    plans = []
    for col, col_type in target.items():
        found = by_lower.pop(col.lower(), None)
        if found is None:
            if col not in OPTIONAL_COLUMNS:
                problems.append(f"missing column {col}")
            plans.append(ColumnPlan(col, col_type, None))
            continue
        name, arrow_type = found
        if col_type not in _ALLOWED.get(arrow_type, set()):
            problems.append(f"{name}: {arrow_type} cannot become {col_type}")
        check = arrow_type == "double" and col_type == "bigint"
        plans.append(ColumnPlan(col, col_type, name, check))
    problems += [f"unknown column {name} ({t})" for name, t in by_lower.values()]
    if problems:
        raise SchemaDriftError(f"{dataset}: " + "; ".join(problems))
    return plans
