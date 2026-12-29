"""Writes tiny parquet files that look like TLC downloads."""

from datetime import datetime

import pyarrow as pa
import pyarrow.fs
import pyarrow.parquet as pq

from src.bronze.schemas import BRONZE_SCHEMAS

_VALUES = {
    "bigint": (1, pa.int64()),
    "double": (2.5, pa.float64()),
    "string": ("N", pa.string()),
    "timestamp_ntz": (datetime(2024, 1, 5, 23, 30), pa.timestamp("us")),
}


def write_raw(cfg, dataset, ym, rows=3, **overrides):
    """Write one month. overrides: column=(value or list of values, type); None leaves it out."""
    data = {}

    def add(name, spec):
        value, arrow_type = spec
        data[name] = pa.array(value if isinstance(value, list) else [value] * rows, arrow_type)

    for name, bronze_type in BRONZE_SCHEMAS[dataset].items():
        spec = overrides.pop(name, _VALUES[bronze_type])
        if spec is not None:
            add(name, spec)
    for name, spec in overrides.items():
        add(name, spec)
    folder = f"{cfg.raw_root}/{dataset}"
    pa.fs.LocalFileSystem().create_dir(folder)
    pq.write_table(pa.table(data), f"{folder}/{dataset}_tripdata_{ym}.parquet")
