"""Check that bronze holds the same VALUES as the raw files, not only the same row counts.

For every raw column: row count, non-null count, min, max and sum (text columns: count of
each distinct value). Computed with pyarrow, so it does not reuse the Spark code it checks.
Also prints bronze file counts and sizes, and trips whose pickup is outside the file's month.

Usage: python scripts/verify_bronze.py [--datasets yellow fhvhv green]   (after bronze ingest)
"""

from __future__ import annotations

import argparse
import math
import sys
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import unquote, urlparse

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.bronze.ingest import DEFAULT_DATASETS, list_raw_files  # noqa: E402
from src.bronze.schemas import BRONZE_SCHEMAS  # noqa: E402
from src.common.config import Config  # noqa: E402
from src.common.paths import LakePaths  # noqa: E402
from src.common.spark import get_spark  # noqa: E402

US = pa.timestamp("us")


def column_stats(col: pa.ChunkedArray) -> tuple:
    """Values that must be equal before and after the load, whatever the column type."""
    counts = (len(col), len(col) - col.null_count)
    if counts[1] == 0:
        return counts
    if pa.types.is_string(col.type) or pa.types.is_large_string(col.type):
        values = pc.value_counts(col.drop_null().cast(pa.large_string())).to_pylist()
        return (*counts, tuple(sorted((v["values"], v["counts"]) for v in values)))
    if pa.types.is_timestamp(col.type):
        # Whole seconds: the sum of microseconds would overflow int64.
        col = pc.divide(col.cast(US).cast(pa.int64()), 1_000_000)
    else:
        col = col.cast(pa.float64())
    return (*counts, pc.min(col).as_py(), pc.max(col).as_py(), pc.sum(col).as_py())


def same(a: tuple, b: tuple) -> bool:
    """Equal; float sums may differ in the last digits because rows are added in another order."""
    return len(a) == len(b) and all(
        x == y or (isinstance(x, float) and math.isclose(x, y, rel_tol=1e-9))
        for x, y in zip(a, b, strict=True)
    )


def outside_month(pickup: pa.ChunkedArray, year_month: str) -> int:
    start = datetime.strptime(year_month, "%Y-%m")
    end = (start + timedelta(days=32)).replace(day=1)
    ts = pickup.cast(US)
    outside = pc.or_(pc.less(ts, pa.scalar(start, US)), pc.greater_equal(ts, pa.scalar(end, US)))
    return pc.sum(outside).as_py() or 0


def main() -> None:
    ap = argparse.ArgumentParser(description="Compare raw and bronze column by column")
    ap.add_argument("--datasets", nargs="+", default=DEFAULT_DATASETS, choices=list(BRONZE_SCHEMAS))
    args = ap.parse_args()
    cfg = Config.from_env()
    paths = LakePaths.from_config(cfg)
    spark = get_spark("verify_bronze", cfg)

    compared = different = 0
    for raw in list_raw_files(cfg.raw_root, args.datasets):
        table = spark.read.format("delta").load(paths.table("bronze", f"{raw.dataset}_trips"))
        live = table.where(f"year_month = '{raw.year_month}'").inputFiles()
        # inputFiles() lists only files of the current Delta version, as file:// URIs.
        live = [Path(unquote(urlparse(u).path)) for u in live]
        live = [p for p in live if f"year_month={raw.year_month}" in p.parts]
        if not live:
            raise SystemExit(f"{raw.path.name}: not in bronze; run the ingest first")
        source = pq.ParquetFile(raw.path)
        parts = [pq.ParquetFile(p) for p in live]
        names = {n.lower(): n for n in parts[0].schema_arrow.names}
        odd = 0
        for name in source.schema_arrow.names:
            a = source.read([name]).column(0)
            target = names[name.lower()]
            b = pa.chunked_array([c for p in parts for c in p.read([target]).column(0).chunks])
            compared += 1
            before, after = column_stats(a), column_stats(b)
            if not same(before, after):
                different += 1
                print(f"DIFFERENT {raw.path.name} {name}: {before} -> {after}"[:300])
            if name.endswith("pickup_datetime"):
                odd = outside_month(b, raw.year_month)
        size = sum(p.stat().st_size for p in live)
        print(
            f"{raw.path.name}: raw {raw.size_bytes:,} bytes, bronze {size:,} bytes in "
            f"{len(live)} files, pickup outside month: {odd:,}"
        )
    spark.stop()
    print(f"columns compared: {compared}, different: {different}")
    if different:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
