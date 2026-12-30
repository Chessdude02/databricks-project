"""Pipeline settings, read once from environment variables.

Every setting has a safe local default, so the pipeline runs on a laptop with no
setup. Cloud runs override these through environment variables. Secrets are never
read here: storage credentials are handled by the Spark/Azure auth layer.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def _env_float(name: str, default: float) -> float:
    return float(_env(name, str(default)))


def _env_int(name: str, default: int) -> int:
    return int(_env(name, str(default)))


@dataclass(frozen=True)
class Config:
    """All pipeline settings. See docs/execution.md 'Configuration reference'."""

    env: str = "local"  # "local" or "azure"
    lake_root: str = "lake"  # root folder/URI for bronze/silver/gold/checkpoints
    raw_root: str = "data/raw"  # where downloaded TLC parquet files are kept
    spark_master: str = "local[*]"
    # In local mode the driver does all the work, so this is Spark's whole heap. 14g goes with
    # all 10 cores (D-17, config L); 4g ran out of memory with 10 threads on 2026-12-29.
    driver_memory: str = "14g"
    shuffle_partitions: int = 8
    # Above 0, a task may keep this many partition files open, and Spark skips the sort before
    # a partitioned write (it still sorts if a task meets more partitions). 0 = always sort. D-32.
    max_concurrent_writers: int = 8
    parquet_codec: str = "snappy"
    # Describes the compute for benchmark logging. Not used to create compute.
    cluster_config: str = "local"
    optimization_variant: str = "baseline"
    node_type: str = "local"
    workers: int = 0
    total_vcpus: int = field(default_factory=lambda: os.cpu_count() or 1)
    # Prices used only when Azure Cost Management numbers are not available.
    vm_price_per_hour: float = 0.0
    dbu_price_per_hour: float = 0.0
    results_csv: str = "benchmarks/results.csv"

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            env=_env("PIPELINE_ENV", "local"),
            lake_root=_env("LAKE_ROOT", "lake"),
            raw_root=_env("RAW_ROOT", "data/raw"),
            spark_master=_env("SPARK_MASTER", "local[*]"),
            driver_memory=_env("DRIVER_MEMORY", "14g"),
            shuffle_partitions=_env_int("SHUFFLE_PARTITIONS", 8),
            max_concurrent_writers=_env_int("MAX_CONCURRENT_WRITERS", 8),
            parquet_codec=_env("PARQUET_CODEC", "snappy"),
            optimization_variant=_env("OPTIMIZATION_VARIANT", "baseline"),
            cluster_config=_env("CLUSTER_CONFIG", "local"),
            node_type=_env("NODE_TYPE", "local"),
            workers=_env_int("WORKERS", 0),
            total_vcpus=_env_int("TOTAL_VCPUS", os.cpu_count() or 1),
            vm_price_per_hour=_env_float("VM_PRICE_PER_HOUR", 0.0),
            dbu_price_per_hour=_env_float("DBU_PRICE_PER_HOUR", 0.0),
            results_csv=_env("RESULTS_CSV", "benchmarks/results.csv"),
        )
