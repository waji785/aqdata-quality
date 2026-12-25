"""Optional analytical backends."""
from .duckdb_scan import (
    duckdb_available,
    partition_summary_duckdb,
    scan_daily_parquet_duckdb,
)

__all__ = [
    "duckdb_available",
    "scan_daily_parquet_duckdb",
    "partition_summary_duckdb",
]
