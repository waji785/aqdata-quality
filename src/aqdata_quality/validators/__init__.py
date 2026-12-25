"""Dataset validators."""
from .daily import check_daily_frame
from .fast_scan import (
    duckdb_available,
    polars_available,
    scan_daily_parquet,
    scan_daily_path,
)
from .gate import QualityGate
from .statistical import OutlierResult, detect_outliers, detect_outliers_many
from .cross_source import (
    MultiSourceReport,
    ReconciliationReport,
    reconcile_aggregate,
    reconcile_frames,
    reconcile_multi,
)
from .minute import check_minute_frame
from .models import Issue, QualityFatal, QualityReport
from .tick import check_tick_frame, check_tick_parquet

__all__ = [
    "Issue",
    "QualityReport",
    "QualityFatal",
    "QualityGate",
    "check_daily_frame",
    "check_minute_frame",
    "check_tick_frame",
    "check_tick_parquet",
    "polars_available",
    "duckdb_available",
    "scan_daily_parquet",
    "scan_daily_path",
    "OutlierResult",
    "detect_outliers",
    "detect_outliers_many",
    "ReconciliationReport",
    "MultiSourceReport",
    "reconcile_frames",
    "reconcile_aggregate",
    "reconcile_multi",
]
