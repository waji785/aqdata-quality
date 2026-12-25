"""aqdata-quality: point-in-time data quality and semantic cleaning for A-share data."""

__version__ = "0.5.0"

from .adapters import LocalParquetAdapter
from .alerts import (
    AlertDispatcher,
    AlertRule,
    DurableAlertDispatcher,
    evaluate_history,
    load_alert_rules,
)
from .backends import duckdb_available, partition_summary_duckdb, scan_daily_parquet_duckdb
from .benchmark import run_benchmark
from .cleaning import (
    CleanAllResult,
    CleaningPolicy,
    CleanResult,
    ColumnPolicy,
    clean_all_dfs,
    clean_panel,
    classify_column,
    factor_usage,
    usage_of,
)
from .contracts import (
    ColumnSpec,
    ContractMigrator,
    ContractRegistry,
    DatasetContract,
    DatasetSpec,
    MIN1_BARS,
    MIN30_ADJ,
    MIN30_BARS,
    STOCK_DAILY,
    TICK_TDX,
    RuleConfig,
    RuleOverride,
)
from .freshness import FreshnessChecker, FreshnessSpec
from .incremental import IncrementalQualityGate, IncrementalResult
from .joins import asof_join, bitemporal_asof_join, interval_join
from .lineage import LineageGraph
from .orchestration import ApprovalStore, PipelineDAG, PipelineRunner, Task
from .repair import DeduplicateDateExecutor, RepairRunner
from .reporting.dashboard import write_dashboard
from .reporting.schema_ui import write_schema_ui
from .storage import LakeCatalog, LocalStorage, PartitionedParquetStore, S3Storage
from .service import (
    CronExpression,
    JobService,
    JobStore,
    ScheduleSpec,
    SchedulerRunner,
    default_service,
    make_api_server,
)
from .reporting.history import HistoryStore, sparkline_svg
from .run import RunManifestBuilder
from .validators import (
    MultiSourceReport,
    QualityGate,
    QualityReport,
    detect_outliers,
    reconcile_frames,
    reconcile_multi,
)

__all__ = [
    "__version__",
    "LocalParquetAdapter",
    "DatasetContract",
    "ContractMigrator",
    "ContractRegistry",
    "ColumnSpec",
    "IncrementalQualityGate",
    "IncrementalResult",
    "LineageGraph",
    "DeduplicateDateExecutor",
    "RepairRunner",
    "write_dashboard",
    "write_schema_ui",
    "AlertRule",
    "AlertDispatcher",
    "evaluate_history",
    "load_alert_rules",
    "run_benchmark",
    "PipelineDAG",
    "PipelineRunner",
    "ApprovalStore",
    "Task",
    "PartitionedParquetStore",
    "LocalStorage",
    "S3Storage",
    "detect_outliers",
    "reconcile_frames",
    "duckdb_available",
    "scan_daily_parquet_duckdb",
    "partition_summary_duckdb",
    "RuleConfig",
    "RuleOverride",
    "asof_join",
    "bitemporal_asof_join",
    "interval_join",
    "RunManifestBuilder",
    "HistoryStore",
    "sparkline_svg",
    "DatasetSpec",
    "STOCK_DAILY",
    "TICK_TDX",
    "MIN1_BARS",
    "MIN30_BARS",
    "MIN30_ADJ",
    "QualityGate",
    "QualityReport",
    "CleaningPolicy",
    "ColumnPolicy",
    "CleanResult",
    "CleanAllResult",
    "clean_panel",
    "clean_all_dfs",
    "classify_column",
    "usage_of",
    "factor_usage",
    "FreshnessSpec",
    "FreshnessChecker",
]
