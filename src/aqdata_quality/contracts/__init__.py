"""Dataset contracts, rules and schema utilities."""
from .contract import (
    ColumnSpec,
    ContractRegistry,
    ContractReport,
    DatasetContract,
)
from .migration import ContractMigrator, MigrationReport
from .rules import RuleConfig, RuleOverride
from .schema import SchemaDiff, diff_schema, load_canonical_schema, normalize_frame, schema_id
from .spec import (
    MIN1_BARS,
    MIN30_ADJ,
    MIN30_BARS,
    PRESETS,
    STOCK_DAILY,
    TICK_TDX,
    DatasetSpec,
)

__all__ = [
    "ColumnSpec",
    "ContractRegistry",
    "ContractReport",
    "DatasetContract",
    "ContractMigrator",
    "MigrationReport",
    "RuleConfig",
    "RuleOverride",
    "DatasetSpec",
    "STOCK_DAILY",
    "TICK_TDX",
    "MIN1_BARS",
    "MIN30_BARS",
    "MIN30_ADJ",
    "PRESETS",
    "SchemaDiff",
    "schema_id",
    "diff_schema",
    "normalize_frame",
    "load_canonical_schema",
]
