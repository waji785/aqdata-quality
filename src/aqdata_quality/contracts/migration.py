"""Contract-to-contract migration planning and frame migration."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Mapping, Optional

import pandas as pd

from .contract import DatasetContract


@dataclass
class MigrationIssue:
    check: str
    severity: str
    count: int = 0
    detail: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class MigrationReport:
    from_version: str
    to_version: str
    rows_in: int
    rows_out: int
    renamed: Dict[str, str] = field(default_factory=dict)
    added_columns: List[str] = field(default_factory=list)
    added_with_defaults: List[str] = field(default_factory=list)
    removed_columns: List[str] = field(default_factory=list)
    dropped_extra_columns: List[str] = field(default_factory=list)
    casted_columns: List[str] = field(default_factory=list)
    issues: List[MigrationIssue] = field(default_factory=list)

    @property
    def fatal(self) -> bool:
        return any(i.severity == "fatal" for i in self.issues)

    @property
    def status(self) -> str:
        if self.fatal:
            return "fatal"
        if any(i.severity == "warning" for i in self.issues):
            return "warn"
        return "ok"

    def add(self, check: str, severity: str, count: int = 0, detail: str = "") -> None:
        self.issues.append(MigrationIssue(check, severity, int(count), detail))

    def to_dict(self) -> dict:
        return {
            "from_version": self.from_version,
            "to_version": self.to_version,
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "renamed": self.renamed,
            "added_columns": self.added_columns,
            "added_with_defaults": self.added_with_defaults,
            "removed_columns": self.removed_columns,
            "dropped_extra_columns": self.dropped_extra_columns,
            "casted_columns": self.casted_columns,
            "status": self.status,
            "fatal": self.fatal,
            "issues": [i.to_dict() for i in self.issues],
        }


def _cast_series(series: pd.Series, dtype: str) -> pd.Series:
    d = str(dtype).lower()
    if d in ("any", "auto", "*"):
        return series
    if "datetime" in d or d in ("date", "timestamp"):
        return pd.to_datetime(series, errors="raise")
    if d in ("float", "float32", "float64", "double", "number", "numeric"):
        return pd.to_numeric(series, errors="raise").astype("float64")
    if d in ("int", "int32", "int64", "integer"):
        return pd.to_numeric(series, errors="raise").astype("int64")
    if d in ("bool", "boolean"):
        return series.astype(bool)
    if d in ("str", "string", "object", "category"):
        return series.astype("string")
    return series


class ContractMigrator:
    """Plan and apply a migration from one DatasetContract to another."""

    def __init__(self, old_contract: DatasetContract, new_contract: DatasetContract):
        self.old = old_contract
        self.new = new_contract

    def plan(self, renames: Optional[Mapping[str, str]] = None) -> dict:
        renames = dict(renames or {})
        renamed_sources = set(renames.keys())
        mapped_old = {
            renames.get(c.name, c.name): c for c in self.old.columns
        }
        old_effective = set(mapped_old)
        new_cols = set(self.new.column_names)
        added = sorted(new_cols - old_effective)
        removed = sorted(old_effective - new_cols)
        dtype_changes = []
        for col in sorted(old_effective & new_cols):
            old_dtype = mapped_old[col].dtype
            new_dtype = {c.name: c.dtype for c in self.new.columns}[col]
            if old_dtype != new_dtype:
                dtype_changes.append({
                    "column": col, "old": old_dtype, "new": new_dtype,
                })
        required_added = [c for c in added if c in self.new.required()]
        return {
            "from_version": self.old.version,
            "to_version": self.new.version,
            "renames": renames,
            "added_columns": added,
            "required_added": required_added,
            "removed_columns": removed,
            "dtype_changes": dtype_changes,
            "compatible_without_changes": not added and not removed and not dtype_changes,
            "renamed_sources": sorted(renamed_sources),
        }

    def migrate(
        self,
        df: pd.DataFrame,
        *,
        renames: Optional[Mapping[str, str]] = None,
        defaults: Optional[Mapping[str, Any]] = None,
        allow_drop: bool = False,
        cast_dtypes: bool = True,
        drop_extra: bool = True,
    ) -> tuple[pd.DataFrame, MigrationReport]:
        renames = dict(renames or {})
        defaults = dict(defaults or {})
        out = df.copy()
        report = MigrationReport(
            from_version=self.old.version,
            to_version=self.new.version,
            rows_in=int(len(df)),
            rows_out=int(len(df)),
        )
        # 1. Renames.
        for src, dst in renames.items():
            if src not in out.columns:
                report.add("rename_source_missing", "fatal", 1, f"{src!r} not in frame")
                continue
            if dst in out.columns and dst != src:
                report.add("rename_target_exists", "fatal", 1, f"{dst!r} already exists")
                continue
            out = out.rename(columns={src: dst})
            report.renamed[src] = dst

        if report.fatal:
            report.rows_out = int(len(out))
            return out, report

        new_names = list(self.new.column_names)
        new_set = set(new_names)
        old_effective = {renames.get(c.name, c.name) for c in self.old.columns}
        # 2. Removed columns.
        removed = [c for c in out.columns if c in old_effective and c not in new_set]
        if removed:
            report.removed_columns = sorted(removed)
            if not allow_drop:
                report.add(
                    "removed_columns_not_allowed", "fatal", len(removed),
                    "columns removed by new contract: " + ",".join(sorted(removed)),
                )
            else:
                out = out.drop(columns=removed)

        # 3. Unknown / extra columns.
        extra = [c for c in out.columns if c not in old_effective and c not in new_set]
        if extra and drop_extra:
            out = out.drop(columns=extra)
            report.dropped_extra_columns = sorted(extra)
        elif extra:
            report.add("extra_columns_retained", "warning", len(extra),
                       "extra columns not in old or new contract")

        # 4. Added columns.
        for spec in self.new.columns:
            if spec.name in out.columns:
                continue
            if spec.name in defaults:
                value = defaults[spec.name]
                out[spec.name] = value
                report.added_with_defaults.append(spec.name)
            elif spec.name in self.new.required():
                report.add(
                    "missing_required_column", "fatal", 1,
                    f"required new column {spec.name!r} has no default",
                )
                continue
            else:
                out[spec.name] = pd.NA
            report.added_columns.append(spec.name)

        # 5. Dtype migration.
        if cast_dtypes:
            for spec in self.new.columns:
                if spec.name not in out.columns:
                    continue
                actual = out[spec.name]
                try:
                    converted = _cast_series(actual, spec.dtype)
                    out[spec.name] = converted
                    report.casted_columns.append(spec.name)
                except Exception as exc:
                    report.add(
                        "dtype_cast_failed", "fatal", 1,
                        f"{spec.name} -> {spec.dtype}: {type(exc).__name__}: {str(exc)[:120]}",
                    )

        if not report.fatal:
            ordered = [c for c in new_names if c in out.columns]
            remaining = [c for c in out.columns if c not in ordered]
            out = out[ordered + remaining]
            contract_report = self.new.validate_frame(out, allow_extra=not drop_extra)
            for issue in contract_report.issues:
                if issue.severity in ("fatal", "warning"):
                    report.add(issue.check, issue.severity, issue.count, issue.detail)
        report.rows_out = int(len(out))
        return out, report
