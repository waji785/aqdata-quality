"""Structured cleaning reports."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, List


@dataclass
class ColumnCleanStat:
    column: str
    semantic: str
    method: str
    rows: int
    missing_before: int = 0
    nonfinite_before: int = 0
    nonfinite_fixed: int = 0
    missing_after: int = 0
    na_flag_added: bool = False

    @property
    def na_before_pct(self) -> float:
        return 100.0 * self.missing_before / self.rows if self.rows else 0.0

    @property
    def na_after_pct(self) -> float:
        return 100.0 * self.missing_after / self.rows if self.rows else 0.0

    @property
    def nonfinite_before_pct(self) -> float:
        return 100.0 * self.nonfinite_before / self.rows if self.rows else 0.0

    def to_dict(self) -> dict:
        out = asdict(self)
        out["na_before_pct"] = round(self.na_before_pct, 4)
        out["na_after_pct"] = round(self.na_after_pct, 4)
        out["nonfinite_before_pct"] = round(self.nonfinite_before_pct, 4)
        return out


@dataclass
class CleaningReport:
    rows: int = 0
    columns_scanned: int = 0
    columns_changed: int = 0
    nonfinite_before: int = 0
    nonfinite_fixed: int = 0
    missing_before: int = 0
    missing_after: int = 0
    per_column: List[ColumnCleanStat] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)

    @property
    def na_before_pct(self) -> float:
        cells = self.rows * self.columns_scanned
        return 100.0 * self.missing_before / cells if cells else 0.0

    @property
    def na_after_pct(self) -> float:
        cells = self.rows * self.columns_scanned
        return 100.0 * self.missing_after / cells if cells else 0.0

    def to_dict(self) -> dict:
        return {
            "rows": self.rows,
            "columns_scanned": self.columns_scanned,
            "columns_changed": self.columns_changed,
            "nonfinite_before": self.nonfinite_before,
            "nonfinite_fixed": self.nonfinite_fixed,
            "missing_before": self.missing_before,
            "missing_after": self.missing_after,
            "na_before_pct": round(self.na_before_pct, 4),
            "na_after_pct": round(self.na_after_pct, 4),
            "per_column": [s.to_dict() for s in self.per_column],
            "warnings": list(self.warnings),
        }

    def to_table(self, top: int = 20) -> str:
        lines = [
            f"{'column':32} {'semantic':9} {'before%':>8} {'after%':>8}  method",
            "-" * 78,
        ]
        for stat in sorted(self.per_column, key=lambda s: -s.na_before_pct)[:top]:
            lines.append(
                f"{stat.column[:32]:32} {stat.semantic:9} "
                f"{stat.na_before_pct:8.2f} {stat.na_after_pct:8.2f}  {stat.method}"
            )
        return "\n".join(lines)


def aggregate_reports(reports: List[CleaningReport]) -> CleaningReport:
    """Aggregate per-frame reports for clean_all_dfs."""
    rows = sum(r.rows for r in reports)
    merged: dict[str, ColumnCleanStat] = {}
    warnings: list[str] = []
    for report in reports:
        warnings.extend(report.warnings)
        for stat in report.per_column:
            key = stat.column
            prev = merged.get(key)
            if prev is None:
                merged[key] = ColumnCleanStat(**vars(stat))
            else:
                prev.rows += stat.rows
                prev.missing_before += stat.missing_before
                prev.nonfinite_before += stat.nonfinite_before
                prev.nonfinite_fixed += stat.nonfinite_fixed
                prev.missing_after += stat.missing_after
                prev.na_flag_added = prev.na_flag_added or stat.na_flag_added
                if stat.method not in prev.method.split("+"):
                    if prev.method and stat.method and prev.method != stat.method:
                        prev.method = (
                            prev.method if stat.method in prev.method
                            else stat.method if prev.method in stat.method
                            else prev.method + "+" + stat.method
                        )
    per_column = sorted(merged.values(), key=lambda s: s.column)
    return CleaningReport(
        rows=rows,
        columns_scanned=len(per_column),
        columns_changed=sum(1 for s in per_column if s.method not in ("noop", "skip", "keep")),
        nonfinite_before=sum(s.nonfinite_before for s in per_column),
        nonfinite_fixed=sum(s.nonfinite_fixed for s in per_column),
        missing_before=sum(s.missing_before for s in per_column),
        missing_after=sum(s.missing_after for s in per_column),
        per_column=per_column,
        warnings=warnings,
    )
