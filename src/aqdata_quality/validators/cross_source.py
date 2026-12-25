"""Cross-source reconciliation rules (source A vs source B)."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Dict, List, Mapping, Optional, Sequence

import pandas as pd


@dataclass
class ReconciliationIssue:
    check: str
    severity: str
    count: int = 0
    detail: str = ""
    samples: List[dict] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class ReconciliationReport:
    left_name: str
    right_name: str
    keys: List[str]
    value_columns: List[str]
    left_rows: int
    right_rows: int
    matched_rows: int
    left_only: int
    right_only: int
    issues: List[ReconciliationIssue] = field(default_factory=list)
    metrics: dict = field(default_factory=dict)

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

    def add(self, check: str, severity: str, count: int = 0,
            detail: str = "", samples: Optional[List[dict]] = None) -> None:
        self.issues.append(ReconciliationIssue(
            check=check, severity=severity, count=int(count),
            detail=detail, samples=list(samples or [])[:10],
        ))

    def to_dict(self) -> dict:
        return {
            "left": self.left_name,
            "right": self.right_name,
            "keys": self.keys,
            "value_columns": self.value_columns,
            "left_rows": self.left_rows,
            "right_rows": self.right_rows,
            "matched_rows": self.matched_rows,
            "left_only": self.left_only,
            "right_only": self.right_only,
            "status": self.status,
            "fatal": self.fatal,
            "issues": [i.to_dict() for i in self.issues],
            "metrics": self.metrics,
        }


def reconcile_frames(
    left: pd.DataFrame,
    right: pd.DataFrame,
    *,
    keys: Sequence[str],
    value_columns: Sequence[str],
    abs_tol: float = 0.0,
    rel_tol: float = 0.0,
    left_name: str = "left",
    right_name: str = "right",
    mismatch_severity: str = "fatal",
) -> ReconciliationReport:
    """Outer-join two frames on keys and compare numeric value columns.

    A mismatch is recorded when::

        abs(a - b) > abs_tol + rel_tol * max(abs(a), abs(b))
    """
    keys = list(keys)
    value_columns = list(value_columns)
    for name, frame in ((left_name, left), (right_name, right)):
        missing = [c for c in keys + value_columns if c not in frame.columns]
        if missing:
            raise ValueError(f"{name} missing columns: {missing}")
    report = ReconciliationReport(
        left_name=left_name, right_name=right_name,
        keys=keys, value_columns=value_columns,
        left_rows=len(left), right_rows=len(right), matched_rows=0,
        left_only=0, right_only=0,
    )
    l = left[keys + value_columns].copy()
    r = right[keys + value_columns].copy()
    merged = l.merge(r, on=keys, how="outer", suffixes=("__left", "__right"), indicator=True)
    lonly = int((merged["_merge"] == "left_only").sum())
    ronly = int((merged["_merge"] == "right_only").sum())
    matched = merged[merged["_merge"] == "both"].copy()
    report.left_only = lonly
    report.right_only = ronly
    report.matched_rows = int(len(matched))
    if lonly:
        report.add("left_only_rows", "warning", lonly,
                   f"{lonly} rows present only in {left_name}")
    if ronly:
        report.add("right_only_rows", "warning", ronly,
                   f"{ronly} rows present only in {right_name}")

    total_mismatch = 0
    max_abs = 0.0
    max_rel = 0.0
    for col in value_columns:
        lc, rc = col + "__left", col + "__right"
        a = pd.to_numeric(matched[lc], errors="coerce")
        b = pd.to_numeric(matched[rc], errors="coerce")
        both_null = a.isna() & b.isna()
        one_null = a.isna() ^ b.isna()
        if int(one_null.sum()):
            report.add(
                "missing_value_mismatch", "warning", int(one_null.sum()),
                f"{col}: one source is null",
            )
        diff = (a - b).abs()
        denom = pd.concat([a.abs(), b.abs()], axis=1).max(axis=1)
        rel = (diff / denom.replace(0, pd.NA)).fillna(0.0)
        tolerance = float(abs_tol) + float(rel_tol) * denom.fillna(0.0)
        bad = (~both_null) & (~one_null) & (diff > tolerance)
        n_bad = int(bad.sum())
        total_mismatch += n_bad
        col_max_abs = float(diff.max()) if diff.notna().any() else 0.0
        col_max_rel = float(rel[~both_null].max()) if (~both_null).any() else 0.0
        max_abs = max(max_abs, col_max_abs)
        max_rel = max(max_rel, col_max_rel)
        report.metrics[f"max_abs_diff_{col}"] = round(col_max_abs, 8)
        report.metrics[f"max_rel_diff_{col}"] = round(col_max_rel, 8)
        if n_bad:
            samples = []
            for _, row in matched.loc[bad, keys + [lc, rc]].head(5).iterrows():
                samples.append({
                    **{k: str(row[k]) for k in keys},
                    "left": None if pd.isna(row[lc]) else float(row[lc]),
                    "right": None if pd.isna(row[rc]) else float(row[rc]),
                })
            report.add(
                "value_mismatch", mismatch_severity, n_bad,
                f"{col}: {n_bad} matched rows exceed tolerance "
                f"(abs={abs_tol}, rel={rel_tol})",
                samples,
            )
    report.metrics["total_mismatches"] = int(total_mismatch)
    report.metrics["max_abs_diff"] = round(max_abs, 8)
    report.metrics["max_rel_diff"] = round(max_rel, 8)
    return report


def reconcile_aggregate(
    left: pd.DataFrame,
    right: pd.DataFrame,
    *,
    keys: Sequence[str],
    value_col: str,
    agg: str = "sum",
    abs_tol: float = 0.0,
    rel_tol: float = 0.0,
    left_name: str = "left",
    right_name: str = "right",
    mismatch_severity: str = "fatal",
) -> ReconciliationReport:
    """Aggregate both sources by keys then reconcile a single value column."""
    keys = list(keys)
    for name, frame in ((left_name, left), (right_name, right)):
        missing = [c for c in keys + [value_col] if c not in frame.columns]
        if missing:
            raise ValueError(f"{name} missing columns: {missing}")
    l = left.groupby(keys, as_index=False)[value_col].agg(agg)
    r = right.groupby(keys, as_index=False)[value_col].agg(agg)
    return reconcile_frames(
        l, r, keys=keys, value_columns=[value_col],
        abs_tol=abs_tol, rel_tol=rel_tol,
        left_name=left_name, right_name=right_name,
        mismatch_severity=mismatch_severity,
    )


@dataclass
class MultiSourceReport:
    primary_name: str
    vendor_names: List[str]
    keys: List[str]
    value_columns: List[str]
    matched_rows: int
    min_agreement: int
    vendor_reports: Dict[str, ReconciliationReport] = field(default_factory=dict)
    issues: List[ReconciliationIssue] = field(default_factory=list)
    metrics: dict = field(default_factory=dict)

    @property
    def fatal(self) -> bool:
        return (
            any(i.severity == "fatal" for i in self.issues)
            or any(r.fatal for r in self.vendor_reports.values())
        )

    @property
    def status(self) -> str:
        if self.fatal:
            return "fatal"
        if any(i.severity == "warning" for i in self.issues) or any(
            r.status == "warn" for r in self.vendor_reports.values()
        ):
            return "warn"
        return "ok"

    def add(self, check: str, severity: str, count: int = 0,
            detail: str = "", samples: Optional[List[dict]] = None) -> None:
        self.issues.append(ReconciliationIssue(
            check=check, severity=severity, count=int(count),
            detail=detail, samples=list(samples or [])[:10],
        ))

    def to_dict(self) -> dict:
        return {
            "primary": self.primary_name,
            "vendors": self.vendor_names,
            "keys": self.keys,
            "value_columns": self.value_columns,
            "matched_rows": self.matched_rows,
            "min_agreement": self.min_agreement,
            "status": self.status,
            "fatal": self.fatal,
            "issues": [i.to_dict() for i in self.issues],
            "vendor_reports": {k: v.to_dict() for k, v in self.vendor_reports.items()},
            "metrics": self.metrics,
        }


def reconcile_multi(
    primary: pd.DataFrame,
    vendors: Mapping[str, pd.DataFrame],
    *,
    keys: Sequence[str],
    value_columns: Sequence[str],
    abs_tol: float = 0.0,
    rel_tol: float = 0.0,
    primary_name: str = "primary",
    min_agreement: int = 2,
    mismatch_severity: str = "fatal",
    quorum_severity: str = "fatal",
) -> MultiSourceReport:
    """Reconcile one primary source against multiple vendors plus quorum check.

    For each value column and key, the consensus is the median across all
    available sources (primary + vendors). A source is "within tolerance" when
    ``abs(x - median) <= abs_tol + rel_tol * abs(median)``. A row fails quorum
    when fewer than ``min_agreement`` sources are within tolerance.
    """
    keys = list(keys)
    value_columns = list(value_columns)
    vendor_names = list(vendors.keys())
    report = MultiSourceReport(
        primary_name=primary_name,
        vendor_names=vendor_names,
        keys=keys,
        value_columns=value_columns,
        matched_rows=0,
        min_agreement=int(min_agreement),
    )
    all_frames = {primary_name: primary, **dict(vendors)}
    for name, frame in all_frames.items():
        missing = [c for c in keys + value_columns if c not in frame.columns]
        if missing:
            raise ValueError(f"{name} missing columns: {missing}")
    for name, frame in vendors.items():
        report.vendor_reports[name] = reconcile_frames(
            primary, frame, keys=keys, value_columns=value_columns,
            abs_tol=abs_tol, rel_tol=rel_tol,
            left_name=primary_name, right_name=name,
            mismatch_severity=mismatch_severity,
        )
    quorum_failures = 0
    for col in value_columns:
        parts = []
        for name, frame in all_frames.items():
            part = frame[keys + [col]].copy()
            part = part.rename(columns={col: name})
            parts.append(part)
        merged = parts[0]
        for part in parts[1:]:
            merged = merged.merge(part, on=keys, how="outer")
        source_cols = list(all_frames.keys())
        if merged.empty:
            continue
        values = merged[source_cols].apply(pd.to_numeric, errors="coerce")
        consensus = values.median(axis=1)
        tol = float(abs_tol) + float(rel_tol) * consensus.abs()
        within = values.sub(consensus, axis=0).abs().le(tol, axis=0)
        counts = within.sum(axis=1)
        nonnull = values.notna().sum(axis=1)
        bad = (nonnull >= 2) & (counts < int(min_agreement))
        n_bad = int(bad.sum())
        quorum_failures += n_bad
        report.metrics[f"quorum_failures_{col}"] = n_bad
        report.metrics[f"quorum_pass_rate_{col}"] = round(
            1.0 - (n_bad / len(merged)) if len(merged) else 0.0, 6,
        )
        for name in source_cols:
            dev = (values[name].notna()) & (~within[name]) & (consensus.notna())
            report.metrics[f"deviation_count_{name}_{col}"] = int(dev.sum())
        if n_bad:
            samples = []
            for _, row in merged.loc[bad, keys + source_cols].head(5).iterrows():
                samples.append({
                    **{k: str(row[k]) for k in keys},
                    "sources": {
                        c: (None if pd.isna(row[c]) else float(row[c]))
                        for c in source_cols
                    },
                })
            report.add(
                "quorum_not_met", quorum_severity, n_bad,
                f"{col}: {n_bad} keys have fewer than {min_agreement} sources "
                f"within tolerance of the consensus median",
                samples,
            )
    report.matched_rows = int(len(primary.drop_duplicates(keys)))
    report.metrics["quorum_failures"] = int(quorum_failures)
    report.metrics["sources"] = len(all_frames)
    return report
