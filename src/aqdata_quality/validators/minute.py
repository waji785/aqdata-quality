"""Minute bar validation."""
from __future__ import annotations

import numpy as np
import pandas as pd

from ..contracts.rules import RuleConfig
from ..contracts.spec import MIN1_BARS, DatasetSpec
from .models import QualityReport


def _samples(index, values, n: int = 5) -> list[str]:
    out = []
    for i in list(index)[:n]:
        try:
            out.append(f"{i}={values.loc[i]}")
        except Exception:
            out.append(str(i))
    return out


def _finish(report: QualityReport, rules: RuleConfig | None) -> QualityReport:
    if rules is not None:
        rules.apply(report)
    return report


def check_minute_frame(
    df: pd.DataFrame,
    code: str = "",
    spec: DatasetSpec = MIN1_BARS,
    expected_dates=None,
    traded_dates=None,
    partial_fatal_ratio: float = 0.5,
    rules: RuleConfig | None = None,
) -> QualityReport:
    """Validate minute bars for one stock partition."""
    report = QualityReport(dataset=spec.name, partition=code, path=code, source="minute")
    if df is None or len(df) == 0:
        report.add("empty_frame", "fatal", 1, "DataFrame is empty")
        if expected_dates:
            report.add(
                "missing_minute_dates",
                "warning",
                len(expected_dates),
                "no bars in expected window",
                list(expected_dates)[:10],
            )
        return _finish(report, rules)

    report.rows = int(len(df))
    missing = [c for c in spec.required_cols if c not in df.columns]
    if missing:
        report.add(
            "missing_columns",
            "fatal",
            len(missing),
            "missing required columns: " + ",".join(missing),
        )
        return _finish(report, rules)

    dates = pd.to_datetime(df[spec.date_col], errors="coerce")
    bad_dates = dates.isna()
    if bad_dates.any():
        report.add(
            "invalid_date",
            "fatal",
            int(bad_dates.sum()),
            "date cannot be parsed",
            _samples(df.index[bad_dates], df[spec.date_col]),
        )

    times = df["Time"].astype(str).str.zfill(4)
    key = dates.dt.strftime("%Y-%m-%d") + "|" + times
    duplicated = key.duplicated(keep=False)
    if duplicated.any():
        report.add(
            "duplicate_bar_time",
            "fatal",
            int(duplicated.sum()),
            "duplicate Date+Time",
            _samples(df.index[duplicated], key[duplicated]),
        )
    if dates.notna().any() and not dates.is_monotonic_increasing:
        report.add("date_not_sorted", "warning", 1, "Date is not ascending")

    counts = dates.dropna().dt.strftime("%Y-%m-%d").value_counts().sort_index()
    report.metrics["date_min"] = counts.index.min() if len(counts) else ""
    report.metrics["date_max"] = counts.index.max() if len(counts) else ""
    report.metrics["bars_per_day"] = int(spec.bars_per_day)

    checked_counts = counts
    if traded_dates is not None:
        valid_days = set(str(x) for x in traded_dates)
        checked_counts = counts[counts.index.isin(valid_days)]

    if spec.bars_per_day:
        partial = checked_counts[checked_counts < spec.bars_per_day]
        if len(partial):
            severe = partial[partial < spec.bars_per_day * partial_fatal_ratio]
            if len(severe):
                report.add(
                    "partial_day",
                    "fatal",
                    len(severe),
                    f"bars/day below {partial_fatal_ratio:.0%} of {spec.bars_per_day}",
                    [f"{d}={n}" for d, n in severe.items()],
                )
            mild = partial[partial >= spec.bars_per_day * partial_fatal_ratio]
            if len(mild):
                report.add(
                    "partial_day",
                    "warning",
                    len(mild),
                    f"bars/day below {spec.bars_per_day}",
                    [f"{d}={n}" for d, n in mild.items()],
                )

    if expected_dates:
        present = set(checked_counts.index)
        missing_days = [str(d) for d in expected_dates if str(d) not in present]
        if missing_days:
            report.add(
                "missing_minute_dates",
                "warning",
                len(missing_days),
                "missing expected trading days",
                missing_days[:10],
            )

    num = {}
    for col in ("open", "high", "low", "close", "vol", "adj_factor"):
        if col in df.columns:
            num[col] = pd.to_numeric(df[col], errors="coerce")
    open_, high, low, close = (num.get(c) for c in ("open", "high", "low", "close"))
    if all(x is not None for x in (open_, high, low, close)):
        valid = open_.notna() & high.notna() & low.notna() & close.notna()
        checks = [
            ("high_inconsistent", valid & (high + 1e-6 < np.maximum(np.maximum(open_, close), low)),
             "High < max(Open,Close,Low)"),
            ("low_inconsistent", valid & (low - 1e-6 > np.minimum(np.minimum(open_, close), high)),
             "Low > min(Open,Close,High)"),
            ("high_lt_low", valid & (high + 1e-6 < low), "High < Low"),
        ]
        for name, mask, detail in checks:
            if mask.any():
                report.add(
                    name,
                    "fatal",
                    int(mask.sum()),
                    detail,
                    _samples(df.index[mask], df.loc[mask, "Time"]),
                )

    for col in ("open", "high", "low", "close"):
        x = num.get(col)
        if x is None:
            continue
        bad = x.notna() & (x <= 0)
        if bad.any():
            report.add(
                "nonpositive_" + col,
                "fatal",
                int(bad.sum()),
                f"{col} <= 0",
                _samples(df.index[bad], x[bad]),
            )

    if "vol" in num:
        vol = num["vol"]
        negative = vol.notna() & (vol < 0)
        if negative.any():
            report.add(
                "negative_volume",
                "fatal",
                int(negative.sum()),
                "vol < 0",
                _samples(df.index[negative], vol[negative]),
            )
        nulls = vol.isna()
        if nulls.any():
            report.add("null_volume", "warning", int(nulls.sum()), "vol is null")

    if "adj_factor" in num:
        adj = num["adj_factor"]
        bad_adj = adj.notna() & (adj <= 0)
        if bad_adj.any():
            report.add(
                "nonpositive_adj_factor",
                "fatal",
                int(bad_adj.sum()),
                "adj_factor <= 0",
                _samples(df.index[bad_adj], adj[bad_adj]),
            )

    return _finish(report, rules)
