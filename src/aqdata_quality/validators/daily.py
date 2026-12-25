"""Daily bar validation."""
from __future__ import annotations

import numpy as np
import pandas as pd

from ..contracts.rules import RuleConfig
from ..contracts.spec import STOCK_DAILY, DatasetSpec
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


def check_daily_frame(
    df: pd.DataFrame,
    code: str = "",
    spec: DatasetSpec = STOCK_DAILY,
    max_abs_return: float = 0.5,
    allowed_extreme_dates=None,
    rules: RuleConfig | None = None,
) -> QualityReport:
    """Validate one stock's daily frame without mutating or repairing it."""
    report = QualityReport(
        dataset=spec.name,
        partition=code,
        rows=0,
        path=code,
        source="daily",
    )
    if df is None or len(df) == 0:
        report.add("empty_frame", "fatal", 1, "DataFrame is empty")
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
    else:
        duplicated = dates.duplicated(keep=False)
        if duplicated.any():
            report.add(
                "duplicate_date",
                "fatal",
                int(duplicated.sum()),
                "duplicate Date",
                _samples(df.index[duplicated], dates[duplicated].dt.strftime("%Y-%m-%d")),
            )
        if not dates.is_monotonic_increasing:
            report.add("date_not_sorted", "warning", 1, "Date is not ascending")
        report.metrics["date_min"] = dates.min().strftime("%Y-%m-%d")
        report.metrics["date_max"] = dates.max().strftime("%Y-%m-%d")

    num = {}
    for col in ("Open", "High", "Low", "Close", "PreClose", "Volume", "Amount"):
        if col in df.columns:
            num[col] = pd.to_numeric(df[col], errors="coerce")

    for col in ("Open", "High", "Low", "Close", "PreClose"):
        x = num.get(col)
        if x is None:
            continue
        nonpositive = x.notna() & (x <= 0)
        if nonpositive.any():
            report.add(
                "nonpositive_" + col.lower(),
                "fatal",
                int(nonpositive.sum()),
                f"{col} <= 0",
                _samples(df.index[nonpositive], x[nonpositive]),
            )

    if "Volume" in num:
        volume = num["Volume"]
        negative = volume.notna() & (volume < 0)
        if negative.any():
            report.add(
                "negative_volume",
                "fatal",
                int(negative.sum()),
                "Volume < 0",
                _samples(df.index[negative], volume[negative]),
            )
        nulls = volume.isna()
        if nulls.any():
            report.add("null_volume", "warning", int(nulls.sum()), "Volume is null")

    if "Amount" in num:
        amount = num["Amount"]
        negative = amount.notna() & (amount < 0)
        if negative.any():
            report.add(
                "negative_amount",
                "fatal",
                int(negative.sum()),
                "Amount < 0",
                _samples(df.index[negative], amount[negative]),
            )
        nulls = amount.isna()
        if nulls.any():
            report.add("null_amount", "warning", int(nulls.sum()), "Amount is null")

    open_, high, low, close = (num.get(c) for c in ("Open", "High", "Low", "Close"))
    if all(x is not None for x in (open_, high, low, close)):
        valid = open_.notna() & high.notna() & low.notna() & close.notna()
        if valid.any():
            high_bad = valid & (high + 1e-6 < np.maximum(np.maximum(open_, close), low))
            low_bad = valid & (low - 1e-6 > np.minimum(np.minimum(open_, close), high))
            hl_bad = valid & (high + 1e-6 < low)
            if high_bad.any():
                report.add(
                    "high_inconsistent",
                    "fatal",
                    int(high_bad.sum()),
                    "High < max(Open,Close,Low)",
                    _samples(df.index[high_bad], high[high_bad]),
                )
            if low_bad.any():
                report.add(
                    "low_inconsistent",
                    "fatal",
                    int(low_bad.sum()),
                    "Low > min(Open,Close,High)",
                    _samples(df.index[low_bad], low[low_bad]),
                )
            if hl_bad.any():
                report.add(
                    "high_lt_low",
                    "fatal",
                    int(hl_bad.sum()),
                    "High < Low",
                    _samples(df.index[hl_bad], high[hl_bad]),
                )

            pre_close = num.get("PreClose")
            if pre_close is not None:
                ret = (close / pre_close.replace(0, np.nan) - 1.0).replace(
                    [np.inf, -np.inf], np.nan
                )
                extreme = ret.notna() & (ret.abs() > max_abs_return)
                if allowed_extreme_dates:
                    allow = pd.to_datetime(list(allowed_extreme_dates), errors="coerce")
                    extreme = extreme & ~dates.dt.normalize().isin(allow)
                if extreme.any():
                    report.add(
                        "extreme_return",
                        "warning",
                        int(extreme.sum()),
                        f"|Close/PreClose-1| > {max_abs_return:.0%}",
                        _samples(df.index[extreme], ret[extreme].round(4)),
                    )

    return _finish(report, rules)
