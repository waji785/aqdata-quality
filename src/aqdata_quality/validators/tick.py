"""Tick dataset validation."""
from __future__ import annotations

from typing import Sequence

import pandas as pd
import pyarrow.parquet as pq

from ..contracts.rules import RuleConfig
from ..contracts.spec import TICK_TDX, DatasetSpec
from .models import QualityReport


def _finish(report: QualityReport, rules: RuleConfig | None) -> QualityReport:
    if rules is not None:
        rules.apply(report)
    return report


def check_tick_frame(
    df: pd.DataFrame,
    expected_dates: Sequence[str],
    universe_size: int,
    spec: DatasetSpec = TICK_TDX,
    min_rows_per_day: int = 100,
    min_codes_ratio: float = 0.80,
    hard_min_ratio: float = 0.50,
    rules: RuleConfig | None = None,
) -> QualityReport:
    """Check tick coverage by expected date and universe size."""
    report = QualityReport(dataset=spec.name, rows=0, source="tick")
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

    dates = pd.to_datetime(df[spec.date_col], errors="coerce").dt.strftime("%Y-%m-%d")
    codes = df["code"].astype(str)
    agg = (
        pd.DataFrame({"date": dates, "code": codes})
        .dropna(subset=["date"])
        .groupby("date", dropna=False)
        .agg(rows=("code", "size"), codes=("code", "nunique"))
        .reset_index()
    )
    got = {str(r["date"]): (int(r["rows"]), int(r["codes"])) for _, r in agg.iterrows()}
    expected = sorted({str(pd.Timestamp(d).date()) for d in expected_dates})
    missing_days = [d for d in expected if d not in got or got[d][0] <= 0]
    if missing_days:
        report.add(
            "missing_tick_dates",
            "fatal",
            len(missing_days),
            "missing trading days: " + ",".join(missing_days[:10]),
            missing_days,
        )

    min_codes = max(1, int(universe_size * min_codes_ratio))
    hard_min = max(1, int(universe_size * hard_min_ratio))
    low_rows, low_codes, hard_low = [], [], []
    for day in expected:
        if day not in got:
            continue
        n_rows, n_codes = got[day]
        if 0 < n_rows < min_rows_per_day:
            low_rows.append(f"{day} rows={n_rows}")
        if n_codes < min_codes:
            low_codes.append(f"{day} codes={n_codes}")
        if n_codes < hard_min:
            hard_low.append(f"{day} codes={n_codes}")
    if low_rows:
        report.add(
            "tick_low_rows",
            "fatal",
            len(low_rows),
            f"daily tick rows below {min_rows_per_day}",
            low_rows,
        )
    if hard_low:
        report.add(
            "tick_low_codes",
            "fatal",
            len(hard_low),
            f"daily codes below {hard_min_ratio:.0%} of universe",
            hard_low,
        )
    elif low_codes:
        report.add(
            "tick_low_codes",
            "warning",
            len(low_codes),
            f"daily codes below {min_codes_ratio:.0%} of universe",
            low_codes,
        )
    report.metrics.update({
        "universe_size": int(universe_size),
        "expected_dates": len(expected),
        "missing_dates": len(missing_days),
        "min_codes_threshold": min_codes,
    })
    return _finish(report, rules)


def check_tick_parquet(
    path: str,
    expected_dates: Sequence[str],
    universe_size: int,
    spec: DatasetSpec = TICK_TDX,
    rules: RuleConfig | None = None,
) -> QualityReport:
    """Read only the columns needed for tick coverage validation."""
    try:
        table = pq.read_table(path, columns=["code", spec.date_col])
    except Exception as exc:
        report = QualityReport(dataset=spec.name, path=path, source="tick")
        report.add("unreadable_parquet", "fatal", 1, str(exc)[:200])
        return _finish(report, rules)
    return check_tick_frame(table.to_pandas(), expected_dates, universe_size, spec=spec, rules=rules)
