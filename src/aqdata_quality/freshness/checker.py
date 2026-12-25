"""Freshness checks for derived and reference datasets."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import List, Sequence

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class FreshnessSpec:
    name: str
    path: str | Path
    date_col: str = "Date"
    max_lag_td: int = 3


@dataclass
class FreshnessItem:
    name: str
    path: str
    date_col: str
    last_date: str = ""
    expected_date: str = ""
    lag_td: int | None = None
    max_lag_td: int = 3
    rows: int = 0
    status: str = "missing"  # ok | stale | missing | empty | error
    error: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class FreshnessReport:
    expected_date: str
    items: List[FreshnessItem] = field(default_factory=list)
    stale: List[FreshnessItem] = field(default_factory=list)

    @property
    def status(self) -> str:
        return "warn" if self.stale else "ok"

    def to_dict(self) -> dict:
        return {
            "status": self.status,
            "expected_date": self.expected_date,
            "items": [i.to_dict() for i in self.items],
            "stale": [i.to_dict() for i in self.stale],
        }


def _lag_td(last: pd.Timestamp, expected: pd.Timestamp,
            trading_days: Sequence[str] | None = None) -> int:
    if last >= expected:
        return 0
    if trading_days is not None:
        days = [pd.Timestamp(d).normalize() for d in trading_days]
        return sum(1 for d in days if last < d <= expected)
    days = np.busday_count(
        (last + pd.Timedelta(days=1)).date(),
        (expected + pd.Timedelta(days=1)).date(),
    )
    return int(days)


class FreshnessChecker:
    """Check that parquet datasets are not older than a trading-day SLA."""

    def __init__(self, trading_days: Sequence[str] | None = None):
        self.trading_days = list(trading_days) if trading_days else None

    def check(
        self,
        specs: Sequence[FreshnessSpec],
        expected_date: str | pd.Timestamp,
    ) -> FreshnessReport:
        expected = pd.Timestamp(expected_date).normalize()
        report = FreshnessReport(expected_date=str(expected.date()))
        for spec in specs:
            item = FreshnessItem(
                name=spec.name,
                path=str(spec.path),
                date_col=spec.date_col,
                expected_date=str(expected.date()),
                max_lag_td=int(spec.max_lag_td),
            )
            path = Path(spec.path)
            if not path.exists():
                report.items.append(item)
                report.stale.append(item)
                continue
            try:
                df = pd.read_parquet(path, columns=[spec.date_col])
                item.rows = int(len(df))
                dates = pd.to_datetime(df[spec.date_col], errors="coerce").dropna()
                if not len(dates):
                    item.status = "empty"
                    report.items.append(item)
                    report.stale.append(item)
                    continue
                last = dates.max().normalize()
                item.last_date = str(last.date())
                item.lag_td = _lag_td(last, expected, self.trading_days)
                item.status = "ok" if item.lag_td <= item.max_lag_td else "stale"
            except Exception as exc:
                item.status = "error"
                item.error = f"{type(exc).__name__}: {str(exc)[:160]}"
            report.items.append(item)
            if item.status != "ok":
                report.stale.append(item)
        return report
