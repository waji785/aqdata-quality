"""Dataset contracts for common A-share market data frequencies."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Tuple


@dataclass(frozen=True)
class DatasetSpec:
    """Declarative contract for one dataset.

    ``required_cols`` are the minimum columns needed by downstream consumers.
    ``bars_per_day`` is only meaningful for intraday bar datasets.
    """

    name: str
    keys: Tuple[str, ...]
    required_cols: Tuple[str, ...]
    date_col: str = "Date"
    frequency: str = "1d"
    bars_per_day: int = 0
    description: str = ""


STOCK_DAILY = DatasetSpec(
    name="stock_daily",
    keys=("Date",),
    required_cols=("Date", "Open", "High", "Low", "Close", "PreClose", "Volume"),
    date_col="Date",
    frequency="1d",
    description="Per-stock daily OHLCV and derived features",
)

TICK_TDX = DatasetSpec(
    name="tick_tdx",
    keys=("code", "date"),
    required_cols=("code", "date", "time", "price", "vol", "buyorsell"),
    date_col="date",
    frequency="tick",
    description="Level-1 tick trades",
)

MIN1_BARS = DatasetSpec(
    name="min1_bars",
    keys=("Date", "Time"),
    required_cols=("Date", "Time", "open", "high", "low", "close", "vol"),
    date_col="Date",
    frequency="1min",
    bars_per_day=240,
    description="One-minute bars",
)

MIN30_BARS = DatasetSpec(
    name="min30_bars",
    keys=("Date", "Time"),
    required_cols=("Date", "Time", "open", "high", "low", "close", "vol"),
    date_col="Date",
    frequency="30min",
    bars_per_day=8,
    description="Thirty-minute bars",
)

MIN30_ADJ = DatasetSpec(
    name="min30_adj",
    keys=("Date", "Time"),
    required_cols=("Date", "Time", "open", "high", "low", "close", "vol", "adj_factor"),
    date_col="Date",
    frequency="30min",
    bars_per_day=8,
    description="Adjusted thirty-minute bars",
)

PRESETS = {
    "stock_daily": STOCK_DAILY,
    "tick_tdx": TICK_TDX,
    "min1_bars": MIN1_BARS,
    "min30_bars": MIN30_BARS,
    "min30_adj": MIN30_ADJ,
}
