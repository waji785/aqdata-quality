"""Statistical outlier detection with cross-sectional and PIT rolling modes."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence

import numpy as np
import pandas as pd


@dataclass
class OutlierResult:
    column: str
    method: str
    threshold: float
    window: int
    rows: int
    flagged: int
    flags: pd.Series
    details: Dict[str, Any] = field(default_factory=dict)

    @property
    def rate(self) -> float:
        return float(self.flagged) / float(self.rows) if self.rows else 0.0

    def summary(self) -> dict:
        return {
            "column": self.column,
            "method": self.method,
            "threshold": self.threshold,
            "window": self.window,
            "rows": self.rows,
            "flagged": self.flagged,
            "rate": round(self.rate, 6),
            **self.details,
        }


def _mad(arr) -> float:
    clean = np.asarray(arr, dtype=float)
    clean = clean[~np.isnan(clean)]
    if len(clean) == 0:
        return np.nan
    med = np.median(clean)
    return float(np.median(np.abs(clean - med)))


def _rolling_bounds(values: pd.Series, method: str, window: int,
                    min_obs: int, threshold: float):
    past = values.shift(1)
    roll = past.rolling(window, min_periods=min_obs)
    if method == "zscore":
        center = roll.mean()
        scale = roll.std(ddof=0)
        low = center - threshold * scale
        high = center + threshold * scale
    elif method == "iqr":
        center = roll.median()
        q1 = roll.quantile(0.25)
        q3 = roll.quantile(0.75)
        scale = q3 - q1
        low = q1 - threshold * scale
        high = q3 + threshold * scale
    else:
        center = roll.median()
        scale = roll.apply(_mad, raw=True) * 1.4826
        low = center - threshold * scale
        high = center + threshold * scale
    return center, scale, low, high


def _cross_sectional_bounds(values: pd.Series, groups: Optional[pd.Series],
                            method: str, threshold: float):
    if groups is None:
        grouped = values.groupby(pd.Series(0, index=values.index))
    else:
        grouped = values.groupby(groups)
    counts = grouped.transform("count")
    if method == "zscore":
        center = grouped.transform("mean")
        scale = grouped.transform(lambda x: x.std(ddof=0))
        low = center - threshold * scale
        high = center + threshold * scale
    elif method == "iqr":
        center = grouped.transform("median")
        q1 = grouped.transform(lambda x: x.quantile(0.25))
        q3 = grouped.transform(lambda x: x.quantile(0.75))
        scale = q3 - q1
        low = q1 - threshold * scale
        high = q3 + threshold * scale
    else:
        center = grouped.transform("median")
        scale = grouped.transform(lambda x: _mad(x) * 1.4826)
        low = center - threshold * scale
        high = center + threshold * scale
    return center, scale, low, high, counts


def _size_bucket(df: pd.DataFrame, date_col: str, size_col: str,
                 buckets: int) -> pd.Series:
    vals = pd.to_numeric(df[size_col], errors="coerce")
    if date_col in df.columns:
        dates = pd.to_datetime(df[date_col], errors="coerce").dt.strftime("%Y-%m-%d")
        pct = vals.groupby(dates).rank(method="first", pct=True)
    else:
        pct = vals.rank(method="first", pct=True)
    n = max(1, int(buckets))
    b = np.floor(pct.fillna(0.0) * n).clip(0, n - 1).astype(int).astype(str)
    b[vals.isna()] = "nan"
    return b


def _group_key(df: pd.DataFrame, *, include_date: bool, date_col: str,
               base_group: Optional[str], sector_col: Optional[str],
               size_col: Optional[str], size_buckets: int) -> Optional[pd.Series]:
    parts = []
    if include_date and date_col in df.columns:
        parts.append(pd.to_datetime(df[date_col], errors="coerce").dt.strftime("%Y-%m-%d"))
    if base_group and base_group in df.columns:
        parts.append(df[base_group].astype(str))
    if sector_col and sector_col in df.columns:
        parts.append(df[sector_col].astype(str))
    if size_col and size_col in df.columns:
        parts.append("size=" + _size_bucket(df, date_col, size_col, size_buckets))
    if not parts:
        return None
    out = parts[0].astype(str)
    for p in parts[1:]:
        out = out + "|" + p.astype(str)
    return out


def detect_outliers(
    df: pd.DataFrame,
    column: str,
    *,
    method: str = "mad",
    threshold: float = 3.5,
    window: int = 0,
    min_obs: int = 10,
    date_col: str = "Date",
    group_col: Optional[str] = None,
    sector_col: Optional[str] = None,
    size_col: Optional[str] = None,
    size_buckets: int = 5,
) -> OutlierResult:
    """Detect outliers in a numeric column.

    * ``window == 0``: cross-sectional detection per date (if ``date_col`` is
      present) or globally.
    * ``window > 0``: PIT rolling detection using only past observations
      (shifted by one row) within each ``group_col`` (or the whole frame).

    Methods:

    * ``mad``: median +/- threshold * 1.4826 * MAD;
    * ``zscore``: mean +/- threshold * std;
    * ``iqr``: Tukey fences Q1 - threshold*IQR and Q3 + threshold*IQR.
    """
    if method not in ("mad", "zscore", "iqr"):
        raise ValueError("method must be 'mad', 'zscore' or 'iqr'")
    if column not in df.columns:
        raise ValueError(f"column not found: {column!r}")
    values = pd.to_numeric(df[column], errors="coerce")
    flags = pd.Series(False, index=df.index)
    details: Dict[str, Any] = {
        "non_null": int(values.notna().sum()),
        "samples": [],
        "mode": "rolling" if int(window) > 0 else "cross_sectional",
        "sector_neutral": bool(sector_col),
        "size_neutral": bool(size_col),
        "size_buckets": int(size_buckets) if size_col else 0,
    }
    if not values.notna().any():
        return OutlierResult(column, method, float(threshold), int(window),
                              int(len(df)), 0, flags, details)

    if window and int(window) > 0:
        work = pd.DataFrame({"_v": values, "_pos": np.arange(len(df))})
        work["_date"] = (pd.to_datetime(df[date_col], errors="coerce")
                         if date_col in df.columns else work["_pos"])
        rolling_groups = _group_key(
            df, include_date=False, date_col=date_col, base_group=group_col,
            sector_col=sector_col, size_col=size_col, size_buckets=size_buckets,
        )
        work["_group"] = (rolling_groups.astype(str).to_numpy()
                          if rolling_groups is not None else "all")
        work = work.sort_values(["_group", "_date", "_pos"]).reset_index(drop=True)
        centers = pd.Series(np.nan, index=work.index)
        scales = pd.Series(np.nan, index=work.index)
        lows = pd.Series(np.nan, index=work.index)
        highs = pd.Series(np.nan, index=work.index)
        for _, part in work.groupby("_group", sort=False):
            c, s, lo, hi = _rolling_bounds(
                part["_v"], method, int(window), int(min_obs), float(threshold),
            )
            centers.loc[part.index] = c
            scales.loc[part.index] = s
            lows.loc[part.index] = lo
            highs.loc[part.index] = hi
        work["_center"] = centers
        work["_scale"] = scales
        work["_low"] = lows
        work["_high"] = highs
        check = (
            work["_v"].notna()
            & work["_center"].notna()
            & work["_low"].notna()
            & work["_high"].notna()
        )
        hit = check & ((work["_v"] < work["_low"]) | (work["_v"] > work["_high"]))
        work["_flag"] = hit.fillna(False).astype(bool)
        flag_series = pd.Series(work["_flag"].values, index=work["_pos"]).sort_index()
        flags = pd.Series(flag_series.values, index=df.index)
        for _, row in work[work["_flag"]].head(10).iterrows():
            sample = {
                "index": int(row["_pos"]),
                "value": float(row["_v"]),
                "center": float(row["_center"]),
                "scale": float(row["_scale"]),
                "group": str(row["_group"]),
            }
            if date_col in df.columns:
                sample["date"] = str(pd.Timestamp(row["_date"]).date())
            details["samples"].append(sample)
        flagged = int(flags.sum())
        return OutlierResult(column, method, float(threshold), int(window),
                             int(len(df)), flagged, flags, details)

    groups = _group_key(
        df, include_date=True, date_col=date_col, base_group=group_col,
        sector_col=sector_col, size_col=size_col, size_buckets=size_buckets,
    )
    center, scale, low, high, counts = _cross_sectional_bounds(
        values, groups, method, float(threshold),
    )
    check = (
        values.notna() & center.notna() & low.notna() & high.notna()
        & (counts >= int(min_obs))
    )
    hit = check & ((values < low) | (values > high))
    flags = hit.fillna(False).astype(bool)
    for idx in flags[flags].index[:10]:
        sample = {
            "index": idx if isinstance(idx, (int, np.integer)) else str(idx),
            "value": float(values.loc[idx]),
            "center": float(center.loc[idx]),
            "scale": float(scale.loc[idx]),
        }
        if date_col in df.columns:
            sample["date"] = str(pd.to_datetime(df.loc[idx, date_col]).date())
        if groups is not None:
            sample["group"] = str(groups.loc[idx])
        details["samples"].append(sample)
    flagged = int(flags.sum())
    return OutlierResult(column, method, float(threshold), 0,
                         int(len(df)), flagged, flags, details)


def detect_outliers_many(
    df: pd.DataFrame,
    columns: Sequence[str],
    **kwargs,
) -> List[OutlierResult]:
    return [detect_outliers(df, c, **kwargs) for c in columns]
