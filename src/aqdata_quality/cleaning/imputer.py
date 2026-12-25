"""Point-in-time semantic imputation."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Mapping, Optional

import numpy as np
import pandas as pd

from .policy import CleaningPolicy
from .report import CleaningReport, ColumnCleanStat, aggregate_reports


class CleaningError(RuntimeError):
    """Raised when a column still contains non-finite values after cleaning."""


@dataclass
class CleanResult:
    df: pd.DataFrame
    report: CleaningReport


@dataclass
class CleanAllResult:
    frames: Dict[str, pd.DataFrame]
    report: CleaningReport


def _numeric_series(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce")


def _finite_mask(series: pd.Series) -> np.ndarray:
    arr = series.to_numpy(dtype="float64", na_value=np.nan)
    return np.isfinite(arr)


def _cast_like(values: pd.Series, original: pd.Series) -> pd.Series:
    if pd.api.types.is_float_dtype(original.dtype):
        return values.astype(original.dtype)
    if pd.api.types.is_integer_dtype(original.dtype) or pd.api.types.is_bool_dtype(original.dtype):
        arr = values.to_numpy(dtype="float64", na_value=np.nan)
        if np.isfinite(arr).all() and np.all(arr == np.round(arr)):
            return values.astype(original.dtype)
        return values.astype("float64")
    return values


def _market_ffill(values: pd.Series, dates: pd.Series) -> pd.Series:
    """Fill market-level values using same-day median and previous dates."""
    dt = pd.to_datetime(dates)
    by_day = values.groupby(dt, sort=True).median()
    by_day = by_day.sort_index().ffill()
    mapped = dt.map(by_day)
    return values.where(values.notna(), mapped)


def _cross_median(values: pd.Series, dates: pd.Series, min_cross: int) -> pd.Series:
    """Same-day cross-sectional median; never uses future dates."""
    med = values.groupby(dates).transform(
        lambda s: s.median() if s.notna().sum() >= min_cross else np.nan
    )
    return med


def _clean_one(
    df: pd.DataFrame,
    col: str,
    policy: CleaningPolicy,
    date_col: str,
    code_col: Optional[str],
    cross_medians: Optional[Mapping[str, pd.Series]] = None,
) -> tuple[pd.DataFrame, ColumnCleanStat | None]:
    series = df[col]
    if not (pd.api.types.is_numeric_dtype(series) or pd.api.types.is_bool_dtype(series)):
        return df, ColumnCleanStat(
            column=col, semantic="NON_NUMERIC", method="skip",
            rows=len(df), missing_before=int(series.isna().sum()),
            missing_after=int(series.isna().sum()),
        )

    resolved = policy.resolve(col)
    numeric = _numeric_series(series)
    finite = _finite_mask(numeric)
    missing_before = int(numeric.isna().sum())
    nonfinite_before = int((~finite).sum())
    rows = len(df)

    if resolved.add_na_flag:
        flag_col = "_na_" + str(col)
        df[flag_col] = (~finite).astype("float32")

    if nonfinite_before == 0:
        return df, ColumnCleanStat(
            column=col, semantic=resolved.semantic, method="noop",
            rows=rows, missing_before=missing_before,
            nonfinite_before=0, nonfinite_fixed=0,
            missing_after=missing_before,
            na_flag_added=resolved.add_na_flag,
        )

    if resolved.semantic == "PRICEVOL" or resolved.fill == "none":
        return df, ColumnCleanStat(
            column=col, semantic=resolved.semantic, method="keep",
            rows=rows, missing_before=missing_before,
            nonfinite_before=nonfinite_before, nonfinite_fixed=0,
            missing_after=missing_before,
            na_flag_added=resolved.add_na_flag,
        )

    work = pd.Series(
        np.where(finite, numeric.to_numpy(dtype="float64", na_value=np.nan), np.nan),
        index=df.index,
        dtype="float64",
    )
    fill = resolved.fill
    method_parts: list[str] = []

    if fill == "zero":
        work = work.fillna(0.0)
        method_parts.append("zero")
    elif resolved.semantic == "SNAPSHOT":
        if "ffill" in fill:
            if code_col and code_col in df.columns:
                work = work.groupby(df[code_col], sort=False).ffill()
            else:
                work = work.ffill()
            method_parts.append("ffill")
        if fill.endswith("_zero") or fill == "zero":
            work = work.fillna(0.0)
            method_parts.append("zero")
    elif resolved.semantic == "MARKET":
        if "ffill" in fill:
            work = _market_ffill(work, df[date_col])
            method_parts.append("date_ffill")
        if fill.endswith("_zero") or fill == "zero":
            work = work.fillna(0.0)
            method_parts.append("zero")
    else:
        # DENSE and unknown numeric columns.
        if "cross_median" in fill:
            dates = pd.to_datetime(df[date_col])
            if cross_medians is not None and col in cross_medians:
                med_map = cross_medians[col]
                mapped = dates.map(med_map) if med_map is not None else pd.Series(np.nan, index=df.index)
            else:
                mapped = _cross_median(work, dates, resolved.min_cross)
            work = work.where(work.notna(), mapped)
            method_parts.append("xmed")
        if "ffill" in fill:
            if code_col and code_col in df.columns:
                work = work.groupby(df[code_col], sort=False).ffill()
            else:
                work = work.ffill()
            method_parts.append("ffill")
        if fill.endswith("_zero") or fill == "zero":
            work = work.fillna(0.0)
            method_parts.append("zero")

    leftover = ~_finite_mask(work)
    if leftover.any():
        raise CleaningError(
            f"column {col!r} still has {int(leftover.sum())} non-finite values after cleaning"
        )

    df[col] = _cast_like(work, series)
    return df, ColumnCleanStat(
        column=col,
        semantic=resolved.semantic,
        method="+".join(method_parts) or "noop",
        rows=rows,
        missing_before=missing_before,
        nonfinite_before=nonfinite_before,
        nonfinite_fixed=nonfinite_before,
        missing_after=int(df[col].isna().sum()),
        na_flag_added=resolved.add_na_flag,
    )


def clean_panel(
    df: pd.DataFrame,
    policy: Optional[CleaningPolicy] = None,
    date_col: str = "Date",
    code_col: Optional[str] = "stock_code",
    cross_medians: Optional[Mapping[str, pd.Series]] = None,
    validate: bool = True,
) -> CleanResult:
    """Clean a (date, code) panel with point-in-time semantics.

    ``cross_medians`` may provide precomputed same-day medians keyed by column
    name. This is used by :func:`clean_all_dfs` to avoid pooling full panels.
    """
    if date_col not in df.columns:
        raise ValueError(f"date column {date_col!r} is required")
    if code_col is not None and code_col not in df.columns:
        code_col = None
    policy = policy or CleaningPolicy()
    out = df.copy()
    stats: list[ColumnCleanStat] = []
    for col in list(df.columns):
        if col in (date_col, code_col):
            continue
        out, stat = _clean_one(out, col, policy, date_col, code_col, cross_medians)
        if stat is not None:
            stats.append(stat)
    report = CleaningReport(
        rows=len(out),
        columns_scanned=len(stats),
        columns_changed=sum(1 for s in stats if s.method not in ("noop", "skip", "keep")),
        nonfinite_before=sum(s.nonfinite_before for s in stats),
        nonfinite_fixed=sum(s.nonfinite_fixed for s in stats),
        missing_before=sum(s.missing_before for s in stats),
        missing_after=sum(s.missing_after for s in stats),
        per_column=stats,
        warnings=[],
    )
    if validate:
        for stat in stats:
            if stat.semantic not in ("PRICEVOL", "NON_NUMERIC") and stat.missing_after:
                raise CleaningError(
                    f"column {stat.column!r} still has {stat.missing_after} missing values"
                )
    return CleanResult(df=out, report=report)


def _compute_cross_medians(
    frames: Mapping[str, pd.DataFrame],
    policy: CleaningPolicy,
    date_col: str,
    code_col: Optional[str],
) -> Dict[str, pd.Series]:
    cols = set()
    for df in frames.values():
        for c in df.columns:
            if c in (date_col, code_col):
                continue
            if not (pd.api.types.is_numeric_dtype(df[c]) or pd.api.types.is_bool_dtype(df[c])):
                continue
            resolved = policy.resolve(c)
            if "cross_median" in resolved.fill:
                cols.add(c)
    medians: Dict[str, pd.Series] = {}
    for col in sorted(cols):
        parts = []
        for df in frames.values():
            if col not in df.columns or date_col not in df.columns:
                continue
            parts.append(pd.DataFrame({
                "date": pd.to_datetime(df[date_col]),
                "value": _numeric_series(df[col]),
            }))
        if not parts:
            continue
        pooled = pd.concat(parts, ignore_index=True)
        pooled["value"] = pooled["value"].where(np.isfinite(pooled["value"]), np.nan)
        resolved = policy.resolve(col)
        grouped = pooled.groupby("date", sort=True)["value"]
        med = grouped.median()
        count = grouped.count()
        med = med.where(count >= resolved.min_cross)
        medians[col] = med
    return medians


def clean_all_dfs(
    all_dfs: Mapping[str, pd.DataFrame],
    policy: Optional[CleaningPolicy] = None,
    date_col: str = "Date",
    code_col: Optional[str] = "stock_code",
    validate: bool = True,
) -> CleanAllResult:
    """Clean a mapping of ``{code: DataFrame}`` with a shared PIT median table."""
    policy = policy or CleaningPolicy()
    for code, df in all_dfs.items():
        if date_col not in df.columns:
            raise ValueError(f"frame {code!r} is missing date column {date_col!r}")
    # If the per-stock frames do not carry a code column, group operations are
    # applied per frame (each frame already represents one code).
    has_code = all(
        code_col in df.columns for df in all_dfs.values()
    ) if code_col else False
    median_col = code_col if has_code else None
    medians = _compute_cross_medians(all_dfs, policy, date_col, median_col)
    out: Dict[str, pd.DataFrame] = {}
    reports: list[CleaningReport] = []
    for code, df in all_dfs.items():
        result = clean_panel(
            df,
            policy=policy,
            date_col=date_col,
            code_col=median_col,
            cross_medians=medians,
            validate=validate,
        )
        out[code] = result.df
        reports.append(result.report)
    return CleanAllResult(frames=out, report=aggregate_reports(reports))
