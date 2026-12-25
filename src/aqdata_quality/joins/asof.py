"""As-of and bitemporal joins that prevent lookahead bias."""
from __future__ import annotations

from typing import Sequence

import numpy as np
import pandas as pd


def _as_ts(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, errors="coerce")


def asof_join(
    left: pd.DataFrame,
    right: pd.DataFrame,
    left_on: str,
    right_on: str,
    by: str | Sequence[str] | None = None,
    tolerance=None,
    allow_exact: bool = True,
    suffix: str = "_right",
) -> pd.DataFrame:
    """Backward as-of join, preserving left row order.

    For each left row at time ``t``, match the latest right row with
    ``right_on <= t`` (and equal ``by`` key when supplied).
    """
    if left_on not in left.columns or right_on not in right.columns:
        raise KeyError(f"asof join columns missing: {left_on!r} / {right_on!r}")
    by_cols = [by] if isinstance(by, str) else list(by or [])
    missing_by = [c for c in by_cols if c not in left.columns or c not in right.columns]
    if missing_by:
        raise KeyError(f"asof join keys missing: {missing_by}")

    l = left.copy()
    r = right.copy()
    l["_left_order"] = np.arange(len(l))
    l[left_on] = _as_ts(l[left_on])
    r[right_on] = _as_ts(r[right_on])
    l = l.sort_values([left_on] + by_cols, kind="mergesort")
    r = r.sort_values([right_on] + by_cols, kind="mergesort")

    # pandas merge_asof only finds the nearest row; exact controls equality.
    merged = pd.merge_asof(
        l,
        r,
        left_on=left_on,
        right_on=right_on,
        by=by_cols or None,
        direction="backward",
        tolerance=pd.Timedelta(tolerance) if tolerance is not None else None,
        allow_exact_matches=bool(allow_exact),
        suffixes=("", suffix),
    )
    merged = merged.sort_values("_left_order", kind="mergesort")
    merged.index = left.index
    return merged.drop(columns=["_left_order"])


def bitemporal_asof_join(
    left: pd.DataFrame,
    right: pd.DataFrame,
    left_time: str,
    effective_col: str,
    known_col: str,
    by: str | Sequence[str] | None = None,
    suffix: str = "_right",
) -> pd.DataFrame:
    """Bitemporal point-in-time join.

    A right row is visible to a left row at ``left_time = t`` only when:

    * ``effective_col <= t``
    * ``known_col <= t``

    Among visible versions, the one with the latest ``effective_col`` is
    selected; ties are resolved by the latest ``known_col``. This models
    financial statement revisions: a value announced later cannot be used by
    an earlier observation, even if its effective period is earlier.

    The returned frame keeps all left rows in original order and appends right
    columns (with ``suffix`` when names collide).
    """
    by_cols = [by] if isinstance(by, str) else list(by or [])
    for col in (left_time,):
        if col not in left.columns:
            raise KeyError(f"left time column missing: {col!r}")
    for col in (effective_col, known_col):
        if col not in right.columns:
            raise KeyError(f"right column missing: {col!r}")
    for col in by_cols:
        if col not in left.columns or col not in right.columns:
            raise KeyError(f"join key missing: {col!r}")

    l = left.copy()
    r = right.copy()
    l["_left_order"] = np.arange(len(l))
    l["_asof"] = _as_ts(l[left_time])
    r["_effective"] = _as_ts(r[effective_col])
    r["_known"] = _as_ts(r[known_col])

    if by_cols:
        candidates = l.merge(r, on=by_cols, how="inner", suffixes=("", suffix))
    else:
        candidates = l.assign(_join_key=1).merge(
            r.assign(_join_key=1), on="_join_key", how="inner", suffixes=("", suffix)
        ).drop(columns=["_join_key"])

    candidates = candidates[
        candidates["_asof"].notna()
        & candidates["_effective"].notna()
        & candidates["_known"].notna()
        & (candidates["_effective"] <= candidates["_asof"])
        & (candidates["_known"] <= candidates["_asof"])
    ]

    right_cols = []
    for col in right.columns:
        if col in ("_effective", "_known") or col in by_cols:
            continue
        if col in left.columns and col not in by_cols:
            right_cols.append(col + suffix)
        else:
            right_cols.append(col)

    if len(candidates):
        selected = (
            candidates.sort_values(
                ["_left_order", "_effective", "_known"], kind="mergesort"
            )
            .drop_duplicates("_left_order", keep="last")
            [["_left_order"] + right_cols]
            .copy()
        )
    else:
        selected = pd.DataFrame(columns=["_left_order"] + right_cols)

    out = l.merge(selected, on="_left_order", how="left")
    out = out.sort_values("_left_order", kind="mergesort")
    out.index = left.index
    out = out.drop(columns=["_left_order", "_asof", "_effective", "_known"], errors="ignore")
    return out


def interval_join(
    left: pd.DataFrame,
    right: pd.DataFrame,
    left_time: str,
    start_col: str,
    end_col: str,
    by: str | Sequence[str] | None = None,
    suffix: str = "_right",
) -> pd.DataFrame:
    """Match left rows to a right interval [start, end).

    Missing/NaT end dates are treated as an open-ended interval. Intervals are
    interpreted as effective periods (typically industry membership). If
    multiple intervals match, the latest start wins.
    """
    by_cols = [by] if isinstance(by, str) else list(by or [])
    if left_time not in left.columns:
        raise KeyError(f"left time column missing: {left_time!r}")
    for col in (start_col, end_col):
        if col not in right.columns:
            raise KeyError(f"right interval column missing: {col!r}")
    for col in by_cols:
        if col not in left.columns or col not in right.columns:
            raise KeyError(f"join key missing: {col!r}")

    l = left.copy()
    r = right.copy()
    l["_left_order"] = np.arange(len(l))
    l["_asof"] = _as_ts(l[left_time])
    r["_start"] = _as_ts(r[start_col])
    r["_end"] = _as_ts(r[end_col])

    if by_cols:
        candidates = l.merge(r, on=by_cols, how="inner", suffixes=("", suffix))
    else:
        candidates = l.assign(_join_key=1).merge(
            r.assign(_join_key=1), on="_join_key", how="inner", suffixes=("", suffix)
        ).drop(columns=["_join_key"])
    active = (
        candidates["_asof"].notna()
        & candidates["_start"].notna()
        & (candidates["_start"] <= candidates["_asof"])
        & (candidates["_end"].isna() | (candidates["_asof"] < candidates["_end"]))
    )
    candidates = candidates[active]

    right_cols = []
    for col in right.columns:
        if col in ("_start", "_end") or col in by_cols:
            continue
        if col in left.columns and col not in by_cols:
            right_cols.append(col + suffix)
        else:
            right_cols.append(col)

    if len(candidates):
        selected = (
            candidates.sort_values(["_left_order", "_start"], kind="mergesort")
            .drop_duplicates("_left_order", keep="last")
            [["_left_order"] + right_cols]
        )
    else:
        selected = pd.DataFrame(columns=["_left_order"] + right_cols)

    out = l.merge(selected, on="_left_order", how="left")
    out = out.sort_values("_left_order", kind="mergesort")
    out.index = left.index
    return out.drop(columns=["_left_order", "_asof"])
