"""Optional Polars-accelerated daily parquet scan."""
from __future__ import annotations

import pandas as pd

from ..contracts.rules import RuleConfig
from ..contracts.spec import STOCK_DAILY, DatasetSpec
from .daily import check_daily_frame
from .models import QualityReport


def duckdb_available() -> bool:
    try:
        import duckdb  # noqa: F401
        return True
    except Exception:
        return False


def polars_available() -> bool:
    try:
        import polars  # noqa: F401
        return True
    except Exception:
        return False


def _finish(report: QualityReport, rules: RuleConfig | None) -> QualityReport:
    if rules is not None:
        rules.apply(report)
    return report


def scan_daily_parquet(
    path: str,
    code: str = "",
    spec: DatasetSpec = STOCK_DAILY,
    max_abs_return: float = 0.5,
    allowed_extreme_dates=None,
    rules: RuleConfig | None = None,
) -> QualityReport:
    """Scan one daily parquet using Polars and return the same report schema.

    This is a fast structural scan over projected columns. It is optional:
    install with ``pip install -e ".[fast]"``.
    """
    try:
        import polars as pl
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise ImportError("polars is not installed; use engine='pandas' or install extras") from exc

    report = QualityReport(dataset=spec.name, partition=code, path=str(path), source="daily-polars")
    try:
        lf = pl.scan_parquet(str(path))
        try:
            schema = lf.collect_schema()
            names = list(schema.names())
        except Exception:
            names = list(lf.schema.keys())
    except Exception as exc:
        report.add("unreadable_parquet", "fatal", 1, str(exc)[:200])
        return _finish(report, rules)

    missing = [c for c in spec.required_cols if c not in names]
    if missing:
        report.add(
            "missing_columns",
            "fatal",
            len(missing),
            "missing required columns: " + ",".join(missing),
        )
        return _finish(report, rules)

    wanted = list(dict.fromkeys(
        [spec.date_col] + list(spec.required_cols)
        + [c for c in ("Amount",) if c in names]
    ))
    try:
        df = lf.select(wanted).collect()
    except Exception as exc:
        report.add("read_error", "fatal", 1, str(exc)[:200])
        return _finish(report, rules)

    report.rows = int(df.height)
    if df.height == 0:
        report.add("empty_frame", "fatal", 1, "DataFrame is empty")
        return _finish(report, rules)

    dates_pd = pd.to_datetime(df[spec.date_col].to_pandas(), errors="coerce")
    bad_dates = dates_pd.isna()
    if bad_dates.any():
        report.add("invalid_date", "fatal", int(bad_dates.sum()), "date cannot be parsed")
    else:
        duplicated = dates_pd.duplicated(keep=False)
        if duplicated.any():
            report.add("duplicate_date", "fatal", int(duplicated.sum()), "duplicate Date")
        if not dates_pd.is_monotonic_increasing:
            report.add("date_not_sorted", "warning", 1, "Date is not ascending")
        report.metrics["date_min"] = dates_pd.min().strftime("%Y-%m-%d")
        report.metrics["date_max"] = dates_pd.max().strftime("%Y-%m-%d")

    def cast(name):
        return pl.col(name).cast(pl.Float64, strict=False)

    def count(mask) -> int:
        return int(df.select(mask.fill_null(False).sum()).item())

    for name in ("Open", "High", "Low", "Close", "PreClose"):
        if name not in df.columns:
            continue
        col = cast(name)
        bad = count(col.is_not_null() & (col <= 0))
        if bad:
            report.add(
                "nonpositive_" + name.lower(),
                "fatal",
                bad,
                f"{name} <= 0",
            )

    if "Volume" in df.columns:
        vol = cast("Volume")
        neg = count(vol.is_not_null() & (vol < 0))
        if neg:
            report.add("negative_volume", "fatal", neg, "Volume < 0")
        nulls = count(vol.is_null())
        if nulls:
            report.add("null_volume", "warning", nulls, "Volume is null")

    if "Amount" in df.columns:
        amount = cast("Amount")
        neg = count(amount.is_not_null() & (amount < 0))
        if neg:
            report.add("negative_amount", "fatal", neg, "Amount < 0")
        nulls = count(amount.is_null())
        if nulls:
            report.add("null_amount", "warning", nulls, "Amount is null")

    open_, high, low, close = (cast(c) for c in ("Open", "High", "Low", "Close"))
    valid = (
        open_.is_not_null()
        & high.is_not_null()
        & low.is_not_null()
        & close.is_not_null()
    )
    high_bad = count(valid & (high + 1e-6 < pl.max_horizontal(open_, close, low)))
    low_bad = count(valid & (low - 1e-6 > pl.min_horizontal(open_, close, high)))
    hl_bad = count(valid & (high + 1e-6 < low))
    if high_bad:
        report.add("high_inconsistent", "fatal", high_bad, "High < max(Open,Close,Low)")
    if low_bad:
        report.add("low_inconsistent", "fatal", low_bad, "Low > min(Open,Close,High)")
    if hl_bad:
        report.add("high_lt_low", "fatal", hl_bad, "High < Low")

    pre_close = cast("PreClose")
    ret = (
        pl.when(pre_close > 0)
        .then(close / pre_close - 1.0)
        .otherwise(None)
    )
    extreme_expr = (ret.abs() > float(max_abs_return)).fill_null(False)
    if allowed_extreme_dates:
        mask = df.select(extreme_expr.alias("_extreme")).to_series().to_pandas().astype(bool)
        allow = {pd.Timestamp(x).normalize() for x in pd.to_datetime(list(allowed_extreme_dates), errors="coerce") if pd.notna(x)}
        extreme_series = mask & ~dates_pd.dt.normalize().isin(allow)
        extreme_count = int(extreme_series.sum())
        samples = dates_pd[extreme_series].dt.strftime("%Y-%m-%d").head(5).tolist()
    else:
        extreme_count = int(df.select(extreme_expr.sum()).item())
        samples = []
    if extreme_count:
        report.add(
            "extreme_return",
            "warning",
            extreme_count,
            f"|Close/PreClose-1| > {max_abs_return:.0%}",
            samples,
        )

    return _finish(report, rules)


def scan_daily_path(
    path: str,
    code: str = "",
    engine: str = "auto",
    max_abs_return: float = 0.5,
    allowed_extreme_dates=None,
    rules: RuleConfig | None = None,
) -> QualityReport:
    """Scan a daily parquet with Polars/DuckDB when available, else pandas."""
    if engine not in ("auto", "pandas", "polars", "duckdb"):
        raise ValueError("engine must be auto, pandas, polars or duckdb")
    if engine == "duckdb":
        from ..backends.duckdb_scan import scan_daily_parquet_duckdb
        return scan_daily_parquet_duckdb(
            path,
            code=code,
            max_abs_return=max_abs_return,
            allowed_extreme_dates=allowed_extreme_dates,
            rules=rules,
        )
    use_polars = engine == "polars" or (engine == "auto" and polars_available())
    if use_polars:
        return scan_daily_parquet(
            path,
            code=code,
            max_abs_return=max_abs_return,
            allowed_extreme_dates=allowed_extreme_dates,
            rules=rules,
        )
    df = pd.read_parquet(path)
    report = check_daily_frame(
        df,
        code=code,
        max_abs_return=max_abs_return,
        allowed_extreme_dates=allowed_extreme_dates,
        rules=rules,
    )
    report.path = str(path)
    return report
