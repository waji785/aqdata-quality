"""Optional DuckDB backend for partition-aware parquet scans."""
from __future__ import annotations

from typing import Any

import pandas as pd

from ..contracts.rules import RuleConfig
from ..contracts.spec import STOCK_DAILY, DatasetSpec
from ..validators.models import QualityReport


def duckdb_available() -> bool:
    try:
        import duckdb  # noqa: F401
        return True
    except Exception:
        return False


def _q(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _lit(path: str) -> str:
    return "read_parquet('" + str(path).replace("'", "''") + "')"


def _finish(report: QualityReport, rules: RuleConfig | None) -> QualityReport:
    if rules is not None:
        rules.apply(report)
    return report


def scan_daily_parquet_duckdb(
    path: str,
    code: str = "",
    spec: DatasetSpec = STOCK_DAILY,
    max_abs_return: float = 0.5,
    allowed_extreme_dates=None,
    rules: RuleConfig | None = None,
) -> QualityReport:
    """Scan one daily parquet (or parquet glob) with DuckDB SQL."""
    try:
        import duckdb
    except ImportError as exc:  # pragma: no cover
        raise ImportError("duckdb is not installed; install with pip install -e '.[duckdb]'") from exc

    report = QualityReport(dataset=spec.name, partition=code, path=str(path), source="daily-duckdb")
    con = duckdb.connect()
    try:
        try:
            desc = con.execute(f"DESCRIBE SELECT * FROM {_lit(path)}").fetchall()
            names = [r[0] for r in desc]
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

        rows = int(con.execute(f"SELECT COUNT(*) FROM {_lit(path)}").fetchone()[0])
        report.rows = rows
        if rows == 0:
            report.add("empty_frame", "fatal", 1, "DataFrame is empty")
            return _finish(report, rules)

        date_col = q_date = _q(spec.date_col)
        date_expr = f"TRY_CAST({date_col} AS TIMESTAMP)"
        date_row = con.execute(
            f"SELECT SUM(CASE WHEN {date_expr} IS NULL THEN 1 ELSE 0 END), "
            f"MIN({date_expr}), MAX({date_expr}) FROM {_lit(path)}"
        ).fetchone()
        invalid_dates = int(date_row[0] or 0)
        if invalid_dates:
            report.add("invalid_date", "fatal", invalid_dates, "date cannot be parsed")
        elif date_row[1] is not None:
            report.metrics["date_min"] = str(pd.Timestamp(date_row[1]).date())
            report.metrics["date_max"] = str(pd.Timestamp(date_row[2]).date())

        dup_row = con.execute(
            f"SELECT COALESCE(SUM(CASE WHEN cnt > 1 THEN cnt ELSE 0 END), 0) "
            f"FROM (SELECT {date_col} AS d, COUNT(*) cnt FROM {_lit(path)} GROUP BY 1)"
        ).fetchone()
        dup_count = int(dup_row[0] or 0)
        if dup_count:
            report.add("duplicate_date", "fatal", dup_count, "duplicate Date")

        def col(name: str) -> str:
            return f"TRY_CAST({_q(name)} AS DOUBLE)"

        select_exprs = []
        for name in ("Open", "High", "Low", "Close", "PreClose"):
            if name in names:
                c = col(name)
                select_exprs.append(
                    f"COALESCE(SUM(CASE WHEN {c} IS NOT NULL AND {c} <= 0 THEN 1 ELSE 0 END), 0) "
                    f"AS nonpositive_{name.lower()}"
                )
        if "Volume" in names:
            v = col("Volume")
            select_exprs += [
                f"COALESCE(SUM(CASE WHEN {v} IS NOT NULL AND {v} < 0 THEN 1 ELSE 0 END), 0) AS negative_volume",
                f"COALESCE(SUM(CASE WHEN {v} IS NULL THEN 1 ELSE 0 END), 0) AS null_volume",
            ]
        if "Amount" in names:
            a = col("Amount")
            select_exprs += [
                f"COALESCE(SUM(CASE WHEN {a} IS NOT NULL AND {a} < 0 THEN 1 ELSE 0 END), 0) AS negative_amount",
                f"COALESCE(SUM(CASE WHEN {a} IS NULL THEN 1 ELSE 0 END), 0) AS null_amount",
            ]
        o, h, l, c = (col(x) for x in ("Open", "High", "Low", "Close"))
        valid = f"({o} IS NOT NULL AND {h} IS NOT NULL AND {l} IS NOT NULL AND {c} IS NOT NULL)"
        select_exprs += [
            f"COALESCE(SUM(CASE WHEN {valid} AND {h} + 1e-6 < GREATEST({o}, {c}, {l}) THEN 1 ELSE 0 END), 0) AS high_bad",
            f"COALESCE(SUM(CASE WHEN {valid} AND {l} - 1e-6 > LEAST({o}, {c}, {h}) THEN 1 ELSE 0 END), 0) AS low_bad",
            f"COALESCE(SUM(CASE WHEN {valid} AND {h} + 1e-6 < {l} THEN 1 ELSE 0 END), 0) AS hl_bad",
        ]
        row = con.execute(f"SELECT {', '.join(select_exprs)} FROM {_lit(path)}").fetchone()
        stats = dict(zip([e.split(" AS ")[-1] for e in select_exprs], [int(x or 0) for x in row]))
        for name in ("open", "high", "low", "close", "preclose"):
            n = stats.get("nonpositive_" + name, 0)
            if n:
                report.add("nonpositive_" + name, "fatal", n, f"{name.title()} <= 0")
        if stats.get("negative_volume"):
            report.add("negative_volume", "fatal", stats["negative_volume"], "Volume < 0")
        if stats.get("null_volume"):
            report.add("null_volume", "warning", stats["null_volume"], "Volume is null")
        if stats.get("negative_amount"):
            report.add("negative_amount", "fatal", stats["negative_amount"], "Amount < 0")
        if stats.get("null_amount"):
            report.add("null_amount", "warning", stats["null_amount"], "Amount is null")
        if stats.get("high_bad"):
            report.add("high_inconsistent", "fatal", stats["high_bad"], "High < max(Open,Close,Low)")
        if stats.get("low_bad"):
            report.add("low_inconsistent", "fatal", stats["low_bad"], "Low > min(Open,Close,High)")
        if stats.get("hl_bad"):
            report.add("high_lt_low", "fatal", stats["hl_bad"], "High < Low")

        pc = col("PreClose")
        extreme_cond = (
            f"{pc} > 0 AND {c} IS NOT NULL AND ABS({c} / {pc} - 1.0) > {float(max_abs_return)}"
        )
        allow_set = set()
        if allowed_extreme_dates:
            for x in pd.to_datetime(list(allowed_extreme_dates), errors="coerce"):
                if pd.notna(x):
                    allow_set.add(pd.Timestamp(x).strftime("%Y-%m-%d"))
        if allow_set:
            allow_sql = ", ".join("DATE '" + d + "'" for d in sorted(allow_set))
            extreme_count = int(con.execute(
                f"SELECT COUNT(*) FROM {_lit(path)} WHERE {extreme_cond} "
                f"AND CAST({date_expr} AS DATE) NOT IN ({allow_sql})"
            ).fetchone()[0])
        else:
            extreme_count = int(con.execute(
                f"SELECT COUNT(*) FROM {_lit(path)} WHERE {extreme_cond}"
            ).fetchone()[0])
        if extreme_count:
            report.add(
                "extreme_return",
                "warning",
                extreme_count,
                f"|Close/PreClose-1| > {max_abs_return:.0%}",
            )
    finally:
        con.close()
    return _finish(report, rules)


def partition_summary_duckdb(
    path_or_glob: str,
    date_col: str = "Date",
) -> list[dict[str, Any]]:
    """Return per-date row counts using a single DuckDB partition scan."""
    try:
        import duckdb
    except ImportError as exc:  # pragma: no cover
        raise ImportError("duckdb is not installed; install with pip install -e '.[duckdb]'") from exc
    con = duckdb.connect()
    try:
        q_date = _q(date_col)
        rows = con.execute(
            f"SELECT CAST(TRY_CAST({q_date} AS TIMESTAMP) AS DATE) AS d, COUNT(*) AS rows "
            f"FROM {_lit(path_or_glob)} GROUP BY 1 ORDER BY 1"
        ).fetchall()
        return [{"date": str(r[0]), "rows": int(r[1])} for r in rows]
    finally:
        con.close()
