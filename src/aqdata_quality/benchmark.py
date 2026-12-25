"""Benchmark suite for pandas / Polars / DuckDB daily validation engines."""
from __future__ import annotations

import json
import os
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import List, Optional, Sequence

import numpy as np
import pandas as pd

from .validators import check_daily_frame, polars_available

try:  # optional engines
    from .validators.fast_scan import scan_daily_parquet
except Exception:  # pragma: no cover
    scan_daily_parquet = None
try:
    from .backends.duckdb_scan import duckdb_available, scan_daily_parquet_duckdb
except Exception:  # pragma: no cover
    duckdb_available = lambda: False  # type: ignore
    scan_daily_parquet_duckdb = None


def generate_benchmark_data(
    out_dir: str | Path,
    files: int = 4,
    rows_per_file: int = 500,
    seed: int = 7,
) -> List[Path]:
    root = Path(out_dir) / "daily"
    root.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)
    paths: List[Path] = []
    for i in range(max(1, int(files))):
        dates = pd.bdate_range("2024-01-02", periods=max(1, int(rows_per_file)))
        close = 10.0 + i + np.cumsum(rng.normal(0.01, 0.05, len(dates)))
        close = np.maximum(close, 1.0)
        pre = np.concatenate([[close[0]], close[:-1]])
        open_ = pre * (1 + rng.normal(0, 0.002, len(dates)))
        high = np.maximum(open_, close) * (1 + np.abs(rng.normal(0, 0.004, len(dates))))
        low = np.minimum(open_, close) * (1 - np.abs(rng.normal(0, 0.004, len(dates))))
        vol = rng.integers(1000, 100000, len(dates)).astype(float)
        df = pd.DataFrame({
            "Date": dates,
            "Open": open_,
            "High": high,
            "Low": low,
            "Close": close,
            "PreClose": pre,
            "Volume": vol,
            "Amount": vol * close,
        })
        path = root / f"bench_{i:03d}.parquet"
        df.to_parquet(path, index=False)
        paths.append(path)
    return paths


def available_engines() -> List[str]:
    engines = ["pandas"]
    if polars_available():
        engines.append("polars")
    if duckdb_available():
        engines.append("duckdb")
    return engines


def run_benchmark(
    *,
    files: int = 4,
    rows_per_file: int = 500,
    engines: Optional[Sequence[str]] = None,
    out_json: Optional[str | Path] = None,
    keep_dir: Optional[str | Path] = None,
    profile_memory: bool = True,
) -> dict:
    selected = list(engines) if engines else available_engines()
    results = []
    with tempfile.TemporaryDirectory() as tmp:
        data_dir = Path(keep_dir) if keep_dir else Path(tmp)
        paths = generate_benchmark_data(data_dir, files=files, rows_per_file=rows_per_file)
        for engine in selected:
            if profile_memory:
                tracemalloc.start()
            started = time.perf_counter()
            statuses = []
            total_rows = 0
            error = ""
            try:
                for path in paths:
                    if engine == "pandas":
                        df = pd.read_parquet(path)
                        report = check_daily_frame(df, code=path.stem)
                    elif engine == "polars":
                        if scan_daily_parquet is None:
                            raise ImportError("polars fast scan not available")
                        report = scan_daily_parquet(str(path), code=path.stem)
                    elif engine == "duckdb":
                        if scan_daily_parquet_duckdb is None:
                            raise ImportError("duckdb backend not available")
                        report = scan_daily_parquet_duckdb(str(path), code=path.stem)
                    else:
                        raise ValueError(f"unknown engine: {engine!r}")
                    statuses.append(report.status)
                    total_rows += int(report.rows)
            except Exception as exc:
                error = f"{type(exc).__name__}: {str(exc)[:200]}"
            elapsed = time.perf_counter() - started
            peak_mb = None
            if profile_memory:
                _, peak = tracemalloc.get_traced_memory()
                tracemalloc.stop()
                peak_mb = round(peak / (1024 * 1024), 4)
            results.append({
                "engine": engine,
                "ok": not error,
                "error": error,
                "files": len(paths),
                "rows": total_rows,
                "seconds": round(elapsed, 4),
                "rows_per_second": round(total_rows / elapsed, 1) if elapsed > 0 and not error else 0.0,
                "peak_memory_mb": peak_mb,
                "statuses": statuses,
            })
    ok_rows = [r for r in results if r["ok"]]
    fastest = min(ok_rows, key=lambda r: r["seconds"])["engine"] if ok_rows else ""
    pandas_row = next((r for r in results if r["engine"] == "pandas" and r["ok"]), None)
    for row in results:
        if pandas_row and row["ok"] and row["seconds"] > 0:
            row["relative_to_pandas"] = round(row["seconds"] / pandas_row["seconds"], 3)
        else:
            row["relative_to_pandas"] = None
    payload = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "files": int(files),
        "rows_per_file": int(rows_per_file),
        "engines": results,
        "summary": {
            "fastest": fastest,
            "engines_ok": len(ok_rows),
            "engines_total": len(results),
            "profile_memory": bool(profile_memory),
            "memory_note": (
                "tracemalloc measures Python allocations; native pandas/pyarrow memory "
                "is not fully tracked"
            ),
        },
    }
    if out_json:
        p = Path(out_json)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=1)
        os.replace(tmp, p)
        payload["out"] = str(p)
    return payload
