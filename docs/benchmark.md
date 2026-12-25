# Benchmark Suite, Memory Profiling and CI

## Local benchmark

```python
from aqdata_quality.benchmark import run_benchmark, available_engines

result = run_benchmark(
    files=4, rows_per_file=500,
    engines=available_engines(),
    profile_memory=True,
    out_json="benchmark.json",
)
```

Metrics per engine:

```text
ok / error
files / rows
seconds
rows_per_second
peak_memory_mb         (tracemalloc, Python allocations)
relative_to_pandas
statuses
```

Summary:

```text
fastest
engines_ok / engines_total
profile_memory
memory_note
```

CLI:

```bash
aqdq benchmark --files 4 --rows 500 --engines pandas,polars,duckdb --out benchmark.json
aqdq benchmark --files 4 --rows 500 --no-memory-profile
```

Memory profiling uses `tracemalloc`, which tracks Python allocations. Native memory inside pandas/pyarrow/DuckDB C++ buffers is not fully accounted for; use OS-level profiling (e.g. `psutil`/tracemalloc reporters) for deeper analysis.

## Engine comparison

```text
pandas   pd.read_parquet + check_daily_frame
polars   scan_daily_parquet (projected columns)
duckdb   scan_daily_parquet_duckdb (SQL)
```

All three engines are expected to return the same quality status for clean synthetic data.

## Scheduled benchmark workflow

`.github/workflows/benchmark.yml` runs a larger synthetic benchmark on manual dispatch and weekly schedule, uploads `benchmark.json`, and fails if any requested engine reports an error. It installs `.[dev,analytics]` so pandas, Polars and DuckDB are all exercised in CI.
