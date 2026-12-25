# DuckDB Backend and Historical Dashboard

## DuckDB daily scan

Install:

```bash
python -m pip install -e ".[duckdb]"
```

API:

```python
from aqdata_quality.backends import (
    scan_daily_parquet_duckdb,
    partition_summary_duckdb,
)

report = scan_daily_parquet_duckdb("daily/*.parquet", code="panel")
parts = partition_summary_duckdb("daily/*.parquet", date_col="Date")
```

The DuckDB scanner runs SQL over projected parquet columns and returns the same `QualityReport` issue names and severities as the pandas validator:

```text
missing_columns / unreadable_parquet / empty_frame
invalid_date / duplicate_date
nonpositive_*
negative_volume / null_volume
negative_amount / null_amount
high_inconsistent / low_inconsistent / high_lt_low
extreme_return
```

CLI:

```bash
aqdq validate --input daily --dataset stock_daily --engine duckdb
```

`partition_summary_duckdb` returns one row per date with row count, useful for partition-size monitoring.

## Historical dashboard

`write_dashboard` reads a JSONL `HistoryStore` and renders a self-contained HTML dashboard:

```python
from aqdata_quality.reporting import write_dashboard

write_dashboard("history.jsonl", "dashboard.html")
```

CLI:

```bash
aqdq dashboard --history demo_output/history.jsonl --out dashboard.html
```

Dashboard sections:

```text
Latest run metric cards
NA% before vs after trend
fatal + warning count trend
Run history table
```

Charts are inline SVG generated with the standard library; no JavaScript or external CDN is required.
