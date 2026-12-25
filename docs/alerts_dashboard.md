# Alert Hooks, Interactive Dashboard and Benchmarks

## Alert rules

```python
from aqdata_quality.alerts import AlertRule, evaluate_record

rules = [
    AlertRule("fatal_issues", "fatal", ">=", 1, "critical", "Fatal issues detected"),
    AlertRule("warnings_high", "warnings", ">=", 2, "warning", "Multiple warnings"),
    AlertRule("freshness_stale", "freshness_stale", ">=", 1, "warning", "Stale data"),
]
events = evaluate_record(history_record, rules)
```

Supported operators:

```text
> >= < <= == != in truthy
```

Rules can be loaded from JSON:

```json
{
  "alerts": [
    {"name": "fatal_issues", "field": "fatal", "op": ">=", "threshold": 1, "severity": "critical"}
  ]
}
```

Channels:

```text
LogChannel(path)                 append JSONL events
CallbackChannel(fn)              any Python callable
WebhookChannel(url, sender=...)  POST JSON {"text": ..., "event": ...}
```

`AlertDispatcher(channels, dry_run=...)` returns per-channel dispatch records and captures failures without crashing the pipeline.

CLI:

```bash
aqdq alerts --history demo_output/history.jsonl --rules examples/alerts.json \
  --log demo_output/alert_events.jsonl [--webhook-url https://...] [--dry-run]
```

## Interactive dashboard

`write_dashboard` now adds dependency-free client-side filtering to the run history table:

```text
text search across run_id / values
status dropdown filter
visible / total run counter
```

CLI:

```bash
aqdq dashboard --history demo_output/history.jsonl --out dashboard.html
aqdq dashboard --history ... --out ... --no-filter
```

## Benchmark suite

```python
from aqdata_quality.benchmark import run_benchmark, available_engines

result = run_benchmark(files=4, rows_per_file=500, engines=available_engines())
```

CLI:

```bash
aqdq benchmark --files 4 --rows 500 --out benchmark.json
aqdq benchmark --files 4 --rows 500 --engines pandas,polars,duckdb
```

Benchmarked engines:

```text
pandas   read_parquet + check_daily_frame
polars   projected scan_daily_parquet
duckdb   SQL scan_daily_parquet_duckdb
```

Output metrics per engine: files, rows, seconds, rows/second, ok/error and per-file statuses.
The benchmark uses synthetic clean data in a temporary directory unless `--out` is given for JSON results.
