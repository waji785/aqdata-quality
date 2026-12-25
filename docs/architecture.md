# Architecture

## Design goal

Convert raw, multi-source market files into **trusted research inputs** with three properties:

1. **Contractual**: each dataset has a declared shape and required fields.
2. **Auditable**: every validation result has an explicit severity and samples.
3. **Point-in-time**: no cleaning operation may use future information.

## Data flow

```text
Raw parquet
  │
  ▼
contracts/schema.py
  - schema fingerprint
  - missing / extra / reorder detection
  - non-destructive normalization
  │
  ▼
validators/
  - daily.py
  - minute.py
  - tick.py
  - QualityReport(fatal, warning, metrics)
  │
  ├── fatal ──────────────► RetryQueue / repair workflow
  │
  ▼
contracts/spec.py + cleaning/policy.py
  - classify columns semantically
  - resolve fill policy
  │
  ▼
cleaning/imputer.py
  - clean_panel (single panel)
  - clean_all_dfs (shared cross-sectional median)
  - NaN / +inf / -inf handling
  │
  ▼
CleaningReport + cleaned parquet
  │
  ▼
freshness/ + provenance/ + catalog/
```

## P4 operational layer

```text
service/jobs.py + api.py
  JobStore -> JobService (priority, persistence, worker) -> ThreadingHTTPServer JSON API
  -> service/scheduler.py
  CronExpression -> ScheduleSpec -> SchedulerRunner
  -> render_crontab / render_kubernetes_cronjob / render_airflow_dag
  -> alerts.py (DurableAlertDispatcher)
  DeliveryStore -> pending / sent / dead_letter with backoff
  -> storage/catalog.py
  LakeCatalog -> snapshots / current pointer / rollback / read_snapshot time travel
  -> validators/statistical.py + cross_source.py
  sector/size neutral outliers -> reconcile_multi quorum report
  -> benchmark.py + reporting/schema_ui.py
  tracemalloc memory profile; owner annotations + column diff UI
```

## P3 operational layer

```text
storage/lake.py + storage/backends.py
  PartitionedParquetStore -> LocalStorage / S3Storage (date or year_month layout)
  -> orchestration/dag.py + approval.py + runner.py
  PipelineDAG -> ApprovalStore -> PipelineRunner (retries, parallel waves, resume)
  -> validators/statistical.py + cross_source.py
  PIT rolling / cross-sectional outliers + reconciliation reports
  -> contracts/migration.py + reporting/schema_ui.py
  ContractMigrator + filterable schema registry HTML
  -> alerts.py
  AlertRule -> AlertDispatcher -> LogChannel / CallbackChannel / WebhookChannel
  -> benchmark.py
  pandas / Polars / DuckDB daily scan benchmark
```

## P2 operational layer

```text
contracts/contract.py
  DatasetContract + ContractRegistry (versioned schema, compatibility)
  -> lineage/graph.py
  LineageGraph (dataset + column mappings, Mermaid / JSON)
  -> repair/executor.py
  RepairRunner + DeduplicateDateExecutor (dry-run, queue status, audit trail)
  -> incremental.py
  IncrementalQualityGate (watermark, seen dates, schema drift, duplicates)
  -> backends/duckdb_scan.py
  DuckDB SQL validation + partition summary
  -> reporting/dashboard.py
  HTML dashboard from JSONL history
```

## P1 operational layer

```text
LocalParquetAdapter (adapters/local.py)
  -> schema contracts
  -> QualityGate + RuleConfig
  -> clean_panel / clean_all_dfs
  -> joins/asof.py (asof_join, bitemporal_asof_join, interval_join)
  -> run/manifest.py (RunManifestBuilder, SHA-256 artifacts)
  -> reporting/history.py (HistoryStore, sparkline_svg)
  -> reporting/html.py (self-contained report)
```

Optional acceleration:

```text
validators/fast_scan.py:
  Polars projected-column scan for daily parquet
  exposed through scan_daily_path(engine="auto"|"pandas"|"polars")
```

## Module boundaries

### `contracts/`

- `DatasetSpec` defines keys, required columns, date column, frequency and bars per day.
- `schema.py` computes stable schema IDs and performs value-free normalization.

**Non-goal**: `normalize_frame` does not impute values.

### `adapters/`

`LocalParquetAdapter` loads local daily/minute parquet with optional vendor
column mapping. It never normalizes units implicitly and never bundles vendor
data.

### `service/`

- `JobStore` / `JobService`: JSON job persistence, priorities, worker thread, default validate/benchmark handlers;
- `make_api_server`: dependency-free ThreadingHTTPServer JSON API (`/health`, `/jobs`, `/jobs/{id}`, `/jobs/run-pending`), optional X-API-Key;
- `CronExpression`, `ScheduleSpec`, `SchedulerRunner`, external adapters for crontab / Kubernetes / Airflow.

### `alerts.py` (durable delivery)

`DurableAlertDispatcher` adds persistent deliveries, attempts, backoff, `pending`, `sent` and `dead_letter` states.

### `storage/` (catalog)

`LakeCatalog` stores immutable snapshot manifests and a current pointer with history, rollback and time-travel reads; `PartitionedParquetStore(immutable_versions=True)` avoids replacing historical part files.

### `storage/`

- `StorageBackend`, `LocalStorage`, `S3Storage`
- `PartitionedParquetStore`: date / year_month partitions, `_manifest.json`, range reads.

### `orchestration/`

- `Task`, `PipelineDAG` (cycle/dependency validation)
- `ApprovalStore` (persistent approvals + audit JSONL)
- `PipelineRunner` (retries, approval gates, parallel ready waves, resume).

### `alerts.py` and `benchmark.py`

- alert rule evaluation and dependency-free channels (log / callback / webhook);
- pandas / Polars / DuckDB synthetic validation benchmark.

### `contracts/contract.py`

- `DatasetContract`: versioned columns, dtypes, nullable flags, keys, required columns, hash.
- `ContractRegistry`: persistent JSON registry + compatibility checks.
- `validate_frame`: missing columns, dtype mismatch, null primary keys, non-nullable violations.

### `lineage/`

`LineageGraph` stores nodes/edges and column mappings; supports `ancestors`,
`descendants`, `column_lineage`, JSON persistence and Mermaid export.

### `repair/`

- `RetryQueue`: JSON queue with action/payload, attempts and status updates.
- `RepairRunner`: dispatches handlers by action, supports dry-run, writes audit JSONL.
- `DeduplicateDateExecutor`: safe local parquet deduplication.

### `incremental.py`

`IncrementalQualityGate` combines validators with watermark state, duplicate
partition detection, out-of-order policy and schema-drift blocking.

### `backends/`

Optional DuckDB SQL validation and per-date partition summaries.

### `reporting/dashboard.py` and `schema_ui.py`

`write_dashboard` reads `HistoryStore` JSONL and renders a standalone HTML
dashboard with inline SVG trends and client-side history filtering.
`write_schema_ui` renders a filterable contract registry page from `contracts.json`.

### `validators/`

Validators are pure functions over a frame or parquet path. They do not write data and do not repair data.

- `check_daily_frame`
- `check_minute_frame`
- `check_tick_frame`
- `RuleConfig` overrides severity or disables checks
- `scan_daily_parquet` / `scan_daily_path` use Polars when available
- `QualityGate.enforce` raises `QualityFatal` when required.

### `joins/`

- `asof_join`: backward single-time as-of join
- `bitemporal_asof_join`: requires `effective <= t` and `known <= t`
- `interval_join`: matches `[start, end)` membership intervals

### `run/` and reporting history

- `RunManifestBuilder` records stages, timing, artifacts and SHA-256 hashes
- `HistoryStore` stores append-only JSONL run metrics
- `sparkline_svg` renders a dependency-free inline chart

### `cleaning/`

- `classifier.py` maps column names to semantic categories and usage types.
- `policy.py` resolves global settings plus per-column overrides.
- `imputer.py` implements the fill sequence.
- `report.py` produces structured and printable statistics.

### `freshness/`

Checks whether a dataset's latest date is within a trading-day SLA. It can use a supplied trading calendar or default to business days.

### `provenance/`

Append-only JSONL sidecar. This decouples "what data is" from "where it came from". A row can be traced to source, date, evidence and checksum.

### `catalog/`

Scans parquet files for row/column counts, date range and schema fingerprint. Useful for inventory and drift detection.

### `repair/`

A JSON-backed retry queue. It is intentionally small; production deployments can replace it with an orchestrator.

## Failure semantics

| Condition | Behavior |
| :-- | :-- |
| Required columns missing | `fatal` |
| Duplicate daily date | `fatal` |
| OHLC inconsistency | `fatal` |
| Negative volume | `fatal` |
| Severe minute partial day | `fatal` |
| Missing tick date | `fatal` |
| Extreme return | `warning` (unless explicitly allowed) |
| Mild minute partial day | `warning` |
| Missing expected minute date | `warning` |
| Dense non-finite after cleaning | `CleaningError` |
| Price/volume missing | preserved, not repaired |

## Extension points

1. Add a `DatasetSpec` in `contracts/spec.py`.
2. Add a validator in `validators/` returning `QualityReport`.
3. Add a semantic category or policy in `cleaning/`.
4. Add a freshness rule in `freshness/`.
5. Wire a new command in `cli.py`.

## Thread-safety and scale

The P0 implementation favors clarity and deterministic behavior over large-scale throughput. For production scale:

- scan only required parquet columns;
- use date partitioning;
- replace pandas group operations with DuckDB/Polars;
- process partitions independently;
- persist run manifests.

These improvements preserve the public contract and report schema.
