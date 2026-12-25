# Run Manifests and History

## Run manifest

`RunManifestBuilder` records a reproducible description of a pipeline run:

```python
from aqdata_quality.run import RunManifestBuilder

b = RunManifestBuilder("daily_update")

with b.stage("validate") as stage:
    # run validation
    stage.summary["reports"] = 5000

b.add_artifact("cleaned_panel", "cleaned.parquet", "parquet", rows=5000)
b.finish("ok")
b.write("run_manifest.json", history_path="run_history.jsonl")
```

Each manifest contains:

```text
run_id
command
version
started_at / finished_at
status
stages:
  name / status / duration_s / summary / error
artifacts:
  name / path / kind / bytes / rows / sha256
metrics
```

Artifacts are hashed with SHA-256 so downstream results can prove which input they used.

The CLI supports `--manifest` on `validate` and `clean`:

```bash
aqdq validate --input daily/000001.parquet --dataset stock_daily --manifest manifest.json
aqdq clean --input panel.parquet --output cleaned.parquet --manifest clean_manifest.json
```

## History store

`HistoryStore` is an append-only JSONL store for periodic quality metrics:

```python
from aqdata_quality.reporting.history import HistoryStore, sparkline_svg

store = HistoryStore("history.jsonl")
store.append({
    "run_id": "run-001",
    "fatal": 0,
    "warnings": 8,
    "cleaning_na_before_pct": 3.2,
    "cleaning_na_after_pct": 0.4,
})
```

The built-in HTML renderer accepts an inline `chart_svg` section produced by `sparkline_svg`, so no JavaScript or external chart library is needed.

This makes it easy to show quality trends across runs:

```text
NA before -> NA after
fatal / warning counts
freshness stale count
```
