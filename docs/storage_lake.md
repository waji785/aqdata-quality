# Partitioned Parquet Lake and Object Storage

## Storage abstraction

All lake operations go through a tiny byte-oriented backend protocol:

```text
StorageBackend
  write_bytes(path, data)
  read_bytes(path)
  exists(path)
  list(prefix)
  delete(path)
```

Built-in backends:

```text
LocalStorage(root)      atomic local filesystem writes + path traversal guard
S3Storage(bucket, ...)  S3-compatible object storage via boto3, or inject a custom client
```

`S3Storage` accepts an injected client so tests and private endpoints do not need network access:

```python
from aqdata_quality.storage import S3Storage

backend = S3Storage("my-bucket", prefix="warehouse", client=custom_client)
```

For real AWS S3 install the optional extra:

```bash
python -m pip install -e ".[s3]"
```

## Partitioned store

```python
from aqdata_quality.storage import LocalStorage, PartitionedParquetStore

store = PartitionedParquetStore(LocalStorage("warehouse"), layout="date")
parts = store.write(cleaned_df, "stock_daily")
out = store.read("stock_daily", start="2026-01-05", end="2026-01-07",
                 columns=["Date", "stock_code", "close"])
```

Layouts:

```text
date:       <dataset>/date=YYYY-MM-DD/part-000.parquet
year_month: <dataset>/year=YYYY/month=MM/part-000.parquet
```

Each dataset has a `_manifest.json`:

```text
dataset / layout / date_col
partitions:
  partition key -> path / rows / date_min / date_max
                 / schema_id / bytes / sha256 / updated_at
```

Benefits:

- date-range reads only touch matching partitions;
- row count, schema id and checksum are inspectable without reading data;
- the same `PartitionedParquetStore` works on local disk and S3;
- writes are idempotent when `overwrite=True` (default).

The demo writes the cleaned panel to `demo_output/lake/panel_cleaned/` and reads it back.

For catalog snapshots, immutable part files, time travel and rollback see
[`lake_catalog.md`](lake_catalog.md).
