# Lake Catalog: Snapshots, Time Travel and Rollback

`LakeCatalog` adds Iceberg/Delta-style metadata on top of `PartitionedParquetStore`.

## Immutable data files

Enable `immutable_versions=True` so overwriting a partition creates a new part file instead of replacing the previous one:

```python
from aqdata_quality.storage import (
    LakeCatalog, LocalStorage, PartitionedParquetStore,
)

store = PartitionedParquetStore(
    LocalStorage("warehouse"), layout="date", immutable_versions=True,
)
catalog = LakeCatalog(store.backend)

store.write(df_v1, "prices")
v1 = catalog.commit("prices", store, operation="initial_write")

store.write(df_v2, "prices")
v2 = catalog.commit("prices", store, operation="overwrite")
```

Each commit writes an immutable snapshot manifest:

```text
<dataset>/_snapshots/v000001.json
<dataset>/_snapshots/v000002.json
```

and updates `_catalog.json` at the lake root:

```text
tables.<dataset>.current = snapshot_id
tables.<dataset>.snapshots = [snapshot...]
```

Snapshot fields:

```text
dataset / version / snapshot_id / parent
operation / layout / date_col
partitions / rows / bytes / date_min / date_max
schema_ids / manifest_path / created_at / metadata
```

## Time travel

```python
old = catalog.read_snapshot("prices", store, 1)    # version 1 data
new = catalog.read_snapshot("prices", store)       # current catalog snapshot
filtered = catalog.read_snapshot("prices", store, 1, start="2026-01-05")
```

Time travel reads the snapshot manifest and then the exact immutable part files listed there.

## Rollback

```python
catalog.rollback("prices", 1)
assert catalog.current("prices").version == 1
```

Rollback changes the catalog's `current` pointer only; it does not delete newer files or snapshots, so roll-forward is possible.

## Inspection

```python
catalog.tables()          # per-dataset current version, versions count, rows
catalog.history("prices") # all snapshots in commit order
catalog.current("prices") # current TableSnapshot
```

## Limitations

- there is no automatic garbage collection of unreferenced immutable part files yet;
- snapshot metadata is JSON manifests rather than a full Iceberg/Delta transaction log;
- concurrent writers are not coordinated (single-writer assumption).
