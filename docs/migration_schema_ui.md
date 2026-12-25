# Contract Migration and Schema Registry UI

## Migration planning

```python
from aqdata_quality.contracts import ContractMigrator

migrator = ContractMigrator(old_contract, new_contract)
plan = migrator.plan(renames={"vol": "Volume"})
```

The plan reports:

```text
added_columns
required_added
removed_columns
dtype_changes
renames
compatible_without_changes
```

## Applying a migration

```python
new_df, report = migrator.migrate(
    old_df,
    renames={"vol": "Volume"},
    defaults={"adj_factor": 1.0},
    allow_drop=True,
    cast_dtypes=True,
    drop_extra=True,
)
print(report.status)
```

Behaviour:

- renames are validated (source exists, target conflict checked);
- removed columns are fatal unless `allow_drop=True`;
- new columns use explicit defaults or `pd.NA`; a required new column without a default is fatal;
- dtype conversion follows the new contract:
  - datetime, float64, int64, bool, string;
  - cast failures are fatal;
- extra columns are dropped by default or retained with a warning;
- the result is validated against the new contract;
- output columns follow contract order.

## Schema registry UI

`write_schema_ui` renders a self-contained, filterable HTML page from `contracts.json`:

```python
from aqdata_quality.reporting import write_schema_ui

write_schema_ui("contracts.json", "schema_registry.html")
```

CLI:

```bash
aqdq schema-ui --registry contracts.json --out schema_registry.html
```

The page includes:

- datasets and versions;
- schema id and contract hash;
- expandable column list with dtype, nullable and role;
- compatibility vs previous version;
- client-side search by dataset/column and dataset filter (no CDN, no dependencies).

The demo registers synthetic `stock_daily_demo` 1.0.0 and 1.0.1 contracts, migrates 20 rows and writes `schema_registry.html`.

## Ownership annotations and column diff (P4)

`DatasetContract` and `ColumnSpec` accept `owner` fields:

```python
contract = DatasetContract.from_frame(
    df, "stock_daily", version="1.0.0",
    owner="data-platform",
    column_owners={"Close": "market-data", "Volume": "market-data"},
)
```

The schema UI displays:

- dataset owner column and per-column owner labels;
- an owner filter dropdown (`ownerFilter`);
- column-level diff vs the previous version: added (`+`), removed (`-`) and dtype changes (`~`);
- breaking/compatible badge derived from the contract compatibility check.
