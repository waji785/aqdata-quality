# Versioned Dataset Contracts

A `DatasetContract` is a versioned, machine-readable description of a dataset:

```text
dataset name
version
columns: name / dtype / nullable / role / description
primary keys
date column
frequency / bars_per_day
required columns
validation rules
schema_id
contract_hash
```

## Create a contract from a frame

```python
from aqdata_quality.contracts import DatasetContract

contract = DatasetContract.from_frame(
    df,
    dataset="stock_daily",
    version="1.0.0",
    keys=("Date",),
    date_col="Date",
    required_cols=("Date", "Open", "High", "Low", "Close", "PreClose", "Volume"),
)
```

## Validate a frame against a contract

```python
report = contract.validate_frame(df)
assert report.status == "ok"
print(report.to_dict())
```

Checks:

- required columns exist;
- dtypes match the declared contract (integer is accepted for float);
- primary keys contain no nulls;
- non-nullable columns contain no nulls;
- date column is ascending (warning);
- extra columns are allowed by default and reported as `info`.

## Persistent registry

```python
from aqdata_quality.contracts import ContractRegistry

registry = ContractRegistry("contracts.json")
registry.register(contract)
loaded = registry.get("stock_daily", "1.0.0")
```

Compatibility check:

```python
compat = registry.check_compatibility(old_contract, new_contract)
if compat["breaking"]:
    print(compat["removed_columns"], compat["dtype_changes"])
```

Breaking changes are:

- removed columns;
- changed dtype families for existing columns.

Added columns are reported but are not treated as breaking by default.

## Why version contracts?

Schema drift is often silent. A contract turns assumptions into data:

- CI can compare the new schema against the previous version;
- a pipeline can reject an incompatible upstream change before writing;
- documented versions make historical research reproducible.
