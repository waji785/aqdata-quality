# Incremental / Streaming Quality Gate

`IncrementalQualityGate` adds batch-level state on top of the per-frame validators.

## State tracked

```text
dataset
schema_id
watermark          latest accepted date
seen_dates         accepted partitions
rows               accepted row count
updated_at
```

State is persisted atomically as JSON.

## Usage

```python
from aqdata_quality.incremental import IncrementalQualityGate

gate = IncrementalQualityGate(
    spec=STOCK_DAILY,
    state_path="state/stock_daily.json",
    allow_out_of_order=False,
)

result = gate.process(batch_df, code="000001")
if not result.accepted:
    print(result.report.to_dict())
```

## Rejection rules

A batch is rejected when:

- the underlying frame validator reports a `fatal` issue;
- a date in the batch was already accepted (`duplicate_partition`);
- a date is older than the current watermark (`out_of_order_partition`, unless `allow_out_of_order=True`);
- the schema id changed (`schema_drift`, when `strict_schema=True`).

Accepted batches update the watermark, seen dates and accepted row count, then persist state.

## Result object

```text
accepted
report
watermark_before / watermark_after
new_dates
duplicate_dates
out_of_order
persisted
state
```

## Example lifecycle

```text
batch 2026-01-05, 2026-01-06  -> accepted, watermark=2026-01-06
batch 2026-01-06              -> rejected duplicate_partition
batch 2026-01-07              -> accepted, watermark=2026-01-07
```

This provides a lightweight streaming/idempotency guard for daily and minute loads without requiring a distributed scheduler.
