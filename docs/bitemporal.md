# Bitemporal / As-Of Joins

## Why two time dimensions?

Financial data has two different dates:

- **effective date**: the period the value describes (e.g. 2025-12-31);
- **known date**: when the market could observe it (e.g. announcement / revision date).

A single "latest row per stock" join is wrong for historical research: it would use a restated number before the restatement was announced. A single effective-date as-of join is also wrong because it ignores revisions.

`bitemporal_asof_join` requires both conditions:

```text
effective_date <= observation_date
known_at       <= observation_date
```

Among all visible versions, it selects the latest `effective_date`, breaking ties by the latest `known_at`.

## Example

```python
import pandas as pd
from aqdata_quality.joins import bitemporal_asof_join

observations = pd.DataFrame({
    "stock_code": ["000001"] * 5,
    "Date": ["2026-02-01", "2026-03-15", "2026-04-15",
             "2026-05-15", "2026-07-01"],
})

revisions = pd.DataFrame([
    {"stock_code": "000001", "effective_date": "2025-12-30",
     "known_at": "2026-03-31", "eps": 1.00},
    {"stock_code": "000001", "effective_date": "2025-12-30",
     "known_at": "2026-04-30", "eps": 1.10},
    {"stock_code": "000001", "effective_date": "2025-12-30",
     "known_at": "2026-06-30", "eps": 1.15},
])

out = bitemporal_asof_join(
    observations, revisions,
    left_time="Date",
    effective_col="effective_date",
    known_col="known_at",
    by="stock_code",
)
```

Result:

| as of | eps | matched known_at |
| :-- | :-- | :-- |
| 2026-02-01 | no match | - |
| 2026-03-15 | no match | - |
| 2026-04-15 | 1.00 | 2026-03-31 |
| 2026-05-15 | 1.10 | 2026-04-30 |
| 2026-07-01 | 1.15 | 2026-06-30 |

The later revisions do not leak into earlier observations.

## Other join helpers

### `asof_join`

Backward as-of join on one time dimension:

```python
out = asof_join(left, right, left_on="Date", right_on="effective_date", by="stock_code")
```

Supports exact-match control and tolerance through the underlying pandas as-of engine.

### `interval_join`

Matches a left observation to a right effective interval `[start, end)`:

```python
out = interval_join(
    left, right,
    left_time="Date",
    start_col="in_date",
    end_col="out_date",
    by="stock_code",
)
```

This is useful for point-in-time industry membership. A missing/NaT end date is treated as an open-ended interval. If multiple intervals overlap, the latest start wins — matching standard segment-table behaviour.

## Guarantees and limits

Guarantees:

- left row count and order are preserved;
- right rows are filtered by both time dimensions;
- keys never cross-match across stocks;
- no future row can be attached to a past observation.

Limits:

- P0/P1 implementation uses a candidate merge and is best suited to research datasets of moderate size;
- for very large panels, pre-partition by stock and date before joining;
- timezone handling is intentionally simple (naive timestamps, matching common A-share daily data).
