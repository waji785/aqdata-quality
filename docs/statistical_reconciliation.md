# Statistical Outliers and Cross-Source Reconciliation

## Outlier detection

```python
from aqdata_quality.validators import detect_outliers

result = detect_outliers(
    panel,
    "pe_ttm",
    method="mad",
    threshold=4.0,
    window=10,
    min_obs=5,
    date_col="Date",
    group_col="stock_code",
)
print(result.summary())
```

Methods:

```text
mad     median +/- threshold * 1.4826 * MAD
zscore  mean   +/- threshold * std
iqr     Tukey fences Q1 - threshold*IQR, Q3 + threshold*IQR
```

Modes:

- `window == 0`: cross-sectional detection per date (or globally), requiring `min_obs` values in the group;
- `window > 0`: rolling detection per code/group using **only past rows** (`shift(1)`), which keeps outlier flags point-in-time.

The returned `OutlierResult` contains:

```text
flags (index-aligned boolean Series)
flagged count / rate
summary() with samples (index, value, center, scale, date)
```

## Cross-source reconciliation

```python
from aqdata_quality.validators import reconcile_frames

report = reconcile_frames(
    primary_daily,
    reference_daily,
    keys=["Date", "stock_code"],
    value_columns=["close"],
    abs_tol=0.0,
    rel_tol=0.01,
    left_name="primary",
    right_name="reference",
)
```

A mismatch is raised when:

```text
abs(a - b) > abs_tol + rel_tol * max(abs(a), abs(b))
```

Report fields:

```text
left_rows / right_rows / matched_rows
left_only / right_only
issues: value_mismatch (default fatal), missing_value_mismatch, left_only_rows, right_only_rows
metrics: per-column max abs/rel diff, total_mismatches
```

For aggregate reconciliation (daily vs minute sums):

```python
report = reconcile_aggregate(
    daily, minute,
    keys=["Date", "stock_code"],
    value_col="volume",
    agg="sum",
    rel_tol=0.001,
)
```

The synthetic demo injects one 5% error in a reference source and flags exactly one mismatch.

## Sector- and size-neutral outliers

`detect_outliers` also accepts neutralization columns:

```python
result = detect_outliers(
    panel, "pe_ttm", method="mad", threshold=4.0, min_obs=5,
    sector_col="industry",
    size_col="market_cap", size_buckets=5,
)
```

- `sector_col` adds the sector to the cross-sectional/rolling group key;
- `size_col` computes same-date quantile buckets (`size_buckets`) and includes the bucket in the group key;
- size buckets are computed from that date's cross-section, so no future observations leak into the grouping;
- `summary()` reports `sector_neutral`, `size_neutral` and `size_buckets`.

## Multi-vendor quorum reconciliation

```python
from aqdata_quality.validators import reconcile_multi

report = reconcile_multi(
    primary,
    {"vendor_a": frame_a, "vendor_b": frame_b},
    keys=["Date", "stock_code"],
    value_columns=["close"],
    rel_tol=0.01,
    min_agreement=2,
)
```

Behaviour:

- runs pairwise reconcile vs every vendor;
- computes consensus median per key across primary + vendors;
- counts each source that is within tolerance of the median;
- flags `quorum_not_met` when fewer than `min_agreement` sources agree;
- exposes per-vendor reports, deviation counts, quorum failure counts and samples.

The demo uses primary + two vendors: `vendor_a` has one 5% outlier, `vendor_b` agrees with primary; quorum passes (0 failures) and `vendor_a` is reported fatal.
