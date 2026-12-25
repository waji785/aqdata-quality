# Point-in-Time (PIT) Guarantees

## Why PIT matters

A backtest or factor study can look excellent because the cleaning step leaked future information. Common leaks include:

- `groupby(stock).fillna(method="bfill")` filling past rows with future values;
- using a full-sample mean/median as a feature replacement;
- joining financial statements by report period instead of announcement date;
- using a static industry map for historical dates;
- using the current constituent list to define historical universes;
- forward-filling a snapshot from a date after the observation.

## Invariants in `aqdata_quality`

### 1. Cross-sectional median is same-day only

For each date `t`, the median of a dense feature is computed only from finite observations at date `t`.

```python
daily_median = values.groupby(date).transform(
    lambda s: s.median() if s.notna().sum() >= min_cross else np.nan
)
```

No full-sample statistic is used.

### 2. Forward fill is history-only

```python
values.groupby(code).ffill()
```

Only values from dates `<= t` can reach date `t`.

### 3. Market-level values are date-ordered

For market-level columns, the cleaner takes a same-day value (median across available stocks) and carries the latest available date forward. It does not backfill from future dates.

### 4. Missingness is preserved as information

When `add_na_flags=True`, `_na_<column>` records whether a cell was originally non-finite. Downstream models may choose to ignore or weight imputed values.

### 5. Price and volume are never fabricated

`PRICEVOL` columns are left untouched. A missing price/volume bar should be handled by the research universe or suspension logic, not by synthetic values.

## Explicit test

`tests/test_cleaning.py` contains a test that constructs two versions of the same panel:

- version A: future dense values are small;
- version B: future dense values are huge.

The test asserts that the fill for date `t` is identical in both versions, proving that future values cannot affect the past.

```python
self.assertAlmostEqual(low.loc[0, "pe_ttm"], 15.0)
self.assertAlmostEqual(high.loc[0, "pe_ttm"], 15.0)
```

## Bitemporal joins

Cleaning preserves a single observation date. Joining revised fundamentals
requires two time dimensions:

```text
effective_date <= observation_date
known_at       <= observation_date
```

`aqdata_quality.joins.bitemporal_asof_join` enforces both constraints and
selects the latest visible version. See `docs/bitemporal.md`.

`interval_join` handles membership intervals such as industry classification
with `[in_date, out_date)` semantics.

## Boundaries

PIT in this package covers the cleaning layer. Downstream joins must still respect their own as-of rules:

- financial statements: join by `ann_date` (or `f_ann_date`), not `end_date`;
- industry membership: use segment tables with `in_date` and `out_date`;
- analyst revisions: use publication date;
- index membership: use historical membership;
- universe construction: avoid survivorship bias.

The `aqdata_quality` cleaning layer is designed to preserve those dates and not overwrite them.
