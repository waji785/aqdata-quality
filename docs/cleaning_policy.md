# Cleaning Policy

## Semantic categories

| Category | Meaning | Examples | Default fill |
| :-- | :-- | :-- | :-- |
| `EVENT` | Sparse event value | `net_buy`, `dragon_tiger_net_buy` | `zero` |
| `FLAG` | Binary state / indicator | `is_limit_up`, `*_flag` | `zero` |
| `SNAPSHOT` | Low-frequency state valid until updated | `margin_balance`, `pledge_ratio` | per-code `ffill_zero` |
| `MARKET` | Broadcast market state | `mkt_ret`, `north_money`, `fx_rate` | date `ffill_zero` |
| `DENSE` | Dense numerical feature | `pe_ttm`, `alpha044`, financial ratios | `cross_median_ffill_zero` |
| `PRICEVOL` | Tradable price or volume | `close`, `open`, `volume` | `none` |

Unknown numeric columns fall back to `DENSE` (safe default), while non-numeric columns are skipped.

## Fill methods

| Fill | Behavior |
| :-- | :-- |
| `zero` | replace non-finite with `0` |
| `ffill` | per-code forward fill only |
| `ffill_zero` | per-code forward fill, then `0` |
| `cross_median_zero` | same-day cross-sectional median, then `0` |
| `cross_median_ffill_zero` | same-day cross-sectional median, then per-code ffill, then `0` |
| `none` | leave untouched |

`min_cross` controls the minimum number of finite observations required before a same-day median is used. If the count is below `min_cross`, the daily median is treated as missing.

## Non-finite values

The implementation tests `np.isfinite`, not just `pd.isna`. This catches:

- `NaN`
- `+inf`
- `-inf`

For `PRICEVOL` columns, non-finite values are preserved because fabricating prices or volumes is not safe.

## Missingness indicators

With `add_na_flags=True` (or a per-column override), the cleaner adds:

```text
_na_<column> = 1 if the original value was non-finite, else 0
```

This allows downstream models to distinguish an observed value from an imputed value.

## Point-in-time invariants

### Same-day cross-sectional median

```text
At date t:
  median = median(feature of finite stocks at date t)
  never use t+1, t+2, ...
```

The test suite changes future values by orders of magnitude and asserts that past fills are unchanged.

### History-only forward fill

```text
At date t:
  fill from the most recent finite value at date <= t for the same stock
```

The cleaner never uses a later update to fill an earlier point.

### Market-level fill

For `MARKET`, the cleaner computes a same-day value across stocks if present and then carries the latest available date forward. It does not backfill leading missing dates by default unless a fill policy requests zero fallback.

## Policy configuration

```json
{
  "add_na_flags": true,
  "cross_median": true,
  "allow_ffill": true,
  "min_cross": 20,
  "overrides": {
    "pe_ttm": {
      "semantic": "DENSE",
      "fill": "cross_median_ffill_zero",
      "add_na_flag": true
    },
    "close": {
      "semantic": "PRICEVOL",
      "fill": "none"
    }
  }
}
```

```python
from aqdata_quality.cleaning import CleaningPolicy

policy = CleaningPolicy.from_dict(config)
result = clean_panel(df, policy=policy)
```

## Adding a new column

1. Add the column to the appropriate set in `classifier.py`, or provide a `ColumnPolicy` override.
2. Decide semantic type and fill method.
3. Add a unit test for the desired behavior.
4. If missingness is informative, enable `add_na_flag`.

## Why not fill everything with zero?

Filling a valuation ratio with zero creates a fake "extremely cheap" stock. Filling a price with zero creates a fake -100% return. Filling a snapshot with zero destroys the state that remains valid between updates. The policy exists to prevent these failure modes.
