# Quality Rules

## Severity model

```text
fatal   -> partition must not be published
warning -> publish allowed, issue must be visible in the report
info    -> diagnostic only
```

A `QualityReport` has:

```text
status = fatal if any fatal issue
       = warn  if any warning
       = ok    otherwise
```

`QualityGate.enforce(report)` raises `QualityFatal` for fatal reports.

## Daily bars

Spec: `STOCK_DAILY`

Required columns:

```text
Date, Open, High, Low, Close, PreClose, Volume
```

Checks:

| Check | Severity | Condition |
| :-- | :-- | :-- |
| `empty_frame` | fatal | no rows |
| `missing_columns` | fatal | required column absent |
| `invalid_date` | fatal | Date cannot be parsed |
| `duplicate_date` | fatal | duplicate Date |
| `date_not_sorted` | warning | Date not ascending |
| `nonpositive_*` | fatal | Open/High/Low/Close/PreClose <= 0 |
| `negative_volume` | fatal | Volume < 0 |
| `null_volume` | warning | Volume null |
| `negative_amount` | fatal | Amount < 0 |
| `null_amount` | warning | Amount null |
| `high_inconsistent` | fatal | High < max(Open, Close, Low) |
| `low_inconsistent` | fatal | Low > min(Open, Close, High) |
| `high_lt_low` | fatal | High < Low |
| `extreme_return` | warning | abs(Close/PreClose - 1) > threshold |

`allowed_extreme_dates` can suppress known corporate-action or event dates.

## Minute bars

Specs: `MIN1_BARS`, `MIN30_BARS`, `MIN30_ADJ`

Required columns:

```text
Date, Time, open, high, low, close, vol
(+ adj_factor for MIN30_ADJ)
```

Checks:

| Check | Severity | Condition |
| :-- | :-- | :-- |
| `missing_columns` | fatal | required column absent |
| `invalid_date` | fatal | date cannot be parsed |
| `duplicate_bar_time` | fatal | duplicate Date + Time |
| `partial_day` | fatal | bars < 50% of expected |
| `partial_day` | warning | bars < expected but >= 50% |
| `missing_minute_dates` | warning | expected trading date absent |
| `high_inconsistent` | fatal | High < max(Open, Close, Low) |
| `low_inconsistent` | fatal | Low > min(Open, Close, High) |
| `high_lt_low` | fatal | High < Low |
| `nonpositive_*` | fatal | OHLC <= 0 |
| `negative_volume` | fatal | vol < 0 |
| `null_volume` | warning | vol null |
| `nonpositive_adj_factor` | fatal | adj_factor <= 0 |

Suspended days can be excluded by passing `traded_dates`. Only dates with positive daily volume should require minute bars.

## Tick coverage

Spec: `TICK_TDX`

Required columns:

```text
code, date, time, price, vol, buyorsell
```

Checks:

| Check | Severity | Condition |
| :-- | :-- | :-- |
| `empty_frame` | fatal | no rows |
| `missing_columns` | fatal | required column absent |
| `missing_tick_dates` | fatal | expected date has no rows |
| `tick_low_rows` | fatal | daily rows below threshold |
| `tick_low_codes` | fatal | daily codes below 50% of universe |
| `tick_low_codes` | warning | daily codes below 80% of universe |

## Schema variants

`schema_id` is a short fingerprint of the ordered column list. `diff_schema` classifies a frame as:

```text
canonical
reorder_only
missing_columns
extra_columns
mixed
```

`normalize_frame` places canonical columns first and adds missing canonical columns as `NA` without imputing values or dropping rows.

## Adding a rule

1. Add a check to the appropriate validator.
2. Use `report.add(check, severity, count, detail, samples)`.
3. Avoid mutating input data.
4. Add a unit test.
5. Document the severity and rationale.
