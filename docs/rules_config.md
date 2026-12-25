# Rule Configuration

Every validation issue has a `check` name and a default severity:

```text
info
warning
fatal
```

A `RuleConfig` can:

- downgrade or upgrade a severity;
- disable a rule;
- be passed to validators, `QualityGate`, or the CLI.

## Example

```json
{
  "rules": {
    "extreme_return": {
      "severity": "info"
    },
    "null_amount": {
      "enabled": false
    }
  }
}
```

Python:

```python
from aqdata_quality.contracts.rules import RuleConfig
from aqdata_quality.validators import check_daily_frame, QualityGate

rules = RuleConfig.from_dict({
    "rules": {
        "extreme_return": {"severity": "info"},
        "null_amount": {"enabled": False},
    }
})

report = check_daily_frame(df, code="000001", rules=rules)
gate = QualityGate(rules=rules)
```

CLI:

```bash
aqdq validate \
  --input demo_output/demo_data/daily/000001.parquet \
  --dataset stock_daily \
  --rules examples/rules.json
```

## Behaviour

- `enabled: false` removes matching issues from the report.
- `severity: "info"` keeps the issue but does not make the report `warn` or `fatal`.
- `severity: "fatal"` promotes the issue and makes `QualityGate.enforce` reject the partition.
- Invalid severity values raise `ValueError`.

## Recommended use

Use rule overrides for **documented, intentional exceptions**, not for hiding systematic errors:

- downgrade a known IPO or corporate-action extreme return;
- disable a noisy optional field rule for a legacy source;
- promote a critical invariant to `fatal` in a stricter environment.

Keep the config in version control with the data pipeline so a review can see why a rule differs from the default.
