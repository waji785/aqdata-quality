# Durable Alert Delivery and Dead-Letter Queue

`DurableAlertDispatcher` persists alert deliveries as JSON and supports retries with exponential backoff plus a dead-letter state.

```python
from aqdata_quality.alerts import (
    CallbackChannel,
    DurableAlertDispatcher,
    LogChannel,
)

dispatcher = DurableAlertDispatcher(
    [LogChannel("alerts.jsonl"), CallbackChannel(my_handler)],
    "alert_state.json",
    max_attempts=3,
    base_delay=30.0,   # seconds; attempts wait base_delay * 2**(attempts-1)
)
records = dispatcher.dispatch(events)
```

Behaviour:

- `dispatch(events)` enqueues one delivery per (event, channel) and attempts it once;
- failed deliveries remain `pending`, with `attempts`, `last_error` and `next_attempt_at`;
- `retry_pending()` retries only due deliveries;
- after `max_attempts`, status becomes `dead_letter` and records are retained;
- `pending()`, `dead_letters()`, `all_records()` inspect state;
- `dry_run=True` returns simulated records without writing state or sending;
- state is loaded on construction, so retries can run in a separate process/cron job.

Delivery statuses:

```text
pending
sent
dead_letter
```

CLI:

```bash
# enqueue + first attempt
aqdq alerts --history demo_output/history.jsonl --rules examples/alerts.json \
  --log demo_output/alert_events.jsonl --state demo_output/alert_state.json

# retry pending deliveries later (e.g. from a scheduler)
aqdq alerts --state demo_output/alert_state.json --log demo_output/alert_events.jsonl \
  --retry-pending
```

Webhook payloads remain `{"text": ..., "event": {...}}` for Slack/Feishu-compatible receivers.
The state file stores events and errors; secrets are not included.
