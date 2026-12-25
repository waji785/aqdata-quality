# Repair Executors and Audit Trail

The repair layer separates three concerns:

```text
retry queue -> action handler -> audit trail
```

## Queue

`RetryQueue` stores pending tasks as JSON with atomic replacement:

```python
from aqdata_quality.repair import RetryQueue

q = RetryQueue("repair_queue.json")
q.enqueue(
    "stock_daily",
    "000002",
    reason="duplicate_date",
    action="deduplicate_date",
    payload={"path": "daily/000002.parquet"},
)
```

Tasks are deduplicated by `(dataset, key)` and track attempt counts.

## Executor runner

`RepairRunner` dispatches each pending item by `action`:

```python
from aqdata_quality.repair import DeduplicateDateExecutor, RepairRunner

runner = RepairRunner(
    q,
    handlers={"deduplicate_date": DeduplicateDateExecutor()},
    audit_path="repair_audit.jsonl",
    run_id="run-001",
)
records = runner.execute_pending(dry_run=False)
```

Built-in executor:

```text
DeduplicateDateExecutor
  reads payload.path
  removes duplicate Date rows (keep=last by default)
  writes atomically
  returns rows_before / rows_after / evidence
```

Custom handlers are any callable taking the queue item and returning `RepairResult`.

## Dry run and failure handling

```python
runner.execute_pending(dry_run=True)  # marks skipped, does not touch files
```

- unknown action -> `failed`, queue status `failed`;
- handler exception -> `failed` with error message;
- successful handler -> queue status `done`.

## Audit trail

Every execution appends one JSON line:

```text
run_id / timestamp / dataset / key / action / reason
dry_run / status / duration_s / result
```

The demo repairs its injected duplicate-date file (`21 -> 20` rows) and writes:

```text
demo_output/repair_audit.jsonl
demo_output/demo_data/repair_demo/000002.parquet
```

This design keeps repair side effects explicit, testable and reviewable rather than hidden in validation code.
