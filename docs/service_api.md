# Local Job Service and HTTP API

## Job service

`JobService` provides a persistent job queue with pluggable handlers:

```python
from aqdata_quality.service import JobStore, JobService

service = JobService(JobStore("jobs.json"))
service.register("my_task", lambda params: {"ok": True, "params": params})
job = service.submit("my_task", {"x": 1}, priority=5)
service.run_pending()
```

Features:

- JSON-persisted job records (`queued | running | ok | failed`);
- priority ordering (`priority` desc, then creation time);
- optional background worker (`start_worker` / `stop_worker`);
- handler exception capture without crashing the service;
- default handlers: `validate` (daily or minute parquet) and `benchmark`.

Built-in factory:

```python
from aqdata_quality.service import default_service

service = default_service(
    store_path="jobs.json",
    allowed_roots=["/srv/market-data"],  # validate path allowlist
)
```

Path checks apply to validate jobs; paths outside the configured roots fail with `PermissionError`.

## HTTP API

```python
from aqdata_quality.service import default_service, make_api_server

service = default_service(store_path="jobs.json", allowed_roots=["."])
server = make_api_server(service, host="127.0.0.1", port=8765, api_token="secret")
server.serve_forever()
```

CLI:

```bash
aqdq serve --host 127.0.0.1 --port 8765 \
  --jobs-store jobs.json --allowed-root . --token secret
```

Endpoints:

```text
GET  /health
GET  /jobs?status=ok&limit=20
GET  /jobs/{id}
POST /jobs
POST /jobs/run-pending
```

`POST /jobs` body:

```json
{
  "kind": "validate",
  "params": {
    "path": "data/daily/000001.parquet",
    "dataset": "stock_daily",
    "engine": "pandas"
  },
  "priority": 1,
  "run": true
}
```

`run` defaults to `true` (execute immediately and return the completed job). Set `run: false` to enqueue for `POST /jobs/run-pending` or the background worker.

Security notes:

- bind to `127.0.0.1` by default;
- optional `X-API-Key` header check via `api_token`;
- request bodies are limited to 1 MiB;
- validate paths are restricted by `allowed_roots`.

## External scheduler adapters

`aqdq scheduler` renders the same schedule definitions for external schedulers.

Schedule JSON:

```json
{
  "schedules": [
    {
      "name": "daily_update",
      "cron": "0 17 * * 1-5",
      "command": "aqdq demo --out-dir demo_output"
    }
  ]
}
```

Render formats:

```bash
aqdq scheduler --config schedules.json --format crontab --out crontab.txt
aqdq scheduler --config schedules.json --format kubernetes --out cronjob.yaml \
  --name daily-update --image aqdata-quality:latest --namespace data
aqdq scheduler --config schedules.json --format airflow --out dag.py --dag-id aq_daily
```

`CronExpression` supports 5-field cron (`*`, lists, ranges, steps, weekday 0/7=Sunday) and exposes `matches(dt)` / `next_run(after)`.

`SchedulerRunner` evaluates due schedules at a given time, records state (prevents running the same schedule twice in one minute), and writes an optional JSONL audit trail:

```python
from aqdata_quality.service import SchedulerRunner, load_schedules

runner = SchedulerRunner(
    load_schedules("schedules.json"),
    handlers={"daily_update": lambda spec: run_daily()},
    state_path="scheduler_state.json",
    audit_path="scheduler_audit.jsonl",
)
runner.run_due()          # normal execution
runner.run_due(dry_run=True)
```
