# Pipeline DAG Orchestration and Approvals

## DAG

```python
from aqdata_quality.orchestration import PipelineDAG, Task

dag = PipelineDAG([
    Task("validate", validate_fn),
    Task("repair", repair_fn, depends_on=("validate",), requires_approval=True),
    Task("publish", publish_fn, depends_on=("repair",)),
])
```

`PipelineDAG` validates:

- duplicate task names;
- unknown dependencies;
- cycles (raises with the cycle path).

Helpers: `topological_order()`, `roots()`, `leaves()`, `summary()`.

## Approval store

`ApprovalStore` persists approvals in JSON and can append a JSONL audit trail:

```python
from aqdata_quality.orchestration import ApprovalStore

approvals = ApprovalStore("approvals.json", audit_path="approval_audit.jsonl")
approvals.request("daily", "repair", run_id="run-1")
approvals.approve("daily", "repair", approver="alice", comment="checked")
```

CLI:

```bash
aqdq approvals --store approvals.json
aqdq approvals --store approvals.json --pipeline daily \
  --approve repair --approver alice --comment "checked"
```

## Runner

```python
from aqdata_quality.orchestration import PipelineRunner

runner = PipelineRunner(dag, pipeline_name="daily", approvals=approvals)
result = runner.run()
if result.status == "pending_approval":
    print(result.pending_approvals)
```

Features:

- dependency-respecting waves;
- `requires_approval` gates pause the workflow (`pending_approval`);
- rejected approvals fail the task and block dependents;
- `max_retries` and `retry_delay` per task;
- `auto_approve=True` for automated environments;
- `max_workers > 1` runs independent ready tasks in a thread pool;
- successful task results are remembered, so calling `run()` again resumes after approval without rerunning completed tasks;
- optional `RunManifestBuilder` records each task as a manifest stage.

## Statuses

```text
ok
failed
pending_approval
rejected
blocked
```
