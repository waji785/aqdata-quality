"""DAG runner with retries, parallel waves, approval gates and audit integration."""
from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional

from ..run.manifest import RunManifestBuilder, new_run_id
from .approval import ApprovalStore
from .dag import PipelineDAG, Task


@dataclass
class TaskResult:
    name: str
    status: str  # ok | failed | pending_approval | rejected | blocked
    duration_s: float = 0.0
    attempts: int = 0
    output: Any = None
    error: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class WorkflowResult:
    pipeline: str
    run_id: str
    status: str
    tasks: List[TaskResult] = field(default_factory=list)
    pending_approvals: List[str] = field(default_factory=list)
    started_at: str = ""
    finished_at: str = ""

    def to_dict(self) -> dict:
        return {
            "pipeline": self.pipeline,
            "run_id": self.run_id,
            "status": self.status,
            "tasks": [t.to_dict() for t in self.tasks],
            "pending_approvals": self.pending_approvals,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


class PipelineRunner:
    """Execute a PipelineDAG, pausing at tasks that require approval.

    A runner instance keeps completed task results so after approving a task
    the same runner can call ``run()`` again and resume without rerunning
    already successful tasks. Use ``reset=True`` for a fresh execution.
    """

    def __init__(
        self,
        dag: PipelineDAG,
        pipeline_name: str = "pipeline",
        approvals: Optional[ApprovalStore] = None,
        manifest_builder: Optional[RunManifestBuilder] = None,
        sleep_fn=time.sleep,
    ):
        self.dag = dag
        self.pipeline_name = pipeline_name
        self.approvals = approvals or ApprovalStore()
        self.manifest_builder = manifest_builder
        self.sleep_fn = sleep_fn
        self.results: Dict[str, TaskResult] = {}

    def _execute(self, task: Task) -> tuple:
        started = time.time()
        last_error = ""
        for attempt in range(1, task.max_retries + 2):
            try:
                output = task.fn()
                return TaskResult(
                    name=task.name,
                    status="ok",
                    duration_s=round(time.time() - started, 3),
                    attempts=attempt,
                    output=output,
                )
            except Exception as exc:
                last_error = f"{type(exc).__name__}: {str(exc)[:300]}"
                if attempt <= task.max_retries and task.retry_delay > 0:
                    self.sleep_fn(task.retry_delay)
        return TaskResult(
            name=task.name,
            status="failed",
            duration_s=round(time.time() - started, 3),
            attempts=task.max_retries + 1,
            error=last_error,
        )

    def run(
        self,
        *,
        run_id: Optional[str] = None,
        auto_approve: bool = False,
        max_workers: int = 1,
        reset: bool = False,
    ) -> WorkflowResult:
        if reset:
            self.results = {}
        run_id = run_id or new_run_id()
        started_at = time.strftime("%Y-%m-%d %H:%M:%S")
        if self.manifest_builder is not None:
            self.manifest_builder.run_id = run_id
        attempted: set[str] = set()
        order = self.dag.topological_order()

        def is_done(name: str) -> bool:
            return name in self.results and self.results[name].status == "ok"

        while True:
            ready = [
                name for name in order
                if name not in attempted
                and not is_done(name)
                and all(is_done(dep) for dep in self.dag.tasks[name].depends_on)
            ]
            if not ready:
                break
            # Only execute tasks whose approval gate is open.
            executable: List[Task] = []
            for name in ready:
                task = self.dag.tasks[name]
                attempted.add(name)
                if task.requires_approval:
                    if self.approvals.is_rejected(self.pipeline_name, name):
                        self.results[name] = TaskResult(
                            name=name, status="rejected",
                            error="approval rejected",
                        )
                        continue
                    if auto_approve and not self.approvals.is_approved(self.pipeline_name, name):
                        self.approvals.approve(
                            self.pipeline_name, name, approver="auto", comment="auto_approve",
                        )
                    if not self.approvals.is_approved(self.pipeline_name, name):
                        self.approvals.request(self.pipeline_name, name, run_id)
                        self.results[name] = TaskResult(
                            name=name, status="pending_approval",
                            error="waiting for approval",
                        )
                        continue
                executable.append(task)

            if executable:
                if max_workers > 1 and len(executable) > 1:
                    with ThreadPoolExecutor(max_workers=max_workers) as pool:
                        futures = {pool.submit(self._execute, t): t for t in executable}
                        for fut in futures:
                            task = futures[fut]
                            result = fut.result()
                            self.results[task.name] = result
                else:
                    for task in executable:
                        self.results[task.name] = self._execute(task)
                for task in executable:
                    result = self.results[task.name]
                    if self.manifest_builder is not None:
                        self.manifest_builder.record_stage(
                            task.name,
                            status=result.status,
                            summary={
                                "attempts": result.attempts,
                                "duration_s": result.duration_s,
                                "error": result.error,
                            },
                        )
            # If every task in this wave paused/failed, loop will find no
            # unattempted ready task next iteration and exit.
            if len(attempted) >= len(order):
                break

        # Mark unresolved tasks as blocked when a dependency is not ok.
        final: List[TaskResult] = []
        for name in order:
            if name in self.results:
                final.append(self.results[name])
                continue
            task = self.dag.tasks[name]
            dep_bad = any(not is_done(dep) for dep in task.depends_on)
            res = TaskResult(
                name=name,
                status="blocked" if dep_bad else "pending_approval",
                error="dependency not completed" if dep_bad else "not attempted",
            )
            self.results[name] = res
            final.append(res)

        pending = [t.name for t in final if t.status == "pending_approval"]
        if any(t.status in ("failed", "rejected") for t in final):
            status = "failed"
        elif pending:
            status = "pending_approval"
        elif any(t.status == "blocked" for t in final):
            status = "blocked"
        else:
            status = "ok"
        return WorkflowResult(
            pipeline=self.pipeline_name,
            run_id=run_id,
            status=status,
            tasks=final,
            pending_approvals=pending,
            started_at=started_at,
            finished_at=time.strftime("%Y-%m-%d %H:%M:%S"),
        )
