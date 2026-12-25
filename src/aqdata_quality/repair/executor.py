"""Pluggable repair executors with a persistent audit trail."""
from __future__ import annotations

import json
import os
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional

import pandas as pd

from .queue import RetryQueue


@dataclass
class RepairResult:
    status: str = "ok"  # ok | skipped | failed
    message: str = ""
    rows_before: int = 0
    rows_after: int = 0
    artifact: str = ""
    evidence: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)


class DeduplicateDateExecutor:
    """Remove duplicate date rows from a local parquet file.

    The task payload must provide ``path``. Optional keys:

    * ``output``: destination path (defaults to overwriting ``path``)
    * ``date_col``: defaults to ``Date``
    * ``keep``: defaults to ``last``
    """

    action = "deduplicate_date"

    def __init__(
        self,
        date_col: str = "Date",
        keep: str = "last",
    ):
        self.date_col = date_col
        self.keep = keep

    def __call__(self, item: Mapping[str, Any]) -> RepairResult:
        payload = dict(item.get("payload") or {})
        path = payload.get("path")
        if not path:
            return RepairResult(status="failed", message="payload.path is required")
        src = Path(path)
        if not src.exists():
            return RepairResult(status="failed", message=f"file not found: {src}")
        date_col = str(payload.get("date_col", self.date_col))
        keep = str(payload.get("keep", self.keep))
        dst = Path(payload.get("output") or src)
        df = pd.read_parquet(src)
        if date_col not in df.columns:
            return RepairResult(
                status="failed",
                message=f"date column not found: {date_col}",
            )
        rows_before = int(len(df))
        out = df.drop_duplicates(date_col, keep=keep).sort_values(date_col).reset_index(drop=True)
        rows_after = int(len(out))
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_suffix(dst.suffix + ".tmp")
        out.to_parquet(tmp, index=False)
        os.replace(tmp, dst)
        return RepairResult(
            status="ok",
            message=f"deduplicated {rows_before - rows_after} rows",
            rows_before=rows_before,
            rows_after=rows_after,
            artifact=str(dst),
            evidence={"date_col": date_col, "keep": keep, "removed": rows_before - rows_after},
        )


class RepairRunner:
    """Execute pending queue tasks through registered action handlers."""

    def __init__(
        self,
        queue: RetryQueue,
        handlers: Mapping[str, Callable[[Mapping[str, Any]], RepairResult]],
        audit_path: Optional[str | Path] = None,
        run_id: str = "",
    ):
        self.queue = queue
        self.handlers = dict(handlers)
        self.audit_path = Path(audit_path) if audit_path else None
        self.run_id = run_id

    def _append_audit(self, record: dict) -> None:
        if self.audit_path is None:
            return
        self.audit_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.audit_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")

    def execute_pending(
        self,
        *,
        dataset: Optional[str] = None,
        dry_run: bool = False,
        limit: int = 0,
    ) -> List[dict]:
        pending = self.queue.pending(dataset)
        if limit:
            pending = pending[:limit]
        records = []
        for item in pending:
            action = str(item.get("action") or "manual")
            handler = self.handlers.get(action)
            started = time.time()
            if dry_run:
                result = RepairResult(status="skipped", message="dry_run")
            elif handler is None:
                result = RepairResult(
                    status="failed", message=f"no handler registered for action {action!r}"
                )
            else:
                try:
                    result = handler(item)
                    if not isinstance(result, RepairResult):
                        result = RepairResult(status="ok", message=str(result))
                except Exception as exc:
                    result = RepairResult(
                        status="failed",
                        message=f"{type(exc).__name__}: {str(exc)[:300]}",
                    )
            status = result.status if result.status in ("ok", "skipped", "failed") else "failed"
            if status == "ok":
                self.queue.update_status(str(item.get("dataset")), str(item.get("key")), "done")
            elif status == "failed":
                self.queue.update_status(
                    str(item.get("dataset")), str(item.get("key")), "failed",
                    last_error=result.message,
                )
            else:
                self.queue.update_status(
                    str(item.get("dataset")), str(item.get("key")), "pending",
                )
            record = {
                "run_id": self.run_id,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                "dataset": item.get("dataset"),
                "key": item.get("key"),
                "action": action,
                "reason": item.get("reason", ""),
                "dry_run": bool(dry_run),
                "status": status,
                "duration_s": round(time.time() - started, 3),
                "result": result.to_dict(),
            }
            self._append_audit(record)
            records.append(record)
        return records

    def load_audit(self) -> List[dict]:
        if self.audit_path is None or not self.audit_path.exists():
            return []
        records = []
        with open(self.audit_path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        return records
