"""Persistent approval store for human-in-the-loop pipeline tasks."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional


class ApprovalStore:
    """Stores task approvals in a JSON file plus optional JSONL audit log."""

    def __init__(self, path: Optional[str | Path] = None, audit_path: Optional[str | Path] = None):
        self.path = Path(path) if path else None
        self.audit_path = Path(audit_path) if audit_path else None
        self._records: Dict[str, dict] = {}
        self._history: List[dict] = []
        self._load()

    @staticmethod
    def key(pipeline: str, task: str) -> str:
        return f"{pipeline}:{task}"

    def _load(self) -> None:
        if self.path and self.path.exists():
            try:
                with open(self.path, encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    self._records = dict(data.get("records") or {})
                    self._history = list(data.get("history") or [])
            except Exception:
                self._records = {}
                self._history = []

    def _save(self) -> None:
        if not self.path:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(
                {"records": self._records, "history": self._history},
                f, ensure_ascii=False, indent=1,
            )
        os.replace(tmp, self.path)

    def _audit(self, event: dict) -> None:
        if not self.audit_path:
            return
        self.audit_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.audit_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False, default=str) + "\n")

    def request(self, pipeline: str, task: str, run_id: str = "") -> dict:
        k = self.key(pipeline, task)
        rec = self._records.get(k)
        if rec and rec.get("status") in ("pending", "approved", "rejected"):
            return rec
        rec = {
            "pipeline": pipeline,
            "task": task,
            "status": "pending",
            "run_id": run_id,
            "approver": "",
            "comment": "",
            "requested_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "decided_at": "",
        }
        self._records[k] = rec
        event = {"event": "request", **rec}
        self._history.append(event)
        self._audit(event)
        self._save()
        return rec

    def decide(
        self,
        pipeline: str,
        task: str,
        decision: str,
        approver: str = "",
        comment: str = "",
    ) -> dict:
        if decision not in ("approved", "rejected"):
            raise ValueError("decision must be 'approved' or 'rejected'")
        k = self.key(pipeline, task)
        rec = self._records.get(k) or self.request(pipeline, task)
        rec["status"] = decision
        rec["approver"] = str(approver)
        rec["comment"] = str(comment)[:500]
        rec["decided_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        event = {"event": decision, **rec}
        self._history.append(event)
        self._audit(event)
        self._save()
        return rec

    def approve(self, pipeline: str, task: str, approver: str = "", comment: str = "") -> dict:
        return self.decide(pipeline, task, "approved", approver, comment)

    def reject(self, pipeline: str, task: str, approver: str = "", comment: str = "") -> dict:
        return self.decide(pipeline, task, "rejected", approver, comment)

    def status(self, pipeline: str, task: str) -> str:
        rec = self._records.get(self.key(pipeline, task))
        return str(rec.get("status")) if rec else "missing"

    def is_approved(self, pipeline: str, task: str) -> bool:
        return self.status(pipeline, task) == "approved"

    def is_rejected(self, pipeline: str, task: str) -> bool:
        return self.status(pipeline, task) == "rejected"

    def get(self, pipeline: str, task: str) -> Optional[dict]:
        rec = self._records.get(self.key(pipeline, task))
        return dict(rec) if rec else None

    def pending(self) -> List[dict]:
        return sorted(
            (dict(v) for v in self._records.values() if v.get("status") == "pending"),
            key=lambda x: (x.get("pipeline", ""), x.get("task", "")),
        )

    def list_all(self) -> List[dict]:
        return sorted(
            (dict(v) for v in self._records.values()),
            key=lambda x: (x.get("pipeline", ""), x.get("task", "")),
        )

    def history(self) -> List[dict]:
        return [dict(x) for x in self._history]
