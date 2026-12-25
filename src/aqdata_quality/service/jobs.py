"""Persistent local job service for validation and benchmark tasks."""
from __future__ import annotations

import json
import os
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

from ..benchmark import run_benchmark
from ..contracts.rules import RuleConfig
from ..contracts.spec import PRESETS
from ..validators import check_minute_frame, scan_daily_path


@dataclass
class JobRecord:
    id: str
    kind: str
    params: Dict[str, Any]
    status: str = "queued"  # queued | running | ok | failed
    priority: int = 0
    created_at: str = ""
    started_at: str = ""
    finished_at: str = ""
    result: Any = None
    error: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "JobRecord":
        fields = set(cls.__dataclass_fields__)
        return cls(**{k: data[k] for k in fields if k in data})


class JobStore:
    def __init__(self, path: Optional[str | Path] = None):
        self.path = Path(path) if path else None

    def load(self) -> List[JobRecord]:
        if self.path is None or not self.path.exists():
            return []
        try:
            with open(self.path, encoding="utf-8") as f:
                data = json.load(f)
            raw = data.get("jobs", []) if isinstance(data, dict) else data
            return [JobRecord.from_dict(x) for x in raw]
        except Exception:
            return []

    def save(self, jobs: Sequence[JobRecord]) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(
                {"jobs": [j.to_dict() for j in jobs]},
                f, ensure_ascii=False, indent=1, default=str,
            )
        os.replace(tmp, self.path)


def _in_root(path: str | Path, roots: Sequence[str | Path]) -> bool:
    p = Path(path).resolve()
    for root in roots:
        r = Path(root).resolve()
        if p == r or r in p.parents:
            return True
    return False


class JobService:
    """Thread-safe job registry + synchronous execution + optional worker thread."""

    def __init__(
        self,
        store: Optional[JobStore] = None,
        *,
        allowed_roots: Optional[Sequence[str | Path]] = None,
    ):
        self.store = store or JobStore()
        self.allowed_roots = [Path(r) for r in allowed_roots] if allowed_roots else None
        self.handlers: Dict[str, Callable[[Dict[str, Any]], Any]] = {}
        self.jobs: List[JobRecord] = self.store.load()
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._worker: Optional[threading.Thread] = None

    def register(self, kind: str, handler: Callable[[Dict[str, Any]], Any]) -> None:
        self.handlers[str(kind)] = handler

    def _ensure_allowed(self, path: str | Path) -> None:
        if self.allowed_roots is None:
            return
        if not _in_root(path, self.allowed_roots):
            raise PermissionError(f"path is outside allowed roots: {path}")

    def submit(self, kind: str, params: Optional[Dict[str, Any]] = None,
               priority: int = 0) -> JobRecord:
        if kind not in self.handlers:
            raise ValueError(f"unknown job kind: {kind!r}")
        job = JobRecord(
            id=uuid.uuid4().hex[:12],
            kind=str(kind),
            params=dict(params or {}),
            priority=int(priority),
            created_at=time.strftime("%Y-%m-%d %H:%M:%S"),
        )
        with self._lock:
            self.jobs.append(job)
            self.store.save(self.jobs)
        return job

    def get(self, job_id: str) -> Optional[JobRecord]:
        with self._lock:
            for job in self.jobs:
                if job.id == job_id:
                    return job
        return None

    def list(self, status: Optional[str] = None, limit: int = 0) -> List[JobRecord]:
        with self._lock:
            out = [j for j in self.jobs if not status or j.status == status]
            return out[-int(limit):] if limit else out

    def run_job(self, job_id: str) -> JobRecord:
        with self._lock:
            job = self.get(job_id)
            if job is None:
                raise KeyError(f"job not found: {job_id}")
            if job.status == "ok":
                return job
            job.status = "running"
            job.started_at = time.strftime("%Y-%m-%d %H:%M:%S")
            job.error = ""
            self.store.save(self.jobs)
            handler = self.handlers.get(job.kind)
        try:
            if handler is None:
                raise ValueError(f"no handler for kind: {job.kind!r}")
            result = handler(dict(job.params))
            job.result = result
            job.status = "ok"
        except Exception as exc:
            job.error = f"{type(exc).__name__}: {str(exc)[:500]}"
            job.status = "failed"
        with self._lock:
            job.finished_at = time.strftime("%Y-%m-%d %H:%M:%S")
            self.store.save(self.jobs)
        return job

    def run_pending(self, limit: int = 0) -> List[JobRecord]:
        with self._lock:
            pending = [j for j in self.jobs if j.status == "queued"]
        pending.sort(key=lambda j: (-j.priority, j.created_at, j.id))
        if limit:
            pending = pending[:int(limit)]
        return [self.run_job(j.id) for j in pending]

    def start_worker(self, poll_interval: float = 0.2) -> None:
        if self._worker and self._worker.is_alive():
            return
        self._stop.clear()

        def loop():
            while not self._stop.is_set():
                self.run_pending()
                self._stop.wait(poll_interval)

        self._worker = threading.Thread(target=loop, name="aqdq-job-worker", daemon=True)
        self._worker.start()

    def stop_worker(self, timeout: float = 2.0) -> None:
        self._stop.set()
        if self._worker:
            self._worker.join(timeout=timeout)
            self._worker = None

    def stats(self) -> dict:
        with self._lock:
            counts: Dict[str, int] = {}
            for j in self.jobs:
                counts[j.status] = counts.get(j.status, 0) + 1
            return {"total": len(self.jobs), "statuses": counts}


def default_service(
    *,
    store_path: Optional[str | Path] = None,
    allowed_roots: Optional[Sequence[str | Path]] = None,
) -> JobService:
    """Create a JobService with built-in validate and benchmark handlers."""
    service = JobService(JobStore(store_path), allowed_roots=allowed_roots)

    def handle_validate(params: Dict[str, Any]) -> dict:
        path = params.get("path")
        if not path:
            raise ValueError("params.path is required")
        service._ensure_allowed(path)
        dataset = str(params.get("dataset", "stock_daily"))
        rules_data = params.get("rules")
        rules = RuleConfig.from_dict(rules_data) if rules_data else None
        if dataset == "stock_daily":
            report = scan_daily_path(
                str(path),
                code=str(params.get("code", "")),
                engine=str(params.get("engine", "auto")),
                rules=rules,
            )
            return report.to_dict()
        if dataset in PRESETS and PRESETS[dataset].bars_per_day:
            df = __import__("pandas").read_parquet(path)
            report = check_minute_frame(
                df,
                code=str(params.get("code", "")),
                spec=PRESETS[dataset],
                expected_dates=params.get("expected_dates"),
                traded_dates=params.get("traded_dates"),
                rules=rules,
            )
            return report.to_dict()
        raise ValueError(f"unsupported dataset for API validate: {dataset!r}")

    def handle_benchmark(params: Dict[str, Any]) -> dict:
        engines = params.get("engines")
        return run_benchmark(
            files=int(params.get("files", 2)),
            rows_per_file=int(params.get("rows", 100)),
            engines=engines,
            out_json=params.get("out_json"),
            profile_memory=bool(params.get("profile_memory", True)),
        )

    service.register("validate", handle_validate)
    service.register("benchmark", handle_benchmark)
    return service
