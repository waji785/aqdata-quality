"""Run manifests and artifact lineage records."""
from __future__ import annotations

import hashlib
import json
import os
import time
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

from .. import __version__


def new_run_id() -> str:
    return time.strftime("run-%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]


def sha256_file(path: str | Path, chunk_size: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


@dataclass
class StageRecord:
    name: str
    status: str = "ok"
    started_at: str = ""
    finished_at: str = ""
    duration_s: float = 0.0
    summary: Dict[str, Any] = field(default_factory=dict)
    error: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class ArtifactRecord:
    name: str
    path: str
    kind: str = "file"
    bytes: int = 0
    rows: int = 0
    sha256: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class RunManifest:
    run_id: str
    command: str
    version: str = __version__
    started_at: str = ""
    finished_at: str = ""
    status: str = "running"
    stages: List[StageRecord] = field(default_factory=list)
    artifacts: List[ArtifactRecord] = field(default_factory=list)
    metrics: Dict[str, Any] = field(default_factory=dict)
    error: str = ""

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "command": self.command,
            "version": self.version,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "status": self.status,
            "stages": [s.to_dict() for s in self.stages],
            "artifacts": [a.to_dict() for a in self.artifacts],
            "metrics": self.metrics,
            "error": self.error,
        }


class RunManifestBuilder:
    """Collect stages and artifacts, then write a reproducible JSON manifest."""

    def __init__(self, command: str, run_id: Optional[str] = None):
        self.manifest = RunManifest(
            run_id=run_id or new_run_id(),
            command=command,
            started_at=time.strftime("%Y-%m-%d %H:%M:%S"),
        )

    @contextmanager
    def stage(self, name: str):
        rec = StageRecord(
            name=name,
            started_at=time.strftime("%Y-%m-%d %H:%M:%S"),
        )
        self.manifest.stages.append(rec)
        t0 = time.time()
        try:
            yield rec
            rec.status = rec.status or "ok"
        except Exception as exc:
            rec.status = "failed"
            rec.error = f"{type(exc).__name__}: {str(exc)[:300]}"
            self.manifest.status = "failed"
            self.manifest.error = rec.error
            raise
        finally:
            rec.duration_s = round(time.time() - t0, 3)
            rec.finished_at = time.strftime("%Y-%m-%d %H:%M:%S")

    def record_stage(
        self,
        name: str,
        status: str = "ok",
        summary: Dict[str, Any] | None = None,
        duration_s: float = 0.0,
    ) -> StageRecord:
        rec = StageRecord(
            name=name,
            status=status,
            started_at="",
            finished_at=time.strftime("%Y-%m-%d %H:%M:%S"),
            duration_s=round(float(duration_s), 3),
            summary=dict(summary or {}),
        )
        self.manifest.stages.append(rec)
        return rec

    def add_artifact(
        self,
        name: str,
        path: str | Path,
        kind: str = "file",
        rows: int = 0,
    ) -> ArtifactRecord:
        p = Path(path)
        if p.exists():
            size = p.stat().st_size
            digest = sha256_file(p) if p.is_file() else ""
        else:
            size = 0
            digest = ""
        rec = ArtifactRecord(
            name=name,
            path=str(p),
            kind=kind,
            bytes=size,
            rows=int(rows),
            sha256=digest,
        )
        self.manifest.artifacts.append(rec)
        return rec

    def finish(self, status: Optional[str] = None) -> RunManifest:
        self.manifest.finished_at = time.strftime("%Y-%m-%d %H:%M:%S")
        if status is not None:
            self.manifest.status = status
        elif self.manifest.status == "running":
            self.manifest.status = "ok"
        return self.manifest

    def write(self, path: str | Path, history_path: str | Path | None = None) -> str:
        self.finish()
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.manifest.to_dict(), f, ensure_ascii=False, indent=1)
        os.replace(tmp, p)
        if history_path:
            hp = Path(history_path)
            hp.parent.mkdir(parents=True, exist_ok=True)
            with open(hp, "a", encoding="utf-8") as f:
                f.write(json.dumps(self.manifest.to_dict(), ensure_ascii=False) + "\n")
        return str(p)
