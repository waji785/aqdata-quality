"""Structured quality reports."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List


class QualityFatal(RuntimeError):
    """Raised when a quality gate rejects a dataset partition."""


@dataclass
class Issue:
    check: str
    severity: str = "warning"  # info | warning | fatal
    count: int = 0
    detail: str = ""
    samples: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "check": self.check,
            "severity": self.severity,
            "count": int(self.count),
            "detail": self.detail,
            "samples": list(self.samples[:20]),
        }


@dataclass
class QualityReport:
    dataset: str
    partition: str = ""
    path: str = ""
    rows: int = 0
    issues: List[Issue] = field(default_factory=list)
    metrics: Dict[str, Any] = field(default_factory=dict)
    source: str = ""
    created_at: str = ""

    def add(self, check: str, severity: str = "warning", count: int = 0,
            detail: str = "", samples: List[Any] | None = None) -> None:
        self.issues.append(Issue(
            check=check,
            severity=severity,
            count=int(count),
            detail=detail,
            samples=[str(x) for x in (samples or [])][:20],
        ))

    @property
    def fatal(self) -> bool:
        return any(i.severity == "fatal" for i in self.issues)

    @property
    def warnings(self) -> List[Issue]:
        return [i for i in self.issues if i.severity == "warning"]

    @property
    def status(self) -> str:
        if self.fatal:
            return "fatal"
        if self.warnings:
            return "warn"
        return "ok"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "dataset": self.dataset,
            "partition": self.partition,
            "path": self.path,
            "rows": int(self.rows),
            "status": self.status,
            "fatal": self.fatal,
            "metrics": self.metrics,
            "issues": [i.to_dict() for i in self.issues],
            "source": self.source,
            "created_at": self.created_at,
        }
