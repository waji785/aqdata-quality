"""Lightweight provenance registry using JSON Lines."""
from __future__ import annotations

import json
import os
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable, List, Optional


@dataclass
class ProvenanceRecord:
    dataset: str
    key: str
    date: str
    source: str
    updated_at: str = ""
    evidence: str = ""
    row_count: int = 0
    checksum: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


class ProvenanceRegistry:
    """Append-only sidecar registry; does not rewrite data files."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def record(
        self,
        dataset: str,
        key: str,
        date: str,
        source: str,
        evidence: str = "",
        row_count: int = 0,
        checksum: str = "",
        updated_at: str = "",
    ) -> ProvenanceRecord:
        rec = ProvenanceRecord(
            dataset=str(dataset),
            key=str(key),
            date=str(date),
            source=str(source),
            updated_at=updated_at or time.strftime("%Y-%m-%d %H:%M:%S"),
            evidence=str(evidence),
            row_count=int(row_count),
            checksum=str(checksum),
        )
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec.to_dict(), ensure_ascii=False) + "\n")
        return rec

    def record_many(self, records: Iterable[dict[str, Any]]) -> int:
        n = 0
        with open(self.path, "a", encoding="utf-8") as f:
            for raw in records:
                rec = ProvenanceRecord(**raw)
                if not rec.updated_at:
                    rec.updated_at = time.strftime("%Y-%m-%d %H:%M:%S")
                f.write(json.dumps(rec.to_dict(), ensure_ascii=False) + "\n")
                n += 1
        return n

    def load(self, dataset: Optional[str] = None) -> List[dict]:
        if not self.path.exists():
            return []
        rows = []
        with open(self.path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if dataset is None or rec.get("dataset") == dataset:
                    rows.append(rec)
        return rows

    def summary(self) -> dict:
        rows = self.load()
        by_dataset: dict[str, int] = {}
        latest: dict[str, str] = {}
        for rec in rows:
            ds = str(rec.get("dataset", ""))
            by_dataset[ds] = by_dataset.get(ds, 0) + 1
            date = str(rec.get("date", ""))
            if date > latest.get(ds, ""):
                latest[ds] = date
        return {
            "path": str(self.path),
            "records": len(rows),
            "datasets": by_dataset,
            "latest": latest,
        }

    def deduplicated(self) -> List[dict]:
        """Return the latest record per (dataset, key, date)."""
        latest: dict[tuple[str, str, str], dict] = {}
        for rec in self.load():
            k = (str(rec.get("dataset")), str(rec.get("key")), str(rec.get("date")))
            latest[k] = rec
        return sorted(latest.values(), key=lambda r: (r.get("dataset", ""), r.get("date", ""), r.get("key", "")))
