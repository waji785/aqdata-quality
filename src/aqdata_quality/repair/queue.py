"""Persistent retry / repair queue."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Dict, Iterable, List, Optional


class RetryQueue:
    """Small JSON-backed queue with atomic writes."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def _read(self) -> List[Dict]:
        if not self.path.exists():
            return []
        try:
            with open(self.path, encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, list) else []
        except (OSError, json.JSONDecodeError):
            return []

    def _write(self, items: List[Dict]) -> None:
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(items, f, ensure_ascii=False, indent=1)
        os.replace(tmp, self.path)

    def enqueue(
        self,
        dataset: str,
        key: str,
        reason: str = "",
        action: str = "",
        payload: Optional[Dict] = None,
    ) -> int:
        items = self._read()
        idx = {(str(x.get("dataset")), str(x.get("key"))): x for x in items}
        k = (str(dataset), str(key))
        rec = idx.get(k, {
            "dataset": dataset,
            "key": key,
            "attempts": 0,
            "action": "",
            "payload": {},
            "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        })
        rec["reason"] = str(reason)[:300]
        if action:
            rec["action"] = str(action)
        if payload is not None:
            rec["payload"] = dict(payload)
        rec["attempts"] = int(rec.get("attempts", 0)) + 1
        rec["status"] = "pending"
        rec["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        idx[k] = rec
        self._write(sorted(idx.values(), key=lambda x: (x.get("dataset", ""), x.get("key", ""))))
        return len(idx)

    def enqueue_many(self, items: Iterable[Dict]) -> int:
        n = 0
        for item in items:
            ds = item.get("dataset")
            key = item.get("key")
            if ds and key:
                n = self.enqueue(ds, key, item.get("reason", ""))
        return n

    def pending(self, dataset: Optional[str] = None) -> List[Dict]:
        out = [
            x for x in self._read()
            if x.get("status", "pending") == "pending"
        ]
        if dataset:
            out = [x for x in out if x.get("dataset") == dataset]
        return out

    def mark_done(
        self,
        keys: Iterable[str],
        dataset: str,
        status: str = "done",
    ) -> int:
        wanted = {str(k) for k in keys}
        items = self._read()
        n = 0
        for rec in items:
            if rec.get("dataset") == dataset and str(rec.get("key")) in wanted:
                rec["status"] = status
                rec["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
                n += 1
        self._write(items)
        return n

    def update_status(
        self,
        dataset: str,
        key: str,
        status: str,
        last_error: str = "",
    ) -> bool:
        items = self._read()
        found = False
        for rec in items:
            if rec.get("dataset") == dataset and str(rec.get("key")) == str(key):
                rec["status"] = status
                rec["last_error"] = str(last_error)[:300]
                rec["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
                found = True
        if found:
            self._write(items)
        return found
