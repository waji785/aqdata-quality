"""Iceberg/Delta-style table catalog with snapshots, history and time travel."""
from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Sequence

import pandas as pd

from .backends import StorageBackend
from .lake import PartitionedParquetStore


@dataclass
class TableSnapshot:
    dataset: str
    version: int
    snapshot_id: str
    parent: str
    operation: str
    layout: str
    date_col: str
    partitions: int
    rows: int
    bytes: int
    date_min: str
    date_max: str
    schema_ids: List[str] = field(default_factory=list)
    manifest_path: str = ""
    created_at: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TableSnapshot":
        fields = set(cls.__dataclass_fields__)
        return cls(**{k: data[k] for k in fields if k in data})


class LakeCatalog:
    """Persistent catalog stored as JSON on the same StorageBackend as the lake."""

    def __init__(self, backend: StorageBackend, path: str = "_catalog.json"):
        self.backend = backend
        self.path = str(path)

    def _empty(self) -> dict:
        return {"version": 1, "tables": {}, "updated_at": ""}

    def _load(self) -> dict:
        if not self.backend.exists(self.path):
            return self._empty()
        try:
            data = json.loads(self.backend.read_bytes(self.path).decode("utf-8"))
            if isinstance(data, dict):
                base = self._empty()
                base.update(data)
                base.setdefault("tables", {})
                return base
        except Exception:
            pass
        return self._empty()

    def _save(self, data: dict) -> None:
        data["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        payload = json.dumps(data, ensure_ascii=False, indent=1, sort_keys=True).encode("utf-8")
        self.backend.write_bytes(self.path, payload)

    def commit(
        self,
        dataset: str,
        store: PartitionedParquetStore,
        *,
        operation: str = "write",
        metadata: Optional[Dict[str, Any]] = None,
    ) -> TableSnapshot:
        manifest = store.load_manifest(dataset)
        stats = store.stats(dataset)
        if int(stats.get("partitions", 0)) == 0:
            raise ValueError(f"cannot commit empty dataset: {dataset!r}")
        data = self._load()
        table = data["tables"].setdefault(dataset, {"current": "", "snapshots": []})
        snapshots = table.get("snapshots") or []
        version = (max(int(s.get("version", 0)) for s in snapshots) + 1) if snapshots else 1
        parent = table.get("current", "") or ""
        snapshot_id = f"{dataset}-v{version:06d}"
        manifest_path = f"{dataset}/_snapshots/v{version:06d}.json"
        payload = json.dumps(manifest, ensure_ascii=False, indent=1, sort_keys=True).encode("utf-8")
        self.backend.write_bytes(manifest_path, payload)
        schema_ids = sorted({
            str(v.get("schema_id"))
            for v in manifest.get("partitions", {}).values()
            if v.get("schema_id")
        })
        snap = TableSnapshot(
            dataset=dataset,
            version=version,
            snapshot_id=snapshot_id,
            parent=parent,
            operation=str(operation),
            layout=store.layout,
            date_col=store.date_col,
            partitions=int(stats.get("partitions", 0)),
            rows=int(stats.get("rows", 0)),
            bytes=int(stats.get("bytes", 0)),
            date_min=str(stats.get("date_min", "")),
            date_max=str(stats.get("date_max", "")),
            schema_ids=schema_ids,
            manifest_path=manifest_path,
            created_at=time.strftime("%Y-%m-%d %H:%M:%S"),
            metadata=dict(metadata or {}),
        )
        snapshots.append(snap.to_dict())
        table["snapshots"] = snapshots
        table["current"] = snapshot_id
        table["updated_at"] = snap.created_at
        self._save(data)
        return snap

    def history(self, dataset: str) -> List[TableSnapshot]:
        data = self._load()
        table = data["tables"].get(dataset)
        if not table:
            return []
        return [TableSnapshot.from_dict(s) for s in table.get("snapshots", [])]

    def _current_id(self, dataset: str) -> str:
        data = self._load()
        table = data["tables"].get(dataset)
        if not table or not table.get("current"):
            raise KeyError(f"dataset not found in catalog: {dataset!r}")
        return str(table["current"])

    def get_snapshot(self, dataset: str, version_or_id: Optional[int | str] = None) -> TableSnapshot:
        snapshots = self.history(dataset)
        if not snapshots:
            raise KeyError(f"dataset not found in catalog: {dataset!r}")
        if version_or_id is None:
            current = self._current_id(dataset)
            for snap in snapshots:
                if snap.snapshot_id == current:
                    return snap
            return snapshots[-1]
        if isinstance(version_or_id, int):
            for snap in snapshots:
                if snap.version == version_or_id:
                    return snap
        else:
            text = str(version_or_id)
            if text.isdigit():
                for snap in snapshots:
                    if snap.version == int(text):
                        return snap
            for snap in snapshots:
                if snap.snapshot_id == text:
                    return snap
        raise KeyError(f"snapshot not found: {dataset}@{version_or_id}")

    def current(self, dataset: str) -> TableSnapshot:
        return self.get_snapshot(dataset, None)

    def tables(self) -> List[dict]:
        data = self._load()
        out = []
        for dataset, table in sorted(data.get("tables", {}).items()):
            snaps = table.get("snapshots") or []
            current_id = table.get("current", "")
            current = next((s for s in snaps if s.get("snapshot_id") == current_id), None)
            out.append({
                "dataset": dataset,
                "current_snapshot_id": current_id,
                "current_version": current.get("version") if current else None,
                "versions": len(snaps),
                "rows": current.get("rows") if current else 0,
                "partitions": current.get("partitions") if current else 0,
                "updated_at": table.get("updated_at", ""),
            })
        return out

    def rollback(self, dataset: str, version_or_id: int | str) -> TableSnapshot:
        snap = self.get_snapshot(dataset, version_or_id)
        data = self._load()
        table = data["tables"].get(dataset)
        if not table:
            raise KeyError(f"dataset not found in catalog: {dataset!r}")
        table["current"] = snap.snapshot_id
        table["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        self._save(data)
        return snap

    def read_snapshot(
        self,
        dataset: str,
        store: PartitionedParquetStore,
        version_or_id: Optional[int | str] = None,
        *,
        start: Optional[str] = None,
        end: Optional[str] = None,
        columns: Optional[Sequence[str]] = None,
    ) -> pd.DataFrame:
        snap = self.get_snapshot(dataset, version_or_id)
        manifest = json.loads(self.backend.read_bytes(snap.manifest_path).decode("utf-8"))
        return store.read_manifest(manifest, start=start, end=end, columns=columns)
