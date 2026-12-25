"""Date-partitioned Parquet data lake on any StorageBackend."""
from __future__ import annotations

import hashlib
import io
import json
import time
import uuid
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional, Sequence

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from ..contracts.schema import schema_id
from .backends import StorageBackend


@dataclass
class PartitionInfo:
    dataset: str
    partition: str
    path: str
    rows: int
    date_min: str = ""
    date_max: str = ""
    schema_id: str = ""
    bytes: int = 0
    sha256: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "PartitionInfo":
        fields = {f for f in cls.__dataclass_fields__}
        return cls(**{k: data[k] for k in fields if k in data})


class PartitionedParquetStore:
    """Write and read date-partitioned parquet datasets.

    Layouts:

    * ``date``: ``<dataset>/date=YYYY-MM-DD/part-000.parquet``
    * ``year_month``: ``<dataset>/year=YYYY/month=MM/part-000.parquet``

    Each dataset has a ``_manifest.json`` tracking partitions, row counts,
    schema ids and checksums so readers do not need to scan the entire lake.
    """

    def __init__(
        self,
        backend: StorageBackend,
        layout: str = "date",
        date_col: str = "Date",
        immutable_versions: bool = False,
    ):
        if layout not in ("date", "year_month"):
            raise ValueError("layout must be 'date' or 'year_month'")
        self.backend = backend
        self.layout = layout
        self.date_col = date_col
        self.immutable_versions = bool(immutable_versions)

    def _manifest_path(self, dataset: str) -> str:
        return f"{dataset}/_manifest.json"

    def _empty_manifest(self, dataset: str) -> dict:
        return {
            "dataset": dataset,
            "layout": self.layout,
            "date_col": self.date_col,
            "partitions": {},
            "updated_at": "",
        }

    def load_manifest(self, dataset: str) -> dict:
        path = self._manifest_path(dataset)
        if not self.backend.exists(path):
            return self._empty_manifest(dataset)
        try:
            data = json.loads(self.backend.read_bytes(path).decode("utf-8"))
            if isinstance(data, dict):
                base = self._empty_manifest(dataset)
                base.update(data)
                base.setdefault("partitions", {})
                return base
        except Exception:
            pass
        return self._empty_manifest(dataset)

    def _save_manifest(self, dataset: str, manifest: dict) -> None:
        manifest["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        payload = json.dumps(manifest, ensure_ascii=False, indent=1, sort_keys=True).encode("utf-8")
        self.backend.write_bytes(self._manifest_path(dataset), payload)

    def _partition_key(self, date_str: str) -> str:
        if self.layout == "date":
            return f"date={date_str}"
        return f"year={date_str[:4]}/month={date_str[5:7]}"

    def write(
        self,
        df: pd.DataFrame,
        dataset: str,
        *,
        date_col: Optional[str] = None,
        overwrite: bool = True,
    ) -> List[PartitionInfo]:
        col = date_col or self.date_col
        if df.empty:
            return []
        if col not in df.columns:
            raise ValueError(f"date column not found: {col!r}")
        parsed = pd.to_datetime(df[col], errors="coerce")
        if parsed.isna().any():
            n = int(parsed.isna().sum())
            raise ValueError(f"{n} rows have invalid {col!r} values")
        date_series = parsed.dt.strftime("%Y-%m-%d")
        part_keys = date_series.map(self._partition_key)
        manifest = self.load_manifest(dataset)
        partitions = manifest.setdefault("partitions", {})
        written: List[PartitionInfo] = []
        for key in sorted(part_keys.unique()):
            if key in partitions and not overwrite:
                raise FileExistsError(f"partition already exists: {dataset}/{key}")
            mask = part_keys == key
            sub = df.loc[mask].reset_index(drop=True)
            dates_in_part = date_series.loc[mask]
            table = pa.Table.from_pandas(sub, preserve_index=False)
            sink = pa.BufferOutputStream()
            pq.write_table(table, sink, compression="snappy")
            payload = sink.getvalue().to_pybytes()
            if self.immutable_versions:
                filename = f"part-{time.time_ns()}-{uuid.uuid4().hex[:6]}.parquet"
            else:
                filename = "part-000.parquet"
            rel = f"{dataset}/{key}/{filename}"
            self.backend.write_bytes(rel, payload)
            info = PartitionInfo(
                dataset=dataset,
                partition=key,
                path=rel,
                rows=int(len(sub)),
                date_min=str(dates_in_part.min()),
                date_max=str(dates_in_part.max()),
                schema_id=schema_id(sub.columns),
                bytes=len(payload),
                sha256=hashlib.sha256(payload).hexdigest()[:16],
                updated_at=time.strftime("%Y-%m-%d %H:%M:%S"),
            )
            partitions[key] = info.to_dict()
            written.append(info)
        self._save_manifest(dataset, manifest)
        return written

    def list_partitions(self, dataset: str) -> List[PartitionInfo]:
        manifest = self.load_manifest(dataset)
        return sorted(
            (PartitionInfo.from_dict(v) for v in manifest.get("partitions", {}).values()),
            key=lambda x: x.partition,
        )

    def delete_partition(self, dataset: str, partition: str) -> bool:
        manifest = self.load_manifest(dataset)
        parts = manifest.get("partitions", {})
        if partition not in parts:
            return False
        info = parts.pop(partition)
        self.backend.delete(str(info.get("path", "")))
        self._save_manifest(dataset, manifest)
        return True

    def read(
        self,
        dataset: str,
        *,
        start: Optional[str] = None,
        end: Optional[str] = None,
        columns: Optional[Sequence[str]] = None,
        date_col: Optional[str] = None,
    ) -> pd.DataFrame:
        return self.read_manifest(
            self.load_manifest(dataset), start=start, end=end,
            columns=columns, date_col=date_col, default_dataset=dataset,
        )

    def read_manifest(
        self,
        manifest: dict,
        *,
        start: Optional[str] = None,
        end: Optional[str] = None,
        columns: Optional[Sequence[str]] = None,
        date_col: Optional[str] = None,
        default_dataset: str = "",
    ) -> pd.DataFrame:
        col = date_col or self.date_col
        if not manifest and default_dataset:
            manifest = self.load_manifest(default_dataset)
        parts = [PartitionInfo.from_dict(v) for v in manifest.get("partitions", {}).values()]
        start_ts = pd.Timestamp(start) if start else None
        end_ts = pd.Timestamp(end) if end else None
        frames = []
        for info in sorted(parts, key=lambda x: x.partition):
            if start_ts is not None and info.date_max:
                if pd.Timestamp(info.date_max) < start_ts:
                    continue
            if end_ts is not None and info.date_min:
                if pd.Timestamp(info.date_min) > end_ts:
                    continue
            raw = self.backend.read_bytes(info.path)
            table = pq.read_table(io.BytesIO(raw))
            if columns is not None:
                available = set(table.column_names)
                wanted = [c for c in columns if c in available]
                table = table.select(wanted)
            frames.append(table.to_pandas())
        if not frames:
            return pd.DataFrame(columns=list(columns) if columns else None)
        out = pd.concat(frames, ignore_index=True)
        if col in out.columns and (start_ts is not None or end_ts is not None):
            dt = pd.to_datetime(out[col], errors="coerce")
            mask = pd.Series(True, index=out.index)
            if start_ts is not None:
                mask &= dt >= start_ts
            if end_ts is not None:
                mask &= dt <= end_ts
            out = out.loc[mask].reset_index(drop=True)
        return out

    def stats(self, dataset: str) -> dict:
        parts = self.list_partitions(dataset)
        return {
            "dataset": dataset,
            "layout": self.layout,
            "partitions": len(parts),
            "rows": sum(p.rows for p in parts),
            "bytes": sum(p.bytes for p in parts),
            "date_min": parts[0].date_min if parts else "",
            "date_max": parts[-1].date_max if parts else "",
        }
