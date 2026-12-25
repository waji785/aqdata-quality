"""Lightweight parquet/schema inventory."""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterable, Optional

import pandas as pd
import pyarrow.parquet as pq


@dataclass
class InventoryRecord:
    name: str
    path: str
    size_bytes: int = 0
    rows: int = 0
    cols: int = 0
    date_min: str = ""
    date_max: str = ""
    schema_id: str = ""
    status: str = "ok"
    error: str = ""
    columns: list[str] | None = None

    def to_dict(self) -> dict:
        return asdict(self)


_DATE_CANDIDATES = ("Date", "trade_date", "date", "ann_date", "end_date")


def _schema_fingerprint(columns: Iterable[str]) -> str:
    import hashlib

    payload = "|".join(map(str, columns)).encode("utf-8")
    return hashlib.sha1(payload).hexdigest()[:12]


def scan_parquet(path: str | Path, name: Optional[str] = None,
                 date_col: Optional[str] = None) -> InventoryRecord:
    p = Path(path)
    rec = InventoryRecord(name=name or p.stem, path=str(p))
    if not p.exists():
        rec.status = "missing"
        rec.error = "file not found"
        return rec
    try:
        rec.size_bytes = p.stat().st_size
        pf = pq.ParquetFile(p)
        rec.rows = int(pf.metadata.num_rows)
        cols = list(pf.schema_arrow.names)
        rec.cols = len(cols)
        rec.columns = cols
        rec.schema_id = _schema_fingerprint(cols)
        chosen = date_col if date_col in cols else next(
            (c for c in _DATE_CANDIDATES if c in cols), None
        )
        if chosen is not None:
            dates = pd.read_parquet(p, columns=[chosen])[chosen]
            dates = pd.to_datetime(dates, errors="coerce").dropna()
            if len(dates):
                rec.date_min = str(dates.min().date())
                rec.date_max = str(dates.max().date())
    except Exception as exc:
        rec.status = "error"
        rec.error = f"{type(exc).__name__}: {str(exc)[:160]}"
    return rec


def build_inventory(
    paths: Iterable[str | Path],
    date_col: Optional[str] = None,
) -> list[InventoryRecord]:
    out = []
    for path in paths:
        p = Path(path)
        if p.is_dir():
            for child in sorted(p.rglob("*.parquet")):
                out.append(scan_parquet(child, date_col=date_col))
        else:
            out.append(scan_parquet(p, date_col=date_col))
    return out


def write_inventory(records: Iterable[InventoryRecord], out_dir: str | Path) -> dict:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    records = list(records)
    rows = [r.to_dict() for r in records]
    json_path = out / "inventory.json"
    csv_path = out / "inventory.csv"
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, indent=1)
    flat = []
    for r in rows:
        item = dict(r)
        item["columns"] = "|".join(r.get("columns") or [])
        flat.append(item)
    pd.DataFrame(flat).to_csv(csv_path, index=False, encoding="utf-8-sig")
    return {"json": str(json_path), "csv": str(csv_path), "records": len(rows)}
