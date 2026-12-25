"""Generic local Parquet adapter.

No vendor data or credentials are bundled. The adapter only reads local
files and optionally maps vendor column names to canonical names.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Mapping, Optional, Sequence

import pandas as pd

# Common Tushare-style daily names. Already-canonical frames are unaffected.
DEFAULT_DAILY_COLUMN_MAP = {
    "trade_date": "Date",
    "pre_close": "PreClose",
    "open": "Open",
    "high": "High",
    "low": "Low",
    "close": "Close",
    "vol": "Volume",
    "amount": "Amount",
    "pct_chg": "PctChg",
    "ts_code": "ts_code",
}


@dataclass
class LocalParquetAdapter:
    root: str | Path
    daily_subdir: str = "daily"
    minute_subdir: str = "minute30"
    column_map: Mapping[str, str] = field(default_factory=dict)
    use_default_daily_map: bool = True

    def __post_init__(self):
        self.root = Path(self.root)

    def _resolve_map(self, use_default: bool) -> dict[str, str]:
        mapping = dict(DEFAULT_DAILY_COLUMN_MAP) if use_default else {}
        mapping.update(self.column_map or {})
        return mapping

    def map_columns(self, df: pd.DataFrame, use_default: bool = False) -> pd.DataFrame:
        mapping = self._resolve_map(use_default)
        rename = {src: dst for src, dst in mapping.items() if src in df.columns and dst not in df.columns}
        return df.rename(columns=rename) if rename else df

    def _daily_files(self) -> list[Path]:
        base = self.root / self.daily_subdir
        if base.exists():
            return sorted(base.glob("*.parquet"))
        return sorted(self.root.glob("*.parquet"))

    def list_daily_codes(self) -> list[str]:
        return [p.stem for p in self._daily_files()]

    def read_daily(self, code: str, normalize: bool = True) -> pd.DataFrame:
        base = self.root / self.daily_subdir
        candidates = [base / f"{code}.parquet", self.root / f"{code}.parquet"]
        path = next((p for p in candidates if p.exists()), None)
        if path is None:
            raise FileNotFoundError(f"daily parquet not found for code {code!r} under {self.root}")
        df = pd.read_parquet(path)
        df = self.map_columns(df, use_default=self.use_default_daily_map)
        if normalize and "Date" in df.columns:
            df = df.copy()
            df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
        return df

    def read_daily_dir(self, codes: Optional[Sequence[str]] = None) -> dict[str, pd.DataFrame]:
        files = self._daily_files()
        if codes is not None:
            wanted = set(codes)
            files = [p for p in files if p.stem in wanted]
        return {p.stem: self.read_daily(p.stem, normalize=True) for p in files}

    def read_minute(self, code: str) -> pd.DataFrame:
        base = self.root / self.minute_subdir
        candidates = [base / f"{code}.parquet", self.root / f"{code}.parquet"]
        path = next((p for p in candidates if p.exists()), None)
        if path is None:
            raise FileNotFoundError(f"minute parquet not found for code {code!r} under {self.root}")
        df = pd.read_parquet(path)
        df = self.map_columns(df, use_default=False)
        if "Date" in df.columns:
            df = df.copy()
            df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
        return df

    def read_dataset(
        self,
        paths: Iterable[str | Path],
        columns: Optional[Sequence[str]] = None,
        use_default_daily_map: bool = True,
    ) -> pd.DataFrame:
        frames = []
        for path in paths:
            df = pd.read_parquet(path, columns=list(columns) if columns else None)
            df = self.map_columns(df, use_default=use_default_daily_map)
            frames.append(df)
        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)

    def read_all_parquet(self) -> pd.DataFrame:
        return self.read_dataset(sorted(self.root.rglob("*.parquet")))
