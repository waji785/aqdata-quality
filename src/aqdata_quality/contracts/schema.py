"""Schema fingerprinting and non-destructive schema normalization."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Sequence

import pandas as pd


@dataclass(frozen=True)
class SchemaDiff:
    kind: str
    missing_columns: tuple[str, ...]
    extra_columns: tuple[str, ...]
    canonical_prefix: bool
    schema_id: str

    def to_dict(self) -> dict:
        return {
            "kind": self.kind,
            "missing_columns": list(self.missing_columns),
            "extra_columns": list(self.extra_columns),
            "canonical_prefix": self.canonical_prefix,
            "schema_id": self.schema_id,
        }


def schema_id(columns: Iterable[str]) -> str:
    """Stable short fingerprint for an ordered column list."""
    payload = "|".join(map(str, columns)).encode("utf-8")
    return hashlib.sha1(payload).hexdigest()[:12]


def load_canonical_schema(path: str | Path) -> tuple[str, ...]:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    cols = data["canonical_columns"] if isinstance(data, dict) else data
    return tuple(str(c) for c in cols)


def diff_schema(columns: Sequence[str], canonical: Sequence[str]) -> SchemaDiff:
    cols = [str(c) for c in columns]
    canon = [str(c) for c in canonical]
    missing = tuple(c for c in canon if c not in cols)
    extra = tuple(c for c in cols if c not in canon)
    order_ok = cols[: len(canon)] == canon
    if not missing and not extra and cols == canon:
        kind = "canonical"
    elif not missing and not extra:
        kind = "reorder_only"
    elif missing and not extra:
        kind = "missing_columns"
    elif not missing and extra:
        kind = "extra_columns"
    else:
        kind = "mixed"
    return SchemaDiff(
        kind=kind,
        missing_columns=missing,
        extra_columns=extra,
        canonical_prefix=order_ok,
        schema_id=schema_id(cols),
    )


def normalize_frame(
    frame: pd.DataFrame,
    canonical: Sequence[str],
    keep_extra: bool = True,
) -> pd.DataFrame:
    """Place canonical columns first and add missing canonical columns as NA.

    No values are imputed and no rows are dropped.
    """
    canon = list(canonical)
    extras_all = [c for c in frame.columns if c not in canon] if keep_extra else []
    out = frame.reindex(columns=canon + extras_all)
    for c in canon:
        if c not in out.columns:
            out[c] = pd.NA
    return out
