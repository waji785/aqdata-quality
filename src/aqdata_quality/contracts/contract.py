"""Versioned dataset contracts and persistent contract registry."""
from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence

import pandas as pd

from .schema import schema_id
from .spec import DatasetSpec


def _infer_dtype(series: pd.Series) -> str:
    if pd.api.types.is_datetime64_any_dtype(series.dtype):
        return "datetime64"
    if pd.api.types.is_bool_dtype(series.dtype):
        return "bool"
    if pd.api.types.is_integer_dtype(series.dtype):
        return "int64"
    if pd.api.types.is_float_dtype(series.dtype):
        return "float64"
    return "string"


def _dtype_family(dtype: str) -> str:
    d = str(dtype).lower()
    if "datetime" in d or d in ("date", "timestamp"):
        return "datetime"
    if d in ("float", "float32", "float64", "double", "number", "numeric"):
        return "float"
    if d in ("int", "int32", "int64", "integer"):
        return "int"
    if d in ("bool", "boolean"):
        return "bool"
    if d in ("str", "string", "object", "category"):
        return "string"
    if d in ("any", "auto", "*"):
        return "any"
    return d


def _compatible(actual: str, expected: str) -> bool:
    exp = _dtype_family(expected)
    act = _dtype_family(actual)
    if exp == "any" or act == "any":
        return True
    if exp == act:
        return True
    # Numeric family: integer columns are valid where float is expected.
    if exp == "float" and act == "int":
        return True
    return False


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    dtype: str = "any"
    nullable: bool = True
    role: str = "feature"  # date | key | feature | flag | integer | label
    description: str = ""
    owner: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ColumnSpec":
        return cls(
            name=str(data["name"]),
            dtype=str(data.get("dtype", "any")),
            nullable=bool(data.get("nullable", True)),
            role=str(data.get("role", "feature")),
            description=str(data.get("description", "")),
            owner=str(data.get("owner", "")),
        )


@dataclass
class ContractIssue:
    check: str
    severity: str
    count: int = 0
    detail: str = ""
    samples: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class ContractReport:
    dataset: str
    version: str
    contract_hash: str
    schema_id: str
    rows: int = 0
    issues: list[ContractIssue] = field(default_factory=list)

    @property
    def fatal(self) -> bool:
        return any(i.severity == "fatal" for i in self.issues)

    @property
    def status(self) -> str:
        if self.fatal:
            return "fatal"
        if any(i.severity == "warning" for i in self.issues):
            return "warn"
        return "ok"

    def add(self, check: str, severity: str, count: int = 0,
            detail: str = "", samples: Sequence[str] | None = None) -> None:
        self.issues.append(ContractIssue(
            check=check,
            severity=severity,
            count=int(count),
            detail=detail,
            samples=[str(x) for x in (samples or [])][:20],
        ))

    def to_dict(self) -> dict:
        return {
            "dataset": self.dataset,
            "version": self.version,
            "contract_hash": self.contract_hash,
            "schema_id": self.schema_id,
            "rows": self.rows,
            "status": self.status,
            "fatal": self.fatal,
            "issues": [i.to_dict() for i in self.issues],
        }


@dataclass(frozen=True)
class DatasetContract:
    """Versioned column contract for a dataset."""

    dataset: str
    version: str
    columns: tuple[ColumnSpec, ...]
    keys: tuple[str, ...] = ()
    date_col: Optional[str] = None
    frequency: str = "1d"
    bars_per_day: int = 0
    required_cols: tuple[str, ...] = ()
    rules: tuple[str, ...] = ()
    description: str = ""
    owner: str = ""

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns)

    @property
    def schema_id(self) -> str:
        return schema_id(self.column_names)

    def contract_hash(self) -> str:
        payload = json.dumps(self.to_dict(), sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    def required(self) -> tuple[str, ...]:
        if self.required_cols:
            return tuple(self.required_cols)
        return tuple(c.name for c in self.columns if c.role in ("date", "key"))

    def to_dict(self) -> dict:
        return {
            "dataset": self.dataset,
            "version": self.version,
            "keys": list(self.keys),
            "date_col": self.date_col,
            "frequency": self.frequency,
            "bars_per_day": self.bars_per_day,
            "required_cols": list(self.required_cols),
            "rules": list(self.rules),
            "description": self.description,
            "owner": self.owner,
            "schema_id": self.schema_id,
            "columns": [c.to_dict() for c in self.columns],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "DatasetContract":
        cols = tuple(ColumnSpec.from_dict(c) for c in data.get("columns", []))
        return cls(
            dataset=str(data["dataset"]),
            version=str(data.get("version", "0.0.0")),
            columns=cols,
            keys=tuple(data.get("keys", ()) or ()),
            date_col=data.get("date_col"),
            frequency=str(data.get("frequency", "1d")),
            bars_per_day=int(data.get("bars_per_day", 0)),
            required_cols=tuple(data.get("required_cols", ()) or ()),
            rules=tuple(data.get("rules", ()) or ()),
            description=str(data.get("description", "")),
            owner=str(data.get("owner", "")),
        )

    @classmethod
    def from_frame(
        cls,
        df: pd.DataFrame,
        dataset: str,
        version: str = "1.0.0",
        keys: Sequence[str] = (),
        date_col: Optional[str] = None,
        required_cols: Optional[Sequence[str]] = None,
        rules: Sequence[str] = (),
        description: str = "",
        owner: str = "",
        column_owners: Optional[Mapping[str, str]] = None,
    ) -> "DatasetContract":
        column_owners = dict(column_owners or {})
        columns = tuple(
            ColumnSpec(
                name=str(c),
                dtype=_infer_dtype(df[c]),
                nullable=bool(df[c].isna().any()),
                role=(
                    "date" if date_col and c == date_col
                    else "key" if c in keys
                    else "feature"
                ),
                owner=str(column_owners.get(str(c), "")),
            )
            for c in df.columns
        )
        return cls(
            dataset=dataset,
            version=version,
            columns=columns,
            keys=tuple(keys),
            date_col=date_col,
            required_cols=tuple(required_cols or ()),
            rules=tuple(rules),
            description=description,
            owner=owner,
        )

    def to_dataset_spec(self) -> DatasetSpec:
        required = self.required()
        return DatasetSpec(
            name=self.dataset,
            keys=self.keys or ((self.date_col,) if self.date_col else ()),
            required_cols=required,
            date_col=self.date_col or "Date",
            frequency=self.frequency,
            bars_per_day=self.bars_per_day,
            description=self.description,
        )

    def validate_frame(
        self,
        df: pd.DataFrame,
        *,
        allow_extra: bool = True,
        check_dtypes: bool = True,
    ) -> ContractReport:
        report = ContractReport(
            dataset=self.dataset,
            version=self.version,
            contract_hash=self.contract_hash(),
            schema_id=self.schema_id,
            rows=len(df),
        )
        actual = list(df.columns)
        missing = [c for c in self.required() if c not in actual]
        if missing:
            report.add("missing_required_columns", "fatal", len(missing),
                       "missing required columns: " + ",".join(missing), missing)
        extra = [c for c in actual if c not in self.column_names]
        if extra and not allow_extra:
            report.add("unexpected_columns", "fatal", len(extra),
                       "unexpected columns: " + ",".join(extra), extra)
        elif extra:
            report.add("extra_columns", "info", len(extra),
                       "extra columns not declared in contract", extra)
        if check_dtypes:
            mismatches = []
            for spec in self.columns:
                if spec.name not in df.columns:
                    continue
                actual_dtype = _infer_dtype(df[spec.name])
                if not _compatible(actual_dtype, spec.dtype):
                    mismatches.append(f"{spec.name}: expected {spec.dtype}, got {actual_dtype}")
            if mismatches:
                report.add("dtype_mismatch", "fatal", len(mismatches),
                           "; ".join(mismatches[:10]), mismatches)
        for key in self.keys:
            if key in df.columns:
                null_count = int(df[key].isna().sum())
                if null_count:
                    report.add("null_primary_key", "fatal", null_count,
                               f"primary key {key!r} contains nulls", [key])
        if self.date_col and self.date_col in df.columns:
            dates = pd.to_datetime(df[self.date_col], errors="coerce")
            if dates.notna().any() and not dates.dropna().is_monotonic_increasing:
                report.add("date_not_sorted", "warning", 1,
                           f"{self.date_col} is not ascending")
        for col in self.columns:
            if not col.nullable and col.name in df.columns:
                n = int(df[col.name].isna().sum())
                if n:
                    report.add("non_nullable_violation", "fatal", n,
                               f"non-nullable column {col.name!r} has nulls", [col.name])
        return report


class ContractRegistry:
    """Persistent JSON registry of dataset contracts with version history."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def _load(self) -> dict:
        if not self.path.exists():
            return {"contracts": {}}
        try:
            with open(self.path, encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict) and "contracts" in data:
                return data
        except Exception:
            pass
        return {"contracts": {}}

    def _write(self, data: dict) -> None:
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=1)
        os.replace(tmp, self.path)

    def register(self, contract: DatasetContract, overwrite: bool = True) -> dict:
        data = self._load()
        ds = data["contracts"].setdefault(contract.dataset, {})
        key = contract.version
        if key in ds and not overwrite:
            raise ValueError(f"contract {contract.dataset}@{key} already exists")
        ds[key] = contract.to_dict()
        ds[key]["registered_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        data["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        self._write(data)
        return ds[key]

    def get(self, dataset: str, version: Optional[str] = None) -> DatasetContract:
        data = self._load()
        versions = data["contracts"].get(dataset)
        if not versions:
            raise KeyError(f"contract not found for dataset {dataset!r}")
        if version is None:
            version = sorted(versions.keys())[-1]
        if version not in versions:
            raise KeyError(f"contract version not found: {dataset}@{version}")
        return DatasetContract.from_dict(versions[version])

    def list_contracts(self) -> list[dict]:
        data = self._load()
        out = []
        for dataset, versions in data["contracts"].items():
            for version, spec in versions.items():
                out.append({
                    "dataset": dataset,
                    "version": version,
                    "schema_id": spec.get("schema_id", ""),
                    "registered_at": spec.get("registered_at", ""),
                    "columns": len(spec.get("columns", [])),
                })
        return sorted(out, key=lambda x: (x["dataset"], x["version"]))

    def check_compatibility(self, old: DatasetContract,
                            new: DatasetContract) -> dict:
        old_cols = set(old.column_names)
        new_cols = set(new.column_names)
        missing = sorted(old_cols - new_cols)
        added = sorted(new_cols - old_cols)
        dtype_changes = []
        old_by_name = {c.name: c for c in old.columns}
        for c in new.columns:
            if c.name in old_by_name and _dtype_family(c.dtype) != _dtype_family(old_by_name[c.name].dtype):
                dtype_changes.append({
                    "column": c.name,
                    "old": old_by_name[c.name].dtype,
                    "new": c.dtype,
                })
        breaking = bool(missing or dtype_changes)
        return {
            "compatible": not breaking,
            "breaking": breaking,
            "removed_columns": missing,
            "added_columns": added,
            "dtype_changes": dtype_changes,
            "old_version": old.version,
            "new_version": new.version,
        }
