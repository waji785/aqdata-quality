"""Configurable semantic cleaning policies."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

from .classifier import classify_column

VALID_FILLS = {
    "zero", "ffill", "ffill_zero", "cross_median_zero",
    "cross_median_ffill_zero", "none",
}


@dataclass(frozen=True)
class ColumnPolicy:
    """Per-column overrides."""

    semantic: str | None = None
    fill: str | None = None
    add_na_flag: bool | None = None
    min_cross: int | None = None


@dataclass(frozen=True)
class ResolvedColumnPolicy:
    semantic: str
    fill: str
    add_na_flag: bool
    min_cross: int


def default_fill(semantic: str, cross_median: bool = True,
                 allow_ffill: bool = True) -> str:
    if semantic in ("EVENT", "FLAG"):
        return "zero"
    if semantic == "PRICEVOL":
        return "none"
    if semantic in ("SNAPSHOT", "MARKET"):
        return "ffill_zero" if allow_ffill else "zero"
    if cross_median:
        return "cross_median_ffill_zero" if allow_ffill else "cross_median_zero"
    return "ffill_zero" if allow_ffill else "zero"


@dataclass(frozen=True)
class CleaningPolicy:
    """Global cleaning policy with optional per-column overrides."""

    overrides: Mapping[str, ColumnPolicy] = field(default_factory=dict)
    add_na_flags: bool = False
    cross_median: bool = True
    allow_ffill: bool = True
    min_cross: int = 20

    def resolve(self, col: str) -> ResolvedColumnPolicy:
        override = self.overrides.get(str(col))
        semantic = (override.semantic if override and override.semantic else None)
        if semantic is None:
            semantic = classify_column(col)
        fill = override.fill if override and override.fill else None
        if fill is None:
            fill = default_fill(semantic, self.cross_median, self.allow_ffill)
        if fill not in VALID_FILLS:
            raise ValueError(f"unknown fill policy {fill!r} for column {col!r}")
        min_cross = (
            override.min_cross
            if override and override.min_cross is not None
            else self.min_cross
        )
        add_flag = (
            override.add_na_flag
            if override and override.add_na_flag is not None
            else (self.add_na_flags and semantic == "DENSE")
        )
        return ResolvedColumnPolicy(
            semantic=semantic,
            fill=fill,
            add_na_flag=bool(add_flag),
            min_cross=int(min_cross),
        )

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "CleaningPolicy":
        raw_overrides = data.get("overrides", {}) or {}
        overrides: dict[str, ColumnPolicy] = {}
        for col, spec in raw_overrides.items():
            if isinstance(spec, ColumnPolicy):
                overrides[str(col)] = spec
            elif isinstance(spec, Mapping):
                overrides[str(col)] = ColumnPolicy(
                    semantic=spec.get("semantic"),
                    fill=spec.get("fill"),
                    add_na_flag=spec.get("add_na_flag"),
                    min_cross=spec.get("min_cross"),
                )
            else:
                raise TypeError(f"invalid override for {col!r}: {type(spec)}")
        return cls(
            overrides=overrides,
            add_na_flags=bool(data.get("add_na_flags", False)),
            cross_median=bool(data.get("cross_median", True)),
            allow_ffill=bool(data.get("allow_ffill", True)),
            min_cross=int(data.get("min_cross", 20)),
        )

    def to_dict(self) -> dict:
        return {
            "add_na_flags": self.add_na_flags,
            "cross_median": self.cross_median,
            "allow_ffill": self.allow_ffill,
            "min_cross": self.min_cross,
            "overrides": {
                col: {
                    "semantic": p.semantic,
                    "fill": p.fill,
                    "add_na_flag": p.add_na_flag,
                    "min_cross": p.min_cross,
                }
                for col, p in self.overrides.items()
            },
        }
