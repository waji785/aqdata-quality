"""Incremental / streaming quality gate with persistent watermark state."""
from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import pandas as pd

from .contracts.rules import RuleConfig
from .contracts.schema import schema_id
from .contracts.spec import STOCK_DAILY, DatasetSpec
from .validators import (
    check_daily_frame,
    check_minute_frame,
)
from .validators.models import QualityReport


@dataclass
class IncrementalResult:
    accepted: bool
    report: QualityReport
    watermark_before: str = ""
    watermark_after: str = ""
    new_dates: List[str] = field(default_factory=list)
    duplicate_dates: List[str] = field(default_factory=list)
    out_of_order: List[str] = field(default_factory=list)
    persisted: bool = False
    state: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "accepted": self.accepted,
            "report": self.report.to_dict(),
            "watermark_before": self.watermark_before,
            "watermark_after": self.watermark_after,
            "new_dates": self.new_dates,
            "duplicate_dates": self.duplicate_dates,
            "out_of_order": self.out_of_order,
            "persisted": self.persisted,
            "state": self.state,
        }


class IncrementalQualityGate:
    """Validate and accept incremental batches with watermark + schema checks.

    State JSON tracks the dataset schema id, latest accepted date (watermark),
    seen dates and accepted row count. A batch is rejected when the underlying
    quality gate is fatal, schema drifts, or a partition is duplicated.
    """

    def __init__(
        self,
        spec: DatasetSpec = STOCK_DAILY,
        rules: Optional[RuleConfig] = None,
        state_path: Optional[str | Path] = None,
        allow_out_of_order: bool = False,
        strict_schema: bool = True,
    ):
        self.spec = spec
        self.rules = rules
        self.state_path = Path(state_path) if state_path else None
        self.allow_out_of_order = allow_out_of_order
        self.strict_schema = strict_schema
        self.state = self._load_state()

    def _empty_state(self) -> dict:
        return {
            "dataset": self.spec.name,
            "schema_id": "",
            "watermark": "",
            "seen_dates": [],
            "rows": 0,
            "updated_at": "",
        }

    def _load_state(self) -> dict:
        if self.state_path is None or not self.state_path.exists():
            return self._empty_state()
        try:
            with open(self.state_path, encoding="utf-8") as f:
                data = json.load(f)
            base = self._empty_state()
            base.update(data if isinstance(data, dict) else {})
            return base
        except Exception:
            return self._empty_state()

    def _persist(self) -> bool:
        if self.state_path is None:
            return False
        self.state["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(self.state_path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.state, f, ensure_ascii=False, indent=1)
        os.replace(tmp, self.state_path)
        return True

    def _validate(
        self,
        df: pd.DataFrame,
        code: str,
        expected_dates: Optional[Sequence[str]],
        traded_dates: Optional[Sequence[str]],
    ) -> QualityReport:
        if self.spec.name == "stock_daily":
            return check_daily_frame(
                df, code=code, spec=self.spec, rules=self.rules
            )
        if self.spec.bars_per_day:
            return check_minute_frame(
                df,
                code=code,
                spec=self.spec,
                expected_dates=expected_dates,
                traded_dates=traded_dates,
                rules=self.rules,
            )
        raise ValueError(f"unsupported incremental dataset: {self.spec.name}")

    def process(
        self,
        df: pd.DataFrame,
        *,
        code: str = "",
        expected_dates: Optional[Sequence[str]] = None,
        traded_dates: Optional[Sequence[str]] = None,
    ) -> IncrementalResult:
        report = self._validate(df, code, expected_dates, traded_dates)
        current_schema = schema_id(df.columns)
        if (
            self.strict_schema
            and self.state.get("schema_id")
            and current_schema != self.state["schema_id"]
        ):
            report.add(
                "schema_drift",
                "fatal",
                1,
                f"schema changed from {self.state['schema_id']} to {current_schema}",
            )

        dates = pd.to_datetime(df[self.spec.date_col], errors="coerce").dropna()
        dates = sorted({str(x.date()) for x in dates.dt.normalize().unique()})
        watermark_before = str(self.state.get("watermark") or "")
        watermark_ts = pd.Timestamp(watermark_before) if watermark_before else None
        seen = set(self.state.get("seen_dates") or [])
        duplicate_dates = [d for d in dates if d in seen]
        if duplicate_dates:
            report.add(
                "duplicate_partition",
                "fatal",
                len(duplicate_dates),
                "batch contains already accepted dates",
                duplicate_dates,
            )
        out_of_order = [
            d for d in dates
            if watermark_ts is not None
            and pd.Timestamp(d) < watermark_ts
            and d not in duplicate_dates
        ]
        if out_of_order:
            report.add(
                "out_of_order_partition",
                "warning" if self.allow_out_of_order else "fatal",
                len(out_of_order),
                "batch contains dates older than watermark",
                out_of_order,
            )

        if self.rules is not None:
            self.rules.apply(report)

        if report.fatal:
            report.metrics["incremental_accepted"] = False
            return IncrementalResult(
                accepted=False,
                report=report,
                watermark_before=watermark_before,
                watermark_after=watermark_before,
                new_dates=[],
                duplicate_dates=duplicate_dates,
                out_of_order=out_of_order,
                persisted=False,
                state=dict(self.state),
            )

        new_watermark = watermark_before
        if dates:
            new_watermark = max([watermark_before] + dates)
        self.state["schema_id"] = self.state.get("schema_id") or current_schema
        self.state["seen_dates"] = sorted(seen | set(dates))
        self.state["watermark"] = new_watermark
        self.state["rows"] = int(self.state.get("rows", 0)) + int(len(df))
        persisted = self._persist()
        report.metrics["incremental_accepted"] = True
        report.metrics["watermark"] = new_watermark
        return IncrementalResult(
            accepted=True,
            report=report,
            watermark_before=watermark_before,
            watermark_after=new_watermark,
            new_dates=[d for d in dates if d not in seen],
            duplicate_dates=[],
            out_of_order=out_of_order,
            persisted=persisted,
            state=dict(self.state),
        )
