"""Unified quality gate facade."""
from __future__ import annotations

from typing import Sequence

import pandas as pd

from ..contracts.rules import RuleConfig
from ..contracts.spec import STOCK_DAILY, DatasetSpec
from .daily import check_daily_frame
from .minute import check_minute_frame
from .models import QualityFatal, QualityReport
from .tick import check_tick_frame, check_tick_parquet


class QualityGate:
    """Run validators for a configured dataset specification and rule config."""

    def __init__(self, spec: DatasetSpec = STOCK_DAILY,
                 rules: RuleConfig | None = None):
        self.spec = spec
        self.rules = rules

    def _rules(self, rules: RuleConfig | None) -> RuleConfig | None:
        return rules if rules is not None else self.rules

    def validate_daily(
        self,
        df: pd.DataFrame,
        code: str = "",
        rules: RuleConfig | None = None,
    ) -> QualityReport:
        return check_daily_frame(
            df, code=code, spec=self.spec, rules=self._rules(rules)
        )

    def validate_minute(
        self,
        df: pd.DataFrame,
        code: str = "",
        expected_dates: Sequence[str] | None = None,
        traded_dates: Sequence[str] | None = None,
        rules: RuleConfig | None = None,
    ) -> QualityReport:
        return check_minute_frame(
            df,
            code=code,
            spec=self.spec,
            expected_dates=expected_dates,
            traded_dates=traded_dates,
            rules=self._rules(rules),
        )

    def validate_tick_frame(
        self,
        df: pd.DataFrame,
        expected_dates: Sequence[str],
        universe_size: int,
        rules: RuleConfig | None = None,
    ) -> QualityReport:
        return check_tick_frame(
            df,
            expected_dates,
            universe_size,
            spec=self.spec,
            rules=self._rules(rules),
        )

    def validate_tick_parquet(
        self,
        path: str,
        expected_dates: Sequence[str],
        universe_size: int,
        rules: RuleConfig | None = None,
    ) -> QualityReport:
        return check_tick_parquet(
            path,
            expected_dates,
            universe_size,
            spec=self.spec,
            rules=self._rules(rules),
        )

    @staticmethod
    def enforce(report: QualityReport) -> None:
        if report.fatal:
            detail = "; ".join(
                f"{issue.check}:{issue.count}"
                for issue in report.issues
                if issue.severity == "fatal"
            )
            raise QualityFatal(
                f"{report.dataset}[{report.partition}] fatal: {detail[:500]}"
            )
