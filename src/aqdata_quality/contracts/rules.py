"""Configurable severity and enable/disable overrides for validation rules."""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Mapping

if TYPE_CHECKING:
    from ..validators.models import Issue, QualityReport


VALID_SEVERITIES = ("info", "warning", "fatal")


@dataclass(frozen=True)
class RuleOverride:
    enabled: bool = True
    severity: str | None = None

    def __post_init__(self):
        if self.severity is not None and self.severity not in VALID_SEVERITIES:
            raise ValueError(f"invalid rule severity: {self.severity!r}")


@dataclass(frozen=True)
class RuleConfig:
    """Override severity or disable individual checks.

    Example::

        RuleConfig.from_dict({
            "rules": {
                "extreme_return": {"severity": "info"},
                "null_volume": {"enabled": False},
            }
        })
    """

    rules: Mapping[str, RuleOverride] = field(default_factory=dict)

    def apply(self, report: "QualityReport") -> "QualityReport":
        """Apply overrides in place to a QualityReport and return it."""
        if not self.rules:
            return report
        kept: list["Issue"] = []
        for issue in report.issues:
            override = self.rules.get(issue.check)
            if override is not None:
                if not override.enabled:
                    continue
                if override.severity is not None:
                    issue = replace(issue, severity=override.severity)
            kept.append(issue)
        report.issues = kept
        return report

    @classmethod
    def from_dict(cls, data: Mapping[str, Any] | None) -> "RuleConfig":
        if not data:
            return cls()
        raw = data.get("rules", data) if isinstance(data, Mapping) else {}
        rules: dict[str, RuleOverride] = {}
        for name, spec in (raw or {}).items():
            if isinstance(spec, RuleOverride):
                rules[str(name)] = spec
            elif isinstance(spec, str):
                rules[str(name)] = RuleOverride(severity=spec)
            elif isinstance(spec, Mapping):
                rules[str(name)] = RuleOverride(
                    enabled=bool(spec.get("enabled", True)),
                    severity=spec.get("severity"),
                )
            else:
                raise TypeError(f"invalid rule config for {name!r}")
        return cls(rules=rules)

    def to_dict(self) -> dict:
        return {
            "rules": {
                name: {"enabled": ov.enabled, "severity": ov.severity}
                for name, ov in self.rules.items()
            }
        }
