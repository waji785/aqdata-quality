"""5-field cron matching, due-job execution and external scheduler adapters."""
from __future__ import annotations

import json
import os
import subprocess
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set


def _parse_field(expr: str, lo: int, hi: int) -> Set[int]:
    values: Set[int] = set()
    for part in str(expr).split(","):
        part = part.strip()
        if not part:
            raise ValueError("empty cron field segment")
        step = 1
        if "/" in part:
            base, step_s = part.split("/", 1)
            step = int(step_s)
            if step <= 0:
                raise ValueError("cron step must be positive")
        else:
            base = part
        if base == "*":
            start, end = lo, hi
        elif "-" in base:
            a, b = base.split("-", 1)
            start, end = int(a), int(b)
        else:
            start = end = int(base)
        if start < lo or end > hi or start > end:
            raise ValueError(f"cron value out of range [{lo},{hi}]: {part!r}")
        values.update(range(start, end + 1, step))
    return values


class CronExpression:
    """Standard 5-field cron: minute hour day-of-month month day-of-week.

    Day-of-week uses 0=Sunday (7 is also accepted as Sunday).
    When both day-of-month and day-of-week are restricted, either may match
    (standard cron OR semantics).
    """

    def __init__(self, expression: str):
        fields = str(expression).split()
        if len(fields) != 5:
            raise ValueError("cron expression must have exactly 5 fields")
        self.expression = " ".join(fields)
        self.minutes = _parse_field(fields[0], 0, 59)
        self.hours = _parse_field(fields[1], 0, 23)
        self.doms = _parse_field(fields[2], 1, 31)
        self.months = _parse_field(fields[3], 1, 12)
        dow = _parse_field(fields[4], 0, 7)
        self.dows = {0 if v == 7 else v for v in dow}
        self.dom_restricted = fields[2] != "*"
        self.dow_restricted = fields[4] != "*"

    def matches(self, dt: datetime) -> bool:
        if dt.minute not in self.minutes or dt.hour not in self.hours:
            return False
        if dt.month not in self.months:
            return False
        dom_ok = dt.day in self.doms
        cron_dow = (dt.weekday() + 1) % 7  # Python Mon=0 -> cron Sun=0
        dow_ok = cron_dow in self.dows
        if self.dom_restricted and self.dow_restricted:
            return dom_ok or dow_ok
        return dom_ok and dow_ok

    def next_run(self, after: datetime, max_days: int = 366) -> Optional[datetime]:
        cur = after.replace(second=0, microsecond=0) + timedelta(minutes=1)
        limit = after + timedelta(days=max_days)
        while cur <= limit:
            if self.matches(cur):
                return cur
            cur += timedelta(minutes=1)
        return None


@dataclass
class ScheduleSpec:
    name: str
    cron: str
    command: str = ""
    description: str = ""
    enabled: bool = True
    params: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        self.cron_obj = CronExpression(self.cron)

    def to_dict(self) -> dict:
        data = asdict(self)
        data.pop("cron_obj", None)
        return data

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ScheduleSpec":
        return cls(
            name=str(data["name"]),
            cron=str(data["cron"]),
            command=str(data.get("command", "")),
            description=str(data.get("description", "")),
            enabled=bool(data.get("enabled", True)),
            params=dict(data.get("params") or {}),
        )


def load_schedules(path: str | Path) -> List[ScheduleSpec]:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    raw = data.get("schedules", []) if isinstance(data, dict) else data
    return [ScheduleSpec.from_dict(x) for x in raw]


class SchedulerRunner:
    """Evaluate due schedules at a given time and run their command/handler.

    This is intentionally local and deterministic; external deployments can
    export the same schedule definitions via the crontab/Kubernetes/Airflow
    adapters below.
    """

    def __init__(
        self,
        schedules: Sequence[ScheduleSpec],
        handlers: Optional[Mapping[str, Callable[[ScheduleSpec], Any]]] = None,
        state_path: Optional[str | Path] = None,
        audit_path: Optional[str | Path] = None,
        run_command: bool = False,
    ):
        self.schedules = list(schedules)
        self.handlers = dict(handlers or {})
        self.state_path = Path(state_path) if state_path else None
        self.audit_path = Path(audit_path) if audit_path else None
        self.run_command = bool(run_command)
        self.last_runs: Dict[str, str] = {}
        self._load_state()

    def _load_state(self) -> None:
        if self.state_path and self.state_path.exists():
            try:
                with open(self.state_path, encoding="utf-8") as f:
                    data = json.load(f)
                self.last_runs = dict(data.get("last_runs") or {})
            except Exception:
                self.last_runs = {}

    def _save_state(self) -> None:
        if not self.state_path:
            return
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(self.state_path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"last_runs": self.last_runs}, f, indent=1)
        os.replace(tmp, self.state_path)

    def _audit(self, record: dict) -> None:
        if not self.audit_path:
            return
        self.audit_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.audit_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")

    def due(self, now: datetime) -> List[ScheduleSpec]:
        stamp = now.strftime("%Y-%m-%d %H:%M")
        return [
            s for s in self.schedules
            if s.enabled and s.cron_obj.matches(now) and self.last_runs.get(s.name) != stamp
        ]

    def run_due(self, now: Optional[datetime] = None, dry_run: bool = False) -> List[dict]:
        now = now or datetime.now()
        stamp = now.strftime("%Y-%m-%d %H:%M")
        results = []
        for spec in self.due(now):
            status = "ok"
            error = ""
            output = None
            if not dry_run:
                try:
                    if spec.name in self.handlers:
                        output = self.handlers[spec.name](spec)
                    elif self.run_command and spec.command:
                        proc = subprocess.run(
                            spec.command, shell=True, capture_output=True,
                            text=True, timeout=3600,
                        )
                        output = {"returncode": proc.returncode, "stdout": proc.stdout[-2000:]}
                        if proc.returncode != 0:
                            status = "failed"
                            error = proc.stderr[-1000:]
                    else:
                        status = "skipped"
                except Exception as exc:
                    status = "failed"
                    error = f"{type(exc).__name__}: {str(exc)[:300]}"
                self.last_runs[spec.name] = stamp
                self._save_state()
            else:
                status = "dry_run"
            record = {
                "schedule": spec.name,
                "cron": spec.cron,
                "scheduled_for": stamp,
                "status": status,
                "error": error,
                "output": output,
                "dry_run": bool(dry_run),
            }
            self._audit(record)
            results.append(record)
        return results


def render_crontab(schedules: Sequence[ScheduleSpec]) -> str:
    lines = ["# Generated by aqdata-quality; adjust environment before installing."]
    for s in schedules:
        if not s.enabled:
            continue
        cmd = s.command or f"aqdq run {s.name}"
        lines.append(f"{s.cron} {cmd}")
    return "\n".join(lines) + "\n"


def _yaml_scalar(value: Any) -> str:
    text = str(value)
    return json.dumps(text) if any(ch in text for ch in ":#{}[],&*?|-<>=!%@`\"'") or text == "" else text


def render_kubernetes_cronjob(
    schedule: ScheduleSpec,
    *,
    name: str,
    image: str,
    namespace: str = "default",
    command: Optional[Sequence[str]] = None,
) -> str:
    args = list(command) if command else ["aqdq", "run", schedule.name]
    lines = [
        "apiVersion: batch/v1",
        "kind: CronJob",
        "metadata:",
        f"  name: {_yaml_scalar(name)}",
        f"  namespace: {_yaml_scalar(namespace)}",
        "spec:",
        f"  schedule: {_yaml_scalar(schedule.cron)}",
        "  jobTemplate:",
        "    spec:",
        "      template:",
        "        spec:",
        "          restartPolicy: OnFailure",
        "          containers:",
        f"            - name: {_yaml_scalar(name)}",
        f"              image: {_yaml_scalar(image)}",
        "              args:",
    ]
    lines.extend(f"                - {_yaml_scalar(a)}" for a in args)
    return "\n".join(lines) + "\n"


def render_airflow_dag(
    schedules: Sequence[ScheduleSpec],
    *,
    dag_id: str = "aqdata_quality",
    default_image: str = "python:3.12-slim",
) -> str:
    lines = [
        '"""Generated Airflow DAG for aqdata-quality schedules."""',
        "from datetime import datetime",
        "from airflow import DAG",
        "from airflow.providers.standard.operators.bash import BashOperator",
        "",
        "with DAG(",
        f"    dag_id={dag_id!r},",
        "    start_date=datetime(2026, 1, 1),",
        "    schedule=None,",
        "    catchup=False,",
        ") as dag:",
    ]
    if not schedules:
        lines.append("    pass")
    for s in schedules:
        if not s.enabled:
            continue
        task_id = "".join(c if c.isalnum() or c == "_" else "_" for c in s.name)
        cmd = s.command or f"aqdq run {s.name}"
        lines.extend([
            f"    {task_id} = BashOperator(",
            f"        task_id={task_id!r},",
            f"        bash_command={cmd!r},",
            f"        schedule={s.cron!r},",
            "        dag=dag,",
            "    )",
        ])
    return "\n".join(lines) + "\n"
