"""Quality alert rules and dependency-free notification hooks."""
from __future__ import annotations

import json
import os
import time
import urllib.request
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence


@dataclass
class AlertRule:
    name: str
    field: str
    op: str  # > >= < <= == != in truthy
    threshold: Any = None
    severity: str = "warning"
    message: str = ""

    def matches(self, record: Mapping[str, Any]) -> bool:
        if self.field not in record:
            return False
        value = record.get(self.field)
        if self.op == "truthy":
            return bool(value)
        if self.op == "in":
            return value in (self.threshold or [])
        if value is None or isinstance(value, bool):
            v = value
        else:
            v = value
        try:
            if isinstance(self.threshold, (int, float)) and not isinstance(v, bool):
                v = float(v)
                t = float(self.threshold)
            else:
                t = self.threshold
            if self.op == ">":
                return v > t
            if self.op == ">=":
                return v >= t
            if self.op == "<":
                return v < t
            if self.op == "<=":
                return v <= t
            if self.op == "==":
                return v == t
            if self.op == "!=":
                return v != t
        except Exception:
            return False
        return False

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "AlertRule":
        if "name" not in data or "field" not in data or "op" not in data:
            raise ValueError("alert rule requires name, field and op")
        op = str(data["op"])
        if op not in (">", ">=", "<", "<=", "==", "!=", "in", "truthy"):
            raise ValueError(f"unsupported alert operator: {op!r}")
        return cls(
            name=str(data["name"]),
            field=str(data["field"]),
            op=op,
            threshold=data.get("threshold"),
            severity=str(data.get("severity", "warning")),
            message=str(data.get("message", "")),
        )

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class AlertEvent:
    rule: str
    severity: str
    message: str
    field: str
    value: Any
    threshold: Any
    run_id: str = ""
    timestamp: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


def load_alert_rules(path: str | Path) -> List[AlertRule]:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    raw = data.get("alerts", []) if isinstance(data, dict) else data
    return [AlertRule.from_dict(x) for x in raw]


def evaluate_record(record: Mapping[str, Any], rules: Sequence[AlertRule]) -> List[AlertEvent]:
    events: List[AlertEvent] = []
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    for rule in rules:
        if not rule.matches(record):
            continue
        value = record.get(rule.field)
        message = rule.message or (
            f"{rule.name}: {rule.field}={value} {rule.op} {rule.threshold}"
        )
        events.append(AlertEvent(
            rule=rule.name,
            severity=rule.severity,
            message=message,
            field=rule.field,
            value=value,
            threshold=rule.threshold,
            run_id=str(record.get("run_id", "")),
            timestamp=now,
        ))
    return events


def evaluate_history(records: Sequence[Mapping[str, Any]],
                     rules: Sequence[AlertRule]) -> List[AlertEvent]:
    events: List[AlertEvent] = []
    for record in records:
        events.extend(evaluate_record(record, rules))
    return events


class AlertChannel:
    def send(self, event: AlertEvent) -> None:
        raise NotImplementedError


class LogChannel(AlertChannel):
    def __init__(self, path: str | Path):
        self.path = Path(path)

    def send(self, event: AlertEvent) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(event.to_dict(), ensure_ascii=False, default=str) + "\n")


class CallbackChannel(AlertChannel):
    def __init__(self, fn: Callable[[AlertEvent], Any]):
        self.fn = fn

    def send(self, event: AlertEvent) -> None:
        self.fn(event)


class WebhookChannel(AlertChannel):
    """POST JSON to an HTTP webhook (Slack/Feishu-compatible payload by default)."""

    def __init__(
        self,
        url: str,
        timeout: float = 5.0,
        headers: Optional[Dict[str, str]] = None,
        sender: Optional[Callable[[str, bytes, Dict[str, str]], Any]] = None,
    ):
        self.url = url
        self.timeout = float(timeout)
        self.headers = dict(headers or {"Content-Type": "application/json"})
        self.sender = sender

    def _payload(self, event: AlertEvent) -> bytes:
        return json.dumps({
            "text": event.message,
            "event": event.to_dict(),
        }, ensure_ascii=False, default=str).encode("utf-8")

    def send(self, event: AlertEvent) -> None:
        body = self._payload(event)
        if self.sender is not None:
            self.sender(self.url, body, self.headers)
            return
        req = urllib.request.Request(self.url, data=body, headers=self.headers, method="POST")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:  # noqa: S310
            resp.read()


@dataclass
class DispatchRecord:
    rule: str
    severity: str
    channel: str
    status: str
    error: str = ""
    event: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)


class AlertDispatcher:
    def __init__(self, channels: Sequence[AlertChannel], dry_run: bool = False):
        self.channels = list(channels)
        self.dry_run = bool(dry_run)

    def dispatch(self, events: Sequence[AlertEvent]) -> List[dict]:
        out: List[dict] = []
        for event in events:
            for channel in self.channels:
                cname = type(channel).__name__
                if self.dry_run:
                    out.append(DispatchRecord(
                        rule=event.rule, severity=event.severity, channel=cname,
                        status="dry_run", event=event.to_dict(),
                    ).to_dict())
                    continue
                try:
                    channel.send(event)
                    out.append(DispatchRecord(
                        rule=event.rule, severity=event.severity, channel=cname,
                        status="sent", event=event.to_dict(),
                    ).to_dict())
                except Exception as exc:
                    out.append(DispatchRecord(
                        rule=event.rule, severity=event.severity, channel=cname,
                        status="failed", error=f"{type(exc).__name__}: {str(exc)[:200]}",
                        event=event.to_dict(),
                    ).to_dict())
        return out


@dataclass
class DeliveryRecord:
    id: str
    rule: str
    severity: str
    channel_index: int
    channel_name: str
    event: Dict[str, Any]
    attempts: int = 0
    max_attempts: int = 3
    status: str = "pending"  # pending | sent | dead_letter
    last_error: str = ""
    created_at: str = ""
    updated_at: str = ""
    next_attempt_at: float = 0.0

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "DeliveryRecord":
        fields = set(cls.__dataclass_fields__)
        return cls(**{k: data[k] for k in fields if k in data})


class DeliveryStore:
    """JSON persistence for durable alert deliveries."""

    def __init__(self, path: str | Path):
        self.path = Path(path)

    def load(self) -> List[DeliveryRecord]:
        if not self.path.exists():
            return []
        try:
            with open(self.path, encoding="utf-8") as f:
                data = json.load(f)
            raw = data.get("deliveries", []) if isinstance(data, dict) else data
            return [DeliveryRecord.from_dict(x) for x in raw]
        except Exception:
            return []

    def save(self, records: Sequence[DeliveryRecord]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(
                {"deliveries": [r.to_dict() for r in records]},
                f, ensure_ascii=False, indent=1, default=str,
            )
        os.replace(tmp, self.path)


class DurableAlertDispatcher:
    """Persistent delivery queue with retries, backoff and a dead-letter state.

    ``dispatch`` enqueues events and attempts each delivery once. Failed
    deliveries remain ``pending`` until ``retry_pending`` is called again
    (for example by a scheduler); once ``max_attempts`` is reached the
    delivery moves to ``dead_letter`` and is retained for inspection.
    """

    def __init__(
        self,
        channels: Sequence[AlertChannel],
        state_path: str | Path,
        *,
        max_attempts: int = 3,
        base_delay: float = 0.0,
        dry_run: bool = False,
        now_fn: Callable[[], float] = time.time,
    ):
        self.channels = list(channels)
        self.store = DeliveryStore(state_path)
        self.max_attempts = max(1, int(max_attempts))
        self.base_delay = max(0.0, float(base_delay))
        self.dry_run = bool(dry_run)
        self.now_fn = now_fn
        self.records: List[DeliveryRecord] = self.store.load()

    def _now_str(self) -> str:
        return time.strftime("%Y-%m-%d %H:%M:%S")

    def dispatch(self, events: Sequence[AlertEvent]) -> List[dict]:
        now = self.now_fn()
        created: List[DeliveryRecord] = []
        for event in events:
            for idx, channel in enumerate(self.channels):
                rec = DeliveryRecord(
                    id=uuid.uuid4().hex[:12],
                    rule=event.rule,
                    severity=event.severity,
                    channel_index=idx,
                    channel_name=type(channel).__name__,
                    event=event.to_dict(),
                    max_attempts=self.max_attempts,
                    created_at=self._now_str(),
                    updated_at=self._now_str(),
                    next_attempt_at=now,
                )
                created.append(rec)
        if self.dry_run:
            out = []
            for rec in created:
                item = rec.to_dict()
                item["status"] = "dry_run"
                out.append(item)
            return out
        self.records.extend(created)
        self.store.save(self.records)
        ids = {r.id for r in created}
        self.retry_pending()
        return [r.to_dict() for r in self.records if r.id in ids]

    def _attempt(self, rec: DeliveryRecord, now: float) -> None:
        if rec.status != "pending":
            return
        if rec.next_attempt_at and rec.next_attempt_at > now:
            return
        rec.attempts += 1
        rec.updated_at = self._now_str()
        try:
            if rec.channel_index < 0 or rec.channel_index >= len(self.channels):
                raise IndexError(f"channel index out of range: {rec.channel_index}")
            event = AlertEvent(**rec.event)
            self.channels[rec.channel_index].send(event)
            rec.status = "sent"
            rec.last_error = ""
            rec.next_attempt_at = 0.0
        except Exception as exc:
            rec.last_error = f"{type(exc).__name__}: {str(exc)[:240]}"
            if rec.attempts >= rec.max_attempts:
                rec.status = "dead_letter"
                rec.next_attempt_at = 0.0
            else:
                delay = self.base_delay * (2 ** (rec.attempts - 1))
                rec.next_attempt_at = now + delay

    def retry_pending(self) -> List[dict]:
        now = self.now_fn()
        if self.dry_run:
            return [
                {**r.to_dict(), "status": "dry_run"}
                for r in self.records
                if r.status == "pending"
                and (not r.next_attempt_at or r.next_attempt_at <= now)
            ]
        changed: List[DeliveryRecord] = []
        for rec in self.records:
            if rec.status != "pending":
                continue
            if rec.next_attempt_at and rec.next_attempt_at > now:
                continue
            self._attempt(rec, now)
            changed.append(rec)
        if changed:
            self.store.save(self.records)
        return [r.to_dict() for r in changed]

    def pending(self) -> List[dict]:
        return [r.to_dict() for r in self.records if r.status == "pending"]

    def dead_letters(self) -> List[dict]:
        return [r.to_dict() for r in self.records if r.status == "dead_letter"]

    def all_records(self) -> List[dict]:
        return [r.to_dict() for r in self.records]
