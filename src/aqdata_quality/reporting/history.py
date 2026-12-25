"""Run-history store and dependency-free SVG sparklines."""
from __future__ import annotations

import html
import json
import math
import time
from pathlib import Path
from typing import Any, Iterable, Optional


class HistoryStore:
    """Append-only JSONL history for quality / cleaning metrics."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, record: dict[str, Any]) -> dict:
        rec = dict(record)
        rec.setdefault("timestamp", time.strftime("%Y-%m-%d %H:%M:%S"))
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        return rec

    def load(self, limit: Optional[int] = None) -> list[dict]:
        if not self.path.exists():
            return []
        rows = []
        with open(self.path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        if limit is not None:
            rows = rows[-int(limit):]
        return rows


def sparkline_svg(
    values: Iterable[float | None],
    labels: Optional[Iterable[str]] = None,
    *,
    width: int = 420,
    height: int = 96,
    color: str = "#2563eb",
    title: str = "",
) -> str:
    """Render a compact inline SVG line chart (no JS, no external assets)."""
    vals: list[float] = []
    for value in values:
        try:
            x = float(value)
        except (TypeError, ValueError):
            x = math.nan
        vals.append(x if math.isfinite(x) else math.nan)
    finite = [v for v in vals if math.isfinite(v)]
    if not finite:
        return ""
    label_list = list(labels) if labels is not None else [str(i + 1) for i in range(len(vals))]
    pad_x, pad_y = 28, 18
    plot_w, plot_h = width - 2 * pad_x, height - 2 * pad_y
    lo, hi = min(finite), max(finite)
    if hi == lo:
        hi = lo + 1.0
    points = []
    circles = []
    for i, v in enumerate(vals):
        if not math.isfinite(v):
            continue
        x = pad_x + (plot_w * i / max(1, len(vals) - 1))
        y = pad_y + plot_h * (1 - (v - lo) / (hi - lo))
        points.append((x, y, v))
    poly = " ".join(f"{x:.1f},{y:.1f}" for x, y, _ in points)
    for (x, y, v), label in zip(points, label_list):
        circles.append(
            f"<circle cx='{x:.1f}' cy='{y:.1f}' r='3' fill='{color}'>"
            f"<title>{html.escape(str(label))}: {v:.4g}</title></circle>"
        )
    title_esc = html.escape(title)
    return (
        f"<div style='margin:10px 0'><svg width='{width}' height='{height}' "
        f"viewBox='0 0 {width} {height}' role='img' "
        f"aria-label='{title_esc}' style='max-width:100%;height:auto'>"
        f"<line x1='{pad_x}' y1='{pad_y + plot_h}' x2='{pad_x + plot_w}' "
        f"y2='{pad_y + plot_h}' stroke='#e5e9f0'/>"
        f"<polyline fill='none' stroke='{color}' stroke-width='2' points='{poly}'/>"
        + "".join(circles)
        + f"<text x='{pad_x}' y='12' font-size='11' fill='#667085'>"
        f"{title_esc} (min {lo:.4g}, max {hi:.4g})</text>"
        "</svg></div>"
    )
