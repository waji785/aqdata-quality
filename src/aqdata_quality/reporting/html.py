"""Dependency-free HTML report rendering."""
from __future__ import annotations

import html
import json
import time
from pathlib import Path
from typing import Any, Iterable


def _esc(value: Any) -> str:
    if value is None:
        return ""
    return html.escape(str(value))


def _status_class(status: str) -> str:
    s = str(status).lower()
    if s in ("ok", "pass", "present"):
        return "ok"
    if s in ("fatal", "fail", "error", "missing", "stale"):
        return "bad"
    return "warn"


def write_html_report(
    path: str | Path,
    title: str,
    sections: Iterable[dict],
    subtitle: str = "",
) -> str:
    """Write a self-contained HTML report.

    A section is a dict with optional keys:
      title, status, summary, columns, rows, notes, metrics, chart_svg,
      controls_html, raw_html, table_class
    """
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    parts = [
        "<!doctype html>",
        "<html lang='en'><head><meta charset='utf-8'>",
        f"<title>{_esc(title)}</title>",
        "<meta name='viewport' content='width=device-width, initial-scale=1'>",
        "<style>",
        ":root{--bg:#f5f7fb;--card:#fff;--ink:#172033;--muted:#667085;--line:#e5e9f0;"
        "--ok:#13795b;--warn:#b45309;--bad:#b42318;}",
        "*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);"
        "font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;"
        "line-height:1.45;padding:28px}main{max-width:1180px;margin:0 auto}"
        "header{background:linear-gradient(135deg,#101828,#1d2939);color:#fff;"
        "padding:28px 30px;border-radius:16px;margin-bottom:22px}"
        "h1{margin:0 0 8px;font-size:26px}h2{font-size:18px;margin:0 0 10px}"
        "p{margin:6px 0;color:var(--muted)}header p{color:#d0d5dd}"
        ".grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin:16px 0}"
        ".metric{background:#fff;border:1px solid var(--line);border-radius:12px;padding:14px}"
        ".metric b{display:block;font-size:22px;margin-top:3px}"
        ".section{background:var(--card);border:1px solid var(--line);border-radius:14px;"
        "padding:18px 20px;margin-bottom:16px;overflow-x:auto}"
        "table{border-collapse:collapse;width:100%;font-size:13px}"
        "th{text-align:left;color:#475467;font-weight:600;background:#f9fafb}"
        "th,td{padding:8px 10px;border-bottom:1px solid var(--line);vertical-align:top}"
        "tr:last-child td{border-bottom:0}"
        "code{background:#f2f4f7;padding:1px 5px;border-radius:4px;font-size:12px}"
        ".badge{display:inline-block;padding:2px 8px;border-radius:999px;font-size:12px;font-weight:600}"
        ".badge.ok{background:#e8f7f0;color:var(--ok)}.badge.warn{background:#fff5e6;color:var(--warn)}"
        ".badge.bad{background:#ffe9e7;color:var(--bad)}"
        "pre{white-space:pre-wrap;background:#101828;color:#e4e7ec;padding:14px;border-radius:9px;"
        "font-size:12px;overflow:auto}"
        ".notes{font-size:13px;color:#475467;margin-top:10px}",
        "</style></head><body><main>",
        f"<header><h1>{_esc(title)}</h1>",
        f"<p>{_esc(subtitle)}</p>",
        f"<p>Generated: {_esc(time.strftime('%Y-%m-%d %H:%M:%S'))}</p></header>",
    ]
    for section in sections:
        status = section.get("status", "")
        badge = (
            f"<span class='badge {_status_class(status)}'>{_esc(status)}</span>"
            if status else ""
        )
        parts.append("<section class='section'>")
        parts.append(f"<h2>{_esc(section.get('title', ''))} {badge}</h2>")
        if section.get("summary"):
            parts.append(f"<p>{_esc(section['summary'])}</p>")
        if section.get("chart_svg"):
            parts.append(str(section["chart_svg"]))
        if section.get("controls_html"):
            parts.append(str(section["controls_html"]))
        columns = section.get("columns") or []
        rows = section.get("rows") or []
        if columns:
            table_class = _esc(section.get("table_class", ""))
            cls = f" class='{table_class}'" if table_class else ""
            parts.append(f"<table{cls}><thead><tr>")
            parts.extend(f"<th>{_esc(c)}</th>" for c in columns)
            parts.append("</tr></thead><tbody>")
            for row in rows:
                parts.append("<tr>")
                for cell in row:
                    text = _esc(cell)
                    if str(cell).lower() in ("ok", "passed", "present"):
                        text = f"<span class='badge ok'>{text}</span>"
                    elif str(cell).lower() in ("fatal", "error", "missing", "stale", "fail"):
                        text = f"<span class='badge bad'>{text}</span>"
                    elif str(cell).lower() == "warn":
                        text = f"<span class='badge warn'>{text}</span>"
                    parts.append(f"<td>{text}</td>")
                parts.append("</tr>")
            parts.append("</tbody></table>")
        if section.get("raw_html"):
            parts.append(str(section["raw_html"]))
        if section.get("notes"):
            parts.append("<div class='notes'><pre>")
            notes = section["notes"]
            if isinstance(notes, (dict, list)):
                notes = json.dumps(notes, ensure_ascii=False, indent=2)
            parts.append(_esc(notes))
            parts.append("</pre></div>")
        if section.get("metrics"):
            parts.append("<div class='grid'>")
            for k, v in section["metrics"].items():
                parts.append(
                    f"<div class='metric'>{_esc(k)}<b>{_esc(v)}</b></div>"
                )
            parts.append("</div>")
        parts.append("</section>")
    parts.append("</main></body></html>")
    out.write_text("\n".join(parts), encoding="utf-8")
    return str(out)
