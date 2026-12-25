"""Historical quality dashboard rendered from a HistoryStore JSONL."""
from __future__ import annotations

from pathlib import Path
from typing import Optional

from .history import HistoryStore, sparkline_svg
from .html import write_html_report


def write_dashboard(
    history_path: str | Path,
    out_path: str | Path,
    title: str = "aqdata-quality dashboard",
    subtitle: Optional[str] = None,
    interactive: bool = True,
) -> str:
    """Render a self-contained dashboard from JSONL run history.

    When ``interactive`` is true the history table includes dependency-free
    client-side filtering by free text and status.
    """
    store = HistoryStore(history_path)
    records = store.load()
    sections = []
    if not records:
        sections.append({
            "title": "Run history",
            "status": "warn",
            "summary": f"No history records found in {history_path}",
        })
        return write_html_report(
            out_path, title, sections,
            subtitle=subtitle or "Historical quality and cleaning metrics",
        )

    latest = records[-1]
    latest_metrics = {
        "status": latest.get("status", "-"),
        "fatal": latest.get("fatal", "-"),
        "warnings": latest.get("warnings", "-"),
        "NA before %": latest.get("cleaning_na_before_pct", "-"),
        "NA after %": latest.get("cleaning_na_after_pct", "-"),
        "freshness stale": latest.get("freshness_stale", "-"),
        "runs": len(records),
    }
    na_values = [r.get("cleaning_na_after_pct") for r in records]
    before_values = [r.get("cleaning_na_before_pct") for r in records]
    issue_values = [
        (float(r.get("fatal", 0) or 0) + float(r.get("warnings", 0) or 0))
        for r in records
    ]
    labels = [r.get("run_id", "") for r in records]
    rows = [
        [
            r.get("run_id", ""),
            r.get("timestamp", ""),
            r.get("status", ""),
            r.get("fatal", ""),
            r.get("warnings", ""),
            r.get("cleaning_na_before_pct", ""),
            r.get("cleaning_na_after_pct", ""),
            r.get("freshness_stale", ""),
        ]
        for r in records
    ]
    controls_html = ""
    raw_html = ""
    table_class = ""
    if interactive:
        statuses = sorted({str(r.get("status", "")) for r in records if r.get("status", "")})
        options = "".join(
            f"<option value='{s}'>{s}</option>" for s in statuses
        )
        controls_html = (
            "<div style='display:flex;gap:10px;flex-wrap:wrap;margin:12px 0'>"
            "<input id='historySearch' placeholder='Filter run_id or any value...' "
            "oninput='filterHistory()' "
            "style='padding:7px 9px;border:1px solid #d0d5dd;border-radius:7px;min-width:230px'>"
            "<select id='historyStatus' onchange='filterHistory()' "
            "style='padding:7px 9px;border:1px solid #d0d5dd;border-radius:7px'>"
            "<option value=''>All statuses</option>"
            f"{options}</select>"
            "<span id='historyCount' style='align-self:center;color:#667085;font-size:13px'></span>"
            "</div>"
        )
        raw_html = (
            "<script>"
            "function filterHistory(){"
            "var q=(document.getElementById('historySearch').value||'').toLowerCase();"
            "var s=document.getElementById('historyStatus').value;"
            "var shown=0,total=0;"
            "document.querySelectorAll('table.history-table tbody tr').forEach(function(tr){"
            "total++;var cells=tr.querySelectorAll('td');"
            "var status=cells.length>2?(cells[2].innerText||'').trim():'';"
            "var okQ=!q||(tr.innerText||'').toLowerCase().indexOf(q)>=0;"
            "var okS=!s||status===s;"
            "tr.style.display=(okQ&&okS)?'':'none';if(okQ&&okS)shown++;"
            "});"
            "var c=document.getElementById('historyCount');"
            "if(c)c.innerText=shown+' / '+total+' runs';"
            "}"
            "document.addEventListener('DOMContentLoaded',filterHistory);"
            "</script>"
        )
        table_class = "history-table"

    sections = [
        {
            "title": "Latest run",
            "status": latest.get("status", "ok"),
            "metrics": latest_metrics,
        },
        {
            "title": "Cleaning NA% trend",
            "status": "ok",
            "summary": "Before vs after semantic cleaning (lower is better).",
            "chart_svg": (
                sparkline_svg(before_values, labels, color="#98a2b3", title="NA% before")
                + sparkline_svg(na_values, labels, color="#2563eb", title="NA% after")
            ),
        },
        {
            "title": "Issue count trend",
            "status": "ok",
            "summary": "fatal + warning issues per run.",
            "chart_svg": sparkline_svg(issue_values, labels, color="#b42318", title="fatal + warning"),
        },
        {
            "title": "Run history",
            "status": "ok",
            "summary": "Client-side filterable history table (no external dependencies)."
            if interactive else "Run history table.",
            "controls_html": controls_html,
            "table_class": table_class,
            "raw_html": raw_html,
            "columns": ["run_id", "timestamp", "status", "fatal", "warnings",
                        "NA before %", "NA after %", "freshness stale"],
            "rows": rows,
        },
    ]
    return write_html_report(
        out_path, title, sections,
        subtitle=subtitle or "Historical quality and cleaning metrics",
    )
