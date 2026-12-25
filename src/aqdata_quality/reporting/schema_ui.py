"""Self-contained interactive schema registry HTML UI."""
from __future__ import annotations

import html
import json
from pathlib import Path
from typing import List

from ..contracts.contract import ContractRegistry, DatasetContract


def _read_registry(path: str | Path) -> dict:
    p = Path(path)
    if not p.exists():
        return {"contracts": {}}
    try:
        with open(p, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {"contracts": {}}
    except Exception:
        return {"contracts": {}}


def write_schema_ui(
    registry_path: str | Path,
    out_path: str | Path,
    title: str = "aqdata-quality schema registry",
) -> str:
    """Render a filterable standalone HTML schema registry from contracts.json.

    Includes dataset/column ownership annotations and a column-level diff
    against the previous registered version.
    """
    data = _read_registry(registry_path)
    registry = ContractRegistry(registry_path)
    rows_html: List[str] = []
    datasets = set()
    owners = set()
    for dataset, versions in sorted((data.get("contracts") or {}).items()):
        datasets.add(dataset)
        for version, spec in sorted(versions.items()):
            contract = DatasetContract.from_dict(spec)
            owner = contract.owner or ""
            if owner:
                owners.add(owner)
            cols = "".join(
                f"<li><code>{html.escape(c.name)}</code> "
                f"<span class='muted'>{html.escape(c.dtype)}</span>"
                f"{'' if c.nullable else ' <span class=req>not-null</span>'} "
                f"<span class='role'>{html.escape(c.role)}</span>"
                f"{f' <span class=owner-label>{html.escape(c.owner)}</span>' if c.owner else ''}"
                f"</li>"
                for c in contract.columns
            )
            compat_html = "-"
            prior_versions = sorted(v for v in versions if v < version)
            if prior_versions:
                try:
                    old = registry.get(dataset, prior_versions[-1])
                    compat = registry.check_compatibility(old, contract)
                    diff_bits = []
                    if compat["added_columns"]:
                        diff_bits.append(
                            "<span class='diff-add'>+ " + html.escape(", ".join(compat["added_columns"])) + "</span>"
                        )
                    if compat["removed_columns"]:
                        diff_bits.append(
                            "<span class='diff-remove'>- " + html.escape(", ".join(compat["removed_columns"])) + "</span>"
                        )
                    for change in compat["dtype_changes"]:
                        diff_bits.append(
                            "<span class='diff-type'>~ "
                            + html.escape(f"{change['column']}: {change['old']} -> {change['new']}")
                            + "</span>"
                        )
                    if compat["breaking"]:
                        compat_html = "<span class='bad'>breaking</span><br>" + "<br>".join(diff_bits)
                    else:
                        compat_html = "<span class='ok'>compatible</span>"
                        if diff_bits:
                            compat_html += "<br>" + "<br>".join(diff_bits)
                except Exception:
                    compat_html = "-"
            rows_html.append(f"""
<tr class="contract-row" data-dataset="{html.escape(dataset)}"
    data-version="{html.escape(version)}" data-owner="{html.escape(owner)}">
  <td><strong>{html.escape(dataset)}</strong></td>
  <td>{html.escape(version)}</td>
  <td>{html.escape(owner) or '-'}</td>
  <td><code>{html.escape(contract.schema_id)}</code><br>
      <span class="muted">{html.escape(contract.contract_hash())}</span></td>
  <td><details><summary>{len(contract.columns)} columns</summary><ul>{cols}</ul></details></td>
  <td>{html.escape(', '.join(contract.keys) or '-')}</td>
  <td>{html.escape(spec.get('registered_at', '-'))}</td>
  <td>{compat_html}</td>
</tr>""")
    if not rows_html:
        rows_html.append("<tr><td colspan='8'>No contracts registered.</td></tr>")
    dataset_options = "".join(
        f"<option value='{html.escape(d)}'>{html.escape(d)}</option>" for d in sorted(datasets)
    )
    owner_options = "".join(
        f"<option value='{html.escape(o)}'>{html.escape(o)}</option>" for o in sorted(owners)
    )
    doc = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>{html.escape(title)}</title>
<style>
body {{ font-family: system-ui, -apple-system, Segoe UI, sans-serif; margin: 24px; color: #1f2937; }}
h1 {{ margin: 0 0 4px 0; font-size: 22px; }}
.muted {{ color: #6b7280; font-size: 12px; }}
.controls {{ display: flex; gap: 10px; margin: 16px 0; flex-wrap: wrap; }}
input, select {{ padding: 7px 9px; border: 1px solid #d1d5db; border-radius: 6px; font-size: 13px; }}
table {{ border-collapse: collapse; width: 100%; font-size: 13px; }}
th, td {{ border-bottom: 1px solid #e5e7eb; padding: 10px 8px; text-align: left; vertical-align: top; }}
th {{ background: #f9fafb; position: sticky; top: 0; }}
code {{ background: #f3f4f6; padding: 1px 5px; border-radius: 4px; }}
.role {{ color: #2563eb; font-size: 11px; }}
.owner-label {{ color: #7c3aed; font-size: 11px; }}
.req {{ color: #b42318; font-size: 11px; }}
.ok {{ color: #067647; font-weight: 600; }}
.bad {{ color: #b42318; font-weight: 600; }}
.diff-add {{ color: #067647; font-size: 12px; }}
.diff-remove {{ color: #b42318; font-size: 12px; }}
.diff-type {{ color: #b45309; font-size: 12px; }}
ul {{ margin: 6px 0; padding-left: 18px; }}
details summary {{ cursor: pointer; color: #2563eb; }}
</style>
</head>
<body>
<h1>{html.escape(title)}</h1>
<div class="muted">Generated from {html.escape(str(registry_path))} &middot; {len(rows_html)} contract versions</div>
<div class="controls">
  <input id="schemaSearch" placeholder="Search dataset, owner or column..." oninput="filterRows()">
  <select id="datasetFilter" onchange="filterRows()">
    <option value="">All datasets</option>
    {dataset_options}
  </select>
  <select id="ownerFilter" onchange="filterRows()">
    <option value="">All owners</option>
    {owner_options}
  </select>
</div>
<table id="schemaTable">
<thead><tr>
  <th>dataset</th><th>version</th><th>owner</th><th>schema / hash</th>
  <th>columns</th><th>keys</th><th>registered</th><th>compatibility / diff</th>
</tr></thead>
<tbody>
{''.join(rows_html)}
</tbody>
</table>
<script>
function filterRows() {{
  const q = (document.getElementById('schemaSearch').value || '').toLowerCase();
  const ds = document.getElementById('datasetFilter').value;
  const ow = document.getElementById('ownerFilter').value;
  document.querySelectorAll('#schemaTable tbody tr.contract-row').forEach(function(tr) {{
    const text = tr.innerText.toLowerCase();
    const okQ = !q || text.indexOf(q) >= 0;
    const okDs = !ds || tr.getAttribute('data-dataset') === ds;
    const okOw = !ow || tr.getAttribute('data-owner') === ow;
    tr.style.display = (okQ && okDs && okOw) ? '' : 'none';
  }});
}}
</script>
</body>
</html>
"""
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(out.suffix + ".tmp")
    tmp.write_text(doc, encoding="utf-8")
    tmp.replace(out)
    return str(out)
