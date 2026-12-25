# Dataset and Column-Level Lineage

`LineageGraph` records how datasets, transforms and reports depend on each other, including column mappings.

```python
from aqdata_quality.lineage import LineageGraph

g = LineageGraph()
g.add_node("raw", "panel_raw", "dataset")
g.add_node("clean", "panel_cleaned", "dataset")
g.add_edge(
    "raw", "clean", "clean_panel",
    run_id="run-001",
    column_map={"pe_ttm": ["pe_ttm"], "_na_pe_ttm": ["pe_ttm"]},
)
```

## Queries

```text
ancestors("clean")                 -> upstream nodes
descendants("raw")                 -> downstream nodes
column_lineage("clean", "_na_pe_ttm") -> [("raw", "pe_ttm")]
```

Column mapping semantics:

- `target_col -> [source_col, ...]` declares an explicit mapping;
- a `*` key means full-row / wildcard dependency;
- a missing key on an edge means the edge does not produce that column.

## Persistence

```python
g.to_json("lineage.json")
mermaid = g.to_mermaid()  # dependency graph for docs / notebook
```

## Demo

The synthetic demo builds a six-node lineage graph:

```text
panel_raw + financial_revisions + observations
  -> panel_cleaned
  -> bitemporal_joined
  -> demo_report
```

The graph is persisted to `lineage.json` and `lineage.mmd` and included in the manifest artifacts.
