"""Dataset and column-level lineage graph."""
from __future__ import annotations

import json
import os
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence


@dataclass
class LineageNode:
    id: str
    name: str
    kind: str = "dataset"  # dataset | transform | artifact | report
    version: str = ""
    schema_id: str = ""
    path: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class LineageEdge:
    source: str
    target: str
    operation: str = ""
    run_id: str = ""
    timestamp: str = ""
    column_map: Dict[str, List[str]] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)


class LineageGraph:
    """Directed lineage graph with dataset- and column-level queries."""

    def __init__(self):
        self.nodes: Dict[str, LineageNode] = {}
        self.edges: List[LineageEdge] = []

    def add_node(
        self,
        node_id: str,
        name: Optional[str] = None,
        kind: str = "dataset",
        version: str = "",
        schema_id: str = "",
        path: str = "",
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> LineageNode:
        node = LineageNode(
            id=str(node_id),
            name=name or str(node_id),
            kind=kind,
            version=version,
            schema_id=schema_id,
            path=path,
            metadata=dict(metadata or {}),
        )
        self.nodes[node.id] = node
        return node

    def add_edge(
        self,
        source: str,
        target: str,
        operation: str = "",
        run_id: str = "",
        column_map: Optional[Mapping[str, Sequence[str]]] = None,
        columns: Optional[Iterable[str]] = None,
    ) -> LineageEdge:
        if source not in self.nodes:
            self.add_node(source)
        if target not in self.nodes:
            self.add_node(target)
        cmap: Dict[str, List[str]] = {}
        if column_map is not None:
            cmap = {str(k): [str(x) for x in v] for k, v in column_map.items()}
        elif columns is not None:
            cmap = {str(c): [str(c)] for c in columns}
        edge = LineageEdge(
            source=source,
            target=target,
            operation=operation,
            run_id=run_id,
            timestamp=time.strftime("%Y-%m-%d %H:%M:%S"),
            column_map=cmap,
        )
        self.edges.append(edge)
        return edge

    def incoming(self, node_id: str) -> List[LineageEdge]:
        return [e for e in self.edges if e.target == node_id]

    def outgoing(self, node_id: str) -> List[LineageEdge]:
        return [e for e in self.edges if e.source == node_id]

    def ancestors(self, node_id: str) -> List[str]:
        seen: set[str] = set()
        stack = [e.source for e in self.incoming(node_id)]
        while stack:
            cur = stack.pop()
            if cur in seen:
                continue
            seen.add(cur)
            stack.extend(e.source for e in self.incoming(cur))
        return sorted(seen)

    def descendants(self, node_id: str) -> List[str]:
        seen: set[str] = set()
        stack = [e.target for e in self.outgoing(node_id)]
        while stack:
            cur = stack.pop()
            if cur in seen:
                continue
            seen.add(cur)
            stack.extend(e.target for e in self.outgoing(cur))
        return sorted(seen)

    def column_lineage(self, node_id: str, column: str, max_depth: int = 30) -> List[tuple[str, str]]:
        """Return upstream (node_id, column) pairs for a target column.

        An edge with explicit ``column_map`` maps target columns to source
        columns. An empty column_map or '*' denotes a full-row dependency.
        """
        results: set[tuple[str, str]] = set()
        frontier = [(node_id, str(column), 0)]
        visited: set[tuple[str, str]] = set()
        while frontier:
            cur, col, depth = frontier.pop()
            if (cur, col) in visited or depth > max_depth:
                continue
            visited.add((cur, col))
            inc = self.incoming(cur)
            if not inc:
                results.add((cur, col))
                continue
            for edge in inc:
                mapped: Optional[List[str]] = None
                if col in edge.column_map:
                    mapped = edge.column_map[col]
                elif "*" in edge.column_map:
                    mapped = edge.column_map["*"]
                elif not edge.column_map:
                    mapped = ["*"]
                else:
                    # Column is not declared as produced by this edge.
                    mapped = []
                for src_col in mapped:
                    frontier.append((edge.source, src_col, depth + 1))
        return sorted(results)

    def to_dict(self) -> dict:
        return {
            "nodes": [n.to_dict() for n in self.nodes.values()],
            "edges": [e.to_dict() for e in self.edges],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "LineageGraph":
        g = cls()
        for raw in data.get("nodes", []):
            item = dict(raw)
            node_id = item.pop("id")
            g.add_node(node_id, **item)
        for raw in data.get("edges", []):
            g.edges.append(LineageEdge(**raw))
        return g

    def to_json(self, path: str | Path) -> str:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.to_dict(), f, ensure_ascii=False, indent=1)
        os.replace(tmp, p)
        return str(p)

    def to_mermaid(self) -> str:
        def safe(s: str) -> str:
            return "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in str(s))

        lines = ["flowchart LR"]
        for node in self.nodes.values():
            label = node.name.replace('"', "'")
            lines.append(f'    {safe(node.id)}["{label}"]')
        for edge in self.edges:
            label = edge.operation.replace('"', "'")
            if edge.column_map:
                col_txt = ", ".join(sorted(edge.column_map.keys())[:6])
                label = (label + ": " + col_txt) if label else col_txt
            lines.append(f'    {safe(edge.source)} -->|"{label}"| {safe(edge.target)}')
        return "\n".join(lines)

    def summary(self) -> dict:
        return {
            "nodes": len(self.nodes),
            "edges": len(self.edges),
            "datasets": sum(1 for n in self.nodes.values() if n.kind == "dataset"),
            "reports": sum(1 for n in self.nodes.values() if n.kind == "report"),
        }
