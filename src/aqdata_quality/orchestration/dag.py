"""Lightweight dependency-aware pipeline DAG."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Sequence, Tuple


@dataclass
class Task:
    name: str
    fn: Callable[[], Any]
    depends_on: Tuple[str, ...] = ()
    requires_approval: bool = False
    max_retries: int = 0
    retry_delay: float = 0.0
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        self.depends_on = tuple(self.depends_on)
        if self.max_retries < 0:
            raise ValueError("max_retries must be >= 0")


class PipelineDAG:
    """Validated acyclic graph of named tasks."""

    def __init__(self, tasks: Iterable[Task]):
        self.tasks: Dict[str, Task] = {}
        for task in tasks:
            if task.name in self.tasks:
                raise ValueError(f"duplicate task name: {task.name!r}")
            self.tasks[task.name] = task
        for task in self.tasks.values():
            for dep in task.depends_on:
                if dep not in self.tasks:
                    raise ValueError(f"task {task.name!r} depends on unknown task {dep!r}")
        # Raises on cycles.
        self.topological_order()

    def topological_order(self) -> List[str]:
        state: Dict[str, int] = {}
        order: List[str] = []

        def visit(name: str, stack: Sequence[str]) -> None:
            if state.get(name) == 2:
                return
            if state.get(name) == 1:
                cycle = " -> ".join(list(stack) + [name])
                raise ValueError(f"cycle detected in pipeline DAG: {cycle}")
            state[name] = 1
            for dep in self.tasks[name].depends_on:
                visit(dep, list(stack) + [name])
            state[name] = 2
            order.append(name)

        for name in self.tasks:
            visit(name, [])
        return order

    def ready_after(self, completed: Iterable[str]) -> List[str]:
        done = set(completed)
        return [
            name for name in self.topological_order()
            if name not in done
            and all(dep in done for dep in self.tasks[name].depends_on)
        ]

    def roots(self) -> List[str]:
        return [name for name in self.topological_order() if not self.tasks[name].depends_on]

    def leaves(self) -> List[str]:
        has_child = {dep for t in self.tasks.values() for dep in t.depends_on}
        return [name for name in self.topological_order() if name not in has_child]

    def summary(self) -> dict:
        return {
            "tasks": len(self.tasks),
            "order": self.topological_order(),
            "roots": self.roots(),
            "leaves": self.leaves(),
            "approval_required": [
                name for name, t in self.tasks.items() if t.requires_approval
            ],
        }
