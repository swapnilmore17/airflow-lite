from collections import defaultdict, deque

from orchestrator.dag.models import DagDef


class DagValidationError(ValueError):
    """Raised when a DAG structure violates validation rules."""

    pass


def validate_dag(dag: DagDef) -> None:
    """Validate uniqueness, dependency integrity, and acyclic topology."""
    ids = [t.task_id for t in dag.tasks]
    if len(ids) != len(set(ids)):
        raise DagValidationError("Duplicate task_id found")

    task_set = set(ids)
    for task in dag.tasks:
        for dep in task.dependencies:
            if dep not in task_set:
                raise DagValidationError(f"Unknown dependency '{dep}' in task '{task.task_id}'")

    _ = topological_sort(dag)


def topological_sort(dag: DagDef) -> list[str]:
    """Return a topological task order or raise if cycle is present."""
    indegree: dict[str, int] = {t.task_id: 0 for t in dag.tasks}
    graph: dict[str, list[str]] = defaultdict(list)

    for task in dag.tasks:
        for dep in task.dependencies:
            graph[dep].append(task.task_id)
            indegree[task.task_id] += 1

    queue = deque([t for t, deg in indegree.items() if deg == 0])
    order: list[str] = []

    while queue:
        node = queue.popleft()
        order.append(node)
        for nxt in graph[node]:
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                queue.append(nxt)

    if len(order) != len(dag.tasks):
        raise DagValidationError("Cycle detected in DAG")
    return order
