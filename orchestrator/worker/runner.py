from orchestrator.dag.loader import load_dag_from_py
from orchestrator.dag.models import DagDef


def run_task(dag: DagDef, task_id: str) -> None:
    """Execute a task callable from a loaded DAG definition."""
    task = next(t for t in dag.tasks if t.task_id == task_id)
    if task.fn is None:
        return
    task.fn()


def run_task_by_ref(dag_file: str, dag_id: str, task_id: str, dag_cache: dict[str, DagDef] | None = None) -> None:
    """Resolve DAG by file/id (with optional cache) and execute one task."""
    cache = dag_cache if dag_cache is not None else {}
    cache_key = f"{dag_file}:{dag_id}"
    dag = cache.get(cache_key)
    if dag is None:
        dag = load_dag_from_py(dag_file, dag_id)
        cache[cache_key] = dag
    run_task(dag, task_id)
