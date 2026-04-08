import time

from orchestrator.dag.loader import load_dag_from_py
from orchestrator.dag.models import DagDef
from orchestrator.queue.base import QueueAdapter
from orchestrator.state.sqlite_store import SQLiteStateStore


def _compute_runnable(dag: DagDef, statuses: dict[str, str]) -> list[str]:
    """Return task IDs that are pending and whose dependencies all succeeded."""
    runnable: list[str] = []
    for task in dag.tasks:
        cur = statuses.get(task.task_id, "pending")
        if cur != "pending":
            continue
        if all(statuses.get(dep) == "succeeded" for dep in task.dependencies):
            runnable.append(task.task_id)
    return runnable


def tick_scheduler(dag: DagDef, run_id: str, store: SQLiteStateStore, queue: QueueAdapter) -> str:
    """Run one scheduling tick for a single DAG run."""
    statuses = store.get_task_statuses(run_id)
    if any(v == "failed" for v in statuses.values()):
        store.mark_run_status(run_id, "failed")
        return "failed"

    runnable = _compute_runnable(dag, statuses)
    for task_id in runnable:
        store.mark_task_status(run_id, task_id, "queued")
        queue.enqueue(run_id, dag.dag_id, task_id)

    statuses = store.get_task_statuses(run_id)
    if statuses and all(v == "succeeded" for v in statuses.values()):
        store.mark_run_status(run_id, "succeeded")
        return "succeeded"
    return "running"


def run_scheduler_loop(
    store: SQLiteStateStore,
    queue: QueueAdapter,
    owner: str = "scheduler-1",
    poll_seconds: float = 1.0,
) -> None:
    """Continuously schedule all active runs while holding the scheduler lease."""
    dag_cache: dict[str, DagDef] = {}
    while True:
        if not store.try_acquire_scheduler_lease(owner):
            time.sleep(poll_seconds)
            continue

        active_runs = store.list_active_runs()
        for run in active_runs:
            run_id = str(run["run_id"])
            dag_id = str(run["dag_id"])
            dag_file = store.get_dag_file(dag_id)
            if dag_file is None:
                store.mark_run_status(run_id, "failed")
                continue
            cache_key = f"{dag_file}:{dag_id}"
            dag = dag_cache.get(cache_key)
            if dag is None:
                dag = load_dag_from_py(dag_file, dag_id)
                dag_cache[cache_key] = dag
            tick_scheduler(dag, run_id, store, queue)
        time.sleep(poll_seconds)
