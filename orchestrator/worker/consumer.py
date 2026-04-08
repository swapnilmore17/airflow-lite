import time

from orchestrator.dag.models import DagDef
from orchestrator.queue.base import QueueAdapter
from orchestrator.state.sqlite_store import SQLiteStateStore
from orchestrator.worker.runner import run_task_by_ref


def run_worker_loop(
    store: SQLiteStateStore,
    queue: QueueAdapter,
    worker_id: str,
    poll_seconds: float = 1.0,
) -> None:
    """Continuously lease, execute, and acknowledge queued tasks for a worker."""
    dag_cache: dict[str, DagDef] = {}
    while True:
        item = queue.lease_one(worker_id=worker_id)
        if item is None:
            time.sleep(poll_seconds)
            continue

        queue_id = int(item["id"])
        run_id = str(item["run_id"])
        dag_id = str(item["dag_id"])
        task_id = str(item["task_id"])
        dag_file = store.get_dag_file(dag_id)
        if dag_file is None:
            store.mark_task_status(run_id, task_id, "failed", error=f"No dag_file registered for dag_id={dag_id}")
            queue.ack(queue_id)
            continue
        store.mark_task_status(run_id, task_id, "running")
        try:
            run_task_by_ref(dag_file=dag_file, dag_id=dag_id, task_id=task_id, dag_cache=dag_cache)
            store.mark_task_status(run_id, task_id, "succeeded")
        except Exception as exc:  # noqa: BLE001
            store.mark_task_status(run_id, task_id, "failed", error=str(exc))
        finally:
            queue.ack(queue_id)
