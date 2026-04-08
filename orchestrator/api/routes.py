from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from orchestrator.queue.sqlite_queue import SQLiteQueue
from orchestrator.scheduler.service import SchedulerService
from orchestrator.state.sqlite_store import SQLiteStateStore

router = APIRouter()


class TriggerRunRequest(BaseModel):
    """Request payload for creating a new DAG run."""

    dag_id: str


@router.get("/health")
def health() -> dict[str, str]:
    """Basic health check endpoint."""
    return {"status": "ok"}


@router.post("/runs")
def trigger_run(payload: TriggerRunRequest) -> dict[str, str]:
    """Create a DAG run from a registered/discoverable DAG ID."""
    dag_id = payload.dag_id
    store = SQLiteStateStore()
    queue = SQLiteQueue()
    service = SchedulerService(store, queue)
    try:
        run_id = service.trigger_run_by_dag_id(dag_id)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"run_id": run_id}


@router.get("/runs")
def list_runs() -> dict[str, list[dict]]:
    """Return all runs ordered by creation time descending."""
    store = SQLiteStateStore()
    store.init_schema()
    with store._conn() as conn:  # noqa: SLF001
        rows = conn.execute(
            "SELECT run_id, dag_id, status, created_at FROM dag_runs ORDER BY created_at DESC"
        ).fetchall()
    return {"runs": [dict(r) for r in rows]}


@router.get("/runs/{run_id}")
def get_run(run_id: str) -> dict:
    """Return one run and its task-level statuses."""
    store = SQLiteStateStore()
    store.init_schema()
    run = store.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"run_id '{run_id}' not found")
    statuses = store.get_task_statuses(run_id)
    return {"run": run, "tasks": statuses}
