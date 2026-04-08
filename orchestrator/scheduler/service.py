import uuid

from orchestrator.dag.loader import load_dags_from_directory
from orchestrator.dag.models import DagDef
from orchestrator.dag.validator import validate_dag
from orchestrator.queue.base import QueueAdapter
from orchestrator.state.sqlite_store import SQLiteStateStore


class SchedulerService:
    """Service layer for DAG registration and run creation."""

    def __init__(self, store: SQLiteStateStore, queue: QueueAdapter):
        """Initialize scheduler service with state and queue adapters."""
        self.store = store
        self.queue = queue
        self.store.init_schema()

    def trigger_run(self, dag: DagDef) -> str:
        """Validate a DAG and create a new run with pending task rows."""
        validate_dag(dag)
        run_id = str(uuid.uuid4())
        self.store.create_run(run_id, dag.dag_id)
        self.store.register_tasks(run_id, [t.task_id for t in dag.tasks])
        return run_id

    def refresh_dag_registry(self, dags_dir: str = "dags") -> dict[str, tuple[str, DagDef]]:
        """Scan DAG files and upsert dag_id -> file mappings in the registry."""
        discovered = load_dags_from_directory(dags_dir)
        for dag_id, (dag_file, _dag) in discovered.items():
            self.store.upsert_dag(dag_id, dag_file)
        return discovered

    def trigger_run_by_dag_id(self, dag_id: str, dags_dir: str = "dags") -> str:
        """Resolve a DAG by ID from disk/registry and create a run."""
        discovered = self.refresh_dag_registry(dags_dir=dags_dir)
        if dag_id not in discovered:
            raise KeyError(f"DAG '{dag_id}' was not found under '{dags_dir}'")
        _dag_file, dag = discovered[dag_id]
        return self.trigger_run(dag)
