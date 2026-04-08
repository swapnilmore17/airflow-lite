from orchestrator.dag.models import DagDef, TaskDef
from orchestrator.queue.sqlite_queue import SQLiteQueue
from orchestrator.scheduler.loop import tick_scheduler
from orchestrator.scheduler.service import SchedulerService
from orchestrator.state.sqlite_store import SQLiteStateStore


def test_tick_enqueues_root_task(tmp_path) -> None:
    db = str(tmp_path / "lite.db")
    store = SQLiteStateStore(db_path=db)
    queue = SQLiteQueue(db_path=db)
    service = SchedulerService(store, queue)
    dag = DagDef(dag_id="d1", tasks=[TaskDef(task_id="a"), TaskDef(task_id="b", dependencies=["a"])])
    run_id = service.trigger_run(dag)

    status = tick_scheduler(dag, run_id, store, queue)
    assert status == "running"
    assert store.get_task_statuses(run_id)["a"] == "queued"
    assert store.get_task_statuses(run_id)["b"] == "pending"
