from orchestrator.dag.models import DagDef, TaskDef
from orchestrator.queue.sqlite_queue import SQLiteQueue
from orchestrator.scheduler.loop import tick_scheduler
from orchestrator.scheduler.service import SchedulerService
from orchestrator.state.sqlite_store import SQLiteStateStore
from orchestrator.worker.consumer import run_worker_loop


def test_worker_completes_single_task(tmp_path, monkeypatch) -> None:
    db = str(tmp_path / "lite.db")
    store = SQLiteStateStore(db_path=db)
    queue = SQLiteQueue(db_path=db)
    service = SchedulerService(store, queue)

    state = {"called": False}

    def fake_run_task_by_ref(**_kwargs) -> None:
        state["called"] = True
        raise SystemExit

    monkeypatch.setattr("orchestrator.worker.consumer.run_task_by_ref", fake_run_task_by_ref)
    dag = DagDef(dag_id="d1", tasks=[TaskDef(task_id="a")])
    store.upsert_dag("d1", str(tmp_path / "d1.py"))
    run_id = service.trigger_run(dag)
    tick_scheduler(dag, run_id, store, queue)

    try:
        run_worker_loop(store, queue, worker_id="worker-test", poll_seconds=0.01)
    except SystemExit:
        pass

    assert state["called"] is True


def test_multiple_workers_lease_distinct_tasks(tmp_path) -> None:
    db = str(tmp_path / "lite.db")
    queue = SQLiteQueue(db_path=db)
    queue.enqueue("r1", "d1", "t1")
    queue.enqueue("r1", "d1", "t2")

    leased_one = queue.lease_one(worker_id="worker-a")
    leased_two = queue.lease_one(worker_id="worker-b")

    assert leased_one is not None
    assert leased_two is not None
    assert leased_one["id"] != leased_two["id"]
    assert leased_one["leased_by"] == "worker-a"
    assert leased_two["leased_by"] == "worker-b"
