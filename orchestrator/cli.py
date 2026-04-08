import argparse
import multiprocessing as mp
import time
import uuid

from orchestrator.dag.loader import load_dag_from_py
from orchestrator.dag.validator import validate_dag
from orchestrator.queue.sqlite_queue import SQLiteQueue
from orchestrator.scheduler.loop import run_scheduler_loop
from orchestrator.scheduler.service import SchedulerService
from orchestrator.state.sqlite_store import SQLiteStateStore
from orchestrator.worker.consumer import run_worker_loop


def _worker_process_main(worker_id: str, db_path: str, poll_seconds: float = 1.0) -> None:
    """Run one worker loop in a child process (must be top-level for multiprocessing spawn)."""
    store = SQLiteStateStore(db_path=db_path)
    queue = SQLiteQueue(db_path=db_path)
    run_worker_loop(store, queue, worker_id=worker_id, poll_seconds=poll_seconds)


def build_parser() -> argparse.ArgumentParser:
    """Build and return the CLI argument parser."""
    parser = argparse.ArgumentParser(prog="airflow-lite")
    sub = parser.add_subparsers(dest="command", required=True)

    p_validate = sub.add_parser("validate")
    p_validate.add_argument("dag_file")
    p_validate.add_argument("--dag-id", required=True)

    p_trigger = sub.add_parser("trigger")
    p_trigger.add_argument("--dag-id", required=True)
    p_trigger.add_argument("--dags-dir", default="dags")

    sub.add_parser("scheduler")

    p_worker = sub.add_parser("worker")
    p_worker.add_argument("--worker-id", default=None, help="ID for a single worker, or prefix when --workers > 1")
    p_worker.add_argument(
        "--workers",
        type=int,
        default=1,
        metavar="N",
        help="Number of parallel worker processes (default: 1)",
    )

    sub.add_parser("status")
    return parser


def main() -> None:
    """CLI entrypoint for validation, triggering, scheduling, and worker commands."""
    args = build_parser().parse_args()
    store = SQLiteStateStore()
    queue = SQLiteQueue()
    service = SchedulerService(store, queue)

    if args.command == "validate":
        dag = load_dag_from_py(args.dag_file, args.dag_id)
        validate_dag(dag)
        print("DAG valid")
        return

    if args.command == "trigger":
        run_id = service.trigger_run_by_dag_id(args.dag_id, dags_dir=args.dags_dir)
        print(run_id)
        return

    if args.command == "scheduler":
        run_scheduler_loop(store, queue)
        return

    if args.command == "worker":
        if args.workers < 1:
            raise SystemExit("--workers must be >= 1")
        db_path = store.db_path
        if args.workers == 1:
            worker_id = args.worker_id or f"worker-{uuid.uuid4().hex[:8]}"
            run_worker_loop(store, queue, worker_id=worker_id)
            return
        base = args.worker_id or "worker"
        processes: list[mp.Process] = []
        for i in range(1, args.workers + 1):
            wid = f"{base}-{i}"
            proc = mp.Process(target=_worker_process_main, args=(wid, db_path), kwargs={"poll_seconds": 1.0})
            proc.start()
            processes.append(proc)
        try:
            for proc in processes:
                proc.join()
        except KeyboardInterrupt:
            for proc in processes:
                proc.terminate()
                proc.join(timeout=5)
        return

    if args.command == "status":
        with store._conn() as conn:  # internal but practical for MVP CLI status command
            runs = conn.execute("SELECT run_id, dag_id, status FROM dag_runs ORDER BY created_at DESC").fetchall()
        for r in runs:
            print(f"run_id={r['run_id']} dag_id={r['dag_id']} status={r['status']}")
        if not runs:
            print("No runs found")
        time.sleep(0)


if __name__ == "__main__":
    main()
