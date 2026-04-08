from dataclasses import dataclass
from datetime import datetime, timezone


def utc_now() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


@dataclass(slots=True)
class TaskEnqueued:
    run_id: str
    dag_id: str
    task_id: str
    enqueued_at: str


@dataclass(slots=True)
class TaskStarted:
    run_id: str
    dag_id: str
    task_id: str
    started_at: str
    worker_id: str


@dataclass(slots=True)
class TaskSucceeded:
    run_id: str
    dag_id: str
    task_id: str
    finished_at: str


@dataclass(slots=True)
class TaskFailed:
    run_id: str
    dag_id: str
    task_id: str
    finished_at: str
    error: str
