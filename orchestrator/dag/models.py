from dataclasses import dataclass, field
from typing import Callable


TaskCallable = Callable[[], None]


@dataclass(slots=True)
class TaskDef:
    task_id: str
    dependencies: list[str] = field(default_factory=list)
    fn: TaskCallable | None = None


@dataclass(slots=True)
class DagDef:
    dag_id: str
    tasks: list[TaskDef]
