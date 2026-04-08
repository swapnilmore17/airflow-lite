from orchestrator.dag.models import DagDef, TaskDef


def extract() -> None:
    return None


def transform() -> None:
    return None


def load() -> None:
    return None


DAGS = {
    "sample": DagDef(
        dag_id="sample",
        tasks=[
            TaskDef(task_id="extract", dependencies=[], fn=extract),
            TaskDef(task_id="transform", dependencies=["extract"], fn=transform),
            TaskDef(task_id="load", dependencies=["transform"], fn=load),
        ],
    )
}
