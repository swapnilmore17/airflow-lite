import pytest

from orchestrator.dag.models import DagDef, TaskDef
from orchestrator.dag.validator import DagValidationError, topological_sort, validate_dag


def test_validate_simple_dag() -> None:
    dag = DagDef(
        dag_id="d1",
        tasks=[
            TaskDef(task_id="a"),
            TaskDef(task_id="b", dependencies=["a"]),
        ],
    )
    validate_dag(dag)
    assert topological_sort(dag) == ["a", "b"]


def test_validate_cycle_fails() -> None:
    dag = DagDef(
        dag_id="d2",
        tasks=[
            TaskDef(task_id="a", dependencies=["b"]),
            TaskDef(task_id="b", dependencies=["a"]),
        ],
    )
    with pytest.raises(DagValidationError):
        validate_dag(dag)
