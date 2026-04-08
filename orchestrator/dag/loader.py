from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

from orchestrator.dag.models import DagDef


def load_dag_from_py(path: str, dag_id: str) -> DagDef:
    """Load one DAG by ID from a Python file exporting a `DAGS` dictionary."""
    file_path = Path(path)
    if not file_path.exists():
        raise FileNotFoundError(path)

    spec = spec_from_file_location("user_dag_module", file_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load DAG module from {path}")
    module = module_from_spec(spec)
    spec.loader.exec_module(module)

    dags = getattr(module, "DAGS", {})
    if dag_id not in dags:
        raise KeyError(f"DAG '{dag_id}' not found in DAGS")
    return dags[dag_id]


def load_dags_from_directory(directory: str = "dags") -> dict[str, tuple[str, DagDef]]:
    """Discover all DAGs from `*.py` files in a directory."""
    dag_dir = Path(directory)
    if not dag_dir.exists():
        return {}

    discovered: dict[str, tuple[str, DagDef]] = {}
    for py_file in sorted(dag_dir.glob("*.py")):
        spec = spec_from_file_location(f"user_dag_module_{py_file.stem}", py_file)
        if spec is None or spec.loader is None:
            continue
        module = module_from_spec(spec)
        spec.loader.exec_module(module)
        dags = getattr(module, "DAGS", {})
        for dag_id, dag in dags.items():
            if dag_id in discovered:
                raise ValueError(f"Duplicate dag_id '{dag_id}' across DAG files")
            discovered[dag_id] = (str(py_file), dag)
    return discovered
