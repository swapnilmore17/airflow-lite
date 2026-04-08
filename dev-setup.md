# Airflow-Lite Developer Setup Guide

This document explains how to set up, run, and test the current Airflow-Lite implementation in local development.

## 1) Prerequisites

- Python `3.10+` (tested with `3.11`)
- `bash` shell
- Optional: Docker + Docker Compose (for containerized quick checks)

## 2) Project Layout (Current)

- `orchestrator/cli.py` - CLI entrypoint (`airflow-lite`)
- `orchestrator/api/app.py` - FastAPI app instance
- `orchestrator/api/routes.py` - Minimal DAG trigger route
- `orchestrator/scheduler/*` - scheduler service + scheduler loop
- `orchestrator/worker/*` - worker polling + task execution
- `orchestrator/state/sqlite_store.py` - SQLite state store
- `orchestrator/queue/sqlite_queue.py` - SQLite-backed queue
- `dags/sample_dag.py` - sample DAG for local testing
- `scripts/run_scheduler.sh` - scheduler runner wrapper
- `scripts/run_worker.sh` - worker runner wrapper

## 3) Local Python Setup

From the project root:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Verify CLI is available:

```bash
airflow-lite --help
```

## 4) DAG Authoring Contract

Your DAG file must export a module-level `DAGS` dictionary keyed by DAG ID.

Example (`dags/sample_dag.py`):

```python
from orchestrator.dag.models import DagDef, TaskDef

def t1() -> None:
    pass

DAGS = {
    "sample": DagDef(
        dag_id="sample",
        tasks=[
            TaskDef(task_id="task_1", dependencies=[], fn=t1),
        ],
    )
}
```

Key rules:
- `task_id` values must be unique per DAG.
- `dependencies` must reference valid `task_id` values.
- DAG must be acyclic.

## 5) CLI Usage

The CLI command is `airflow-lite`.

### 5.1 Validate a DAG

```bash
airflow-lite validate dags/sample_dag.py --dag-id sample
```

Expected output:
- `DAG valid`

### 5.2 Trigger a Run

```bash
airflow-lite trigger --dag-id sample
```

Expected output:
- A generated `run_id` (UUID string). Save it for scheduler execution.

### 5.3 Start Scheduler

```bash
airflow-lite scheduler
```

Or via script:

```bash
bash scripts/run_scheduler.sh
```

Expected behavior:
- Scheduler continuously scans active runs and enqueues runnable tasks.

### 5.4 Start Worker(s)

In another terminal, one worker (auto-generated id):

```bash
airflow-lite worker
```

Several parallel worker processes in one command (`worker-1` … `worker-N`):

```bash
airflow-lite worker --workers 4
```

Fixed id prefix for a pool of workers (`pool-1` … `pool-N`):

```bash
airflow-lite worker --worker-id pool --workers 4
```

Or via script:

```bash
bash scripts/run_worker.sh
bash scripts/run_worker.sh pool 4
```

Expected behavior:
- Each process continuously polls the queue and executes leased tasks.
- With `--workers N`, child processes get distinct IDs (`<prefix>-1` … `<prefix>-N`, default prefix `worker`).

### 5.5 Inspect Run Status

```bash
airflow-lite status
```

Expected output format:
- `run_id=<...> dag_id=<...> status=<running|succeeded|failed>`

## 6) Recommended Local Workflow (Separate Components)

Use 3 terminals:

- Terminal A (trigger):
  ```bash
  source .venv/bin/activate
  airflow-lite trigger --dag-id sample
  ```

- Terminal B (scheduler):
  ```bash
  source .venv/bin/activate
  airflow-lite scheduler
  ```

- Terminal C (workers):
  ```bash
  source .venv/bin/activate
  airflow-lite worker --workers 2
  ```

Then check:

```bash
source .venv/bin/activate
airflow-lite status
```

## 7) API Usage

The API supports health, trigger, and run status endpoints.

### 7.1 Start API server

```bash
source .venv/bin/activate
uvicorn orchestrator.api.app:app --host 0.0.0.0 --port 8000 --reload
```

### 7.2 Trigger run via API

```bash
curl -X POST "http://127.0.0.1:8000/runs" \
  -H "Content-Type: application/json" \
  -d '{"dag_id":"sample"}'
```

Example response:

```json
{"run_id":"<uuid>"}
```

Then run scheduler and workers (same as CLI workflow) to execute queued tasks.

### 7.3 List runs

```bash
curl "http://127.0.0.1:8000/runs"
```

### 7.4 Get run details

```bash
curl "http://127.0.0.1:8000/runs/<RUN_ID>"
```

### 7.5 OpenAPI / Swagger

- **Static spec (OpenAPI 3):** [openapi.yaml](openapi.yaml) in the repo root — use with Swagger Editor, Postman, or codegen tools.
- **Live docs** (after starting the server):
  - Swagger UI: `http://127.0.0.1:8000/docs`
  - ReDoc: `http://127.0.0.1:8000/redoc`

## 8) Docker Compose Usage

Current `docker-compose.yml` includes three services:
- `scheduler`
- `worker`
- `api`

Run:

```bash
docker compose up --build
```

Notes:
- This is now a basic multi-service local stack.
- To run multiple workers:
  - `docker compose up --build --scale worker=3`
- SQLite DB file is created in the mounted project directory (`./airflow_lite.db`) when commands write state.

## 9) Run Tests

```bash
source .venv/bin/activate
pytest -q
```

Current test scope:
- DAG validation/topological ordering
- Scheduler runnable/queue behavior
- Worker lifecycle behavior

## 10) Database and State Notes

- Default DB path: `airflow_lite.db` in project root.
- Queue entries and run/task statuses are persisted in SQLite tables.
- Scheduler lease is stored in `scheduler_lease` table.
- Full schema reference: [sqlite-data-model.md](sqlite-data-model.md).

If you want a clean state:

```bash
rm -f airflow_lite.db
```

## 11) Troubleshooting

- `airflow-lite: command not found`
  - Ensure venv is active and install ran successfully:
    - `source .venv/bin/activate`
    - `pip install -e ".[dev]"`

- Trigger works but run does not progress
  - Start scheduler in a separate terminal.
  - Start at least one worker in another terminal.

- API returns 400
  - Verify `dag_file` path is correct.
  - Verify DAG ID exists in `DAGS` map for that file.

- Repeated local test runs interfere with each other
  - Remove DB file: `rm -f airflow_lite.db`

## 12) Current Scope vs Future Improvements

In scope now:
- Local-first execution with separate scheduler and worker processes
- CLI trigger/validate/status
- Minimal HTTP orchestration endpoints
- Unit tests

Planned next evolutions:
- Better process orchestration (single command for full local stack)
- Redis queue adapter + Kubernetes worker deployment adapters
- Expanded API surface and richer observability
