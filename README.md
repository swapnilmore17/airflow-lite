# Airflow-Lite

Local-first DAG orchestrator MVP in Python.

## Components

- **Scheduler:** discovers DAGs, advances runs, enqueues runnable tasks.
- **Worker:** leases tasks from the queue and executes them (supports multiple processes).
- **State:** SQLite-backed run and task metadata.
- **Queue:** SQLite-backed task queue with lease semantics.
- **API:** minimal FastAPI surface for trigger and observability.

## Documentation

| Doc | Purpose |
|-----|---------|
| [dev-setup.md](dev-setup.md) | Environment setup, CLI, API usage, Docker Compose |
| [sqlite-data-model.md](sqlite-data-model.md) | SQLite tables, columns, and status values |
| [openapi.yaml](openapi.yaml) | **OpenAPI 3** specification (machine-readable; import into Swagger Editor or Postman) |

## Quick start

1. Install:
   - `python -m venv .venv`
   - `source .venv/bin/activate`
   - `pip install -e ".[dev]"`
2. Validate DAG:
   - `airflow-lite validate dags/sample_dag.py --dag-id sample`
3. Trigger run:
   - `airflow-lite trigger --dag-id sample`
4. Start scheduler:
   - `bash scripts/run_scheduler.sh`
5. Start worker(s):
   - `airflow-lite worker` (one worker, random id)
   - `airflow-lite worker --workers 4` (four parallel workers: `worker-1` … `worker-4`)
   - `bash scripts/run_worker.sh pool 4` (same, with id prefix `pool`)
6. Inspect runs:
   - `airflow-lite status`

## HTTP API

**Base URL (local):** `http://127.0.0.1:8000`  
**OpenAPI document:** [openapi.yaml](openapi.yaml) (Swagger / OpenAPI 3 format).

Start the server:

```bash
uvicorn orchestrator.api.app:app --host 0.0.0.0 --port 8000 --reload
```

Interactive docs (generated from the FastAPI app):

- Swagger UI: `http://127.0.0.1:8000/docs`
- ReDoc: `http://127.0.0.1:8000/redoc`

### Endpoints (summary)

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/health` | Liveness probe; returns `{"status":"ok"}`. |
| `POST` | `/runs` | Body: `{"dag_id":"<id>"}` — creates a run; response: `{"run_id":"<uuid>"}`. |
| `GET` | `/runs` | Lists runs (newest first), including `created_at`. |
| `GET` | `/runs/{run_id}` | Run metadata plus `tasks` map of `task_id` → status string. |

**Authentication:** none in this MVP.

**Errors:** validation or DAG errors typically return `400` with a `detail` field; missing run returns `404`.

### Example requests

```bash
curl -s http://127.0.0.1:8000/health
```

```bash
curl -s -X POST http://127.0.0.1:8000/runs \
  -H "Content-Type: application/json" \
  -d '{"dag_id":"sample"}'
```

```bash
curl -s http://127.0.0.1:8000/runs
curl -s "http://127.0.0.1:8000/runs/<RUN_ID>"
```

After triggering a run, run the **scheduler** and **worker(s)** so tasks execute (same as the CLI-only workflow).

### Run lifecycle

1. `POST /runs` creates a run in `running` state with tasks in `pending`.
2. The scheduler enqueues runnable tasks; workers lease and execute them.
3. The run ends `succeeded` when all tasks succeed, or `failed` if any task fails.

### Multi-worker behavior

- Multiple worker processes are supported; each must use a distinct `worker_id` (see CLI `--workers` and `--worker-id`).
- The queue uses transactional leasing so two workers should not execute the same task row concurrently; delivery is still best treated as **at-least-once** — design tasks to be idempotent where it matters.
