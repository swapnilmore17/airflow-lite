# SQLite data model

All persistent state for the local MVP lives in a single SQLite file.

## Database file

- **Default path:** `airflow_lite.db` in the process working directory (usually the project root).
- **Configuration:** `SQLiteStateStore(db_path=...)` and `SQLiteQueue(db_path=...)` must use the **same** path so runs, tasks, and queue rows stay consistent.

## Entity overview

```mermaid
erDiagram
  dag_registry ||--o{ dag_runs : "dag_id"
  dag_runs ||--|{ task_runs : "run_id"
  dag_runs ||--o{ queue_tasks : "run_id"
```

The scheduler lease is a singleton row unrelated to DAGs.

---

## Table: `dag_registry`

Maps a logical DAG id to the Python file that defines it (filled when triggering or refreshing DAG discovery).

| Column       | Type    | Description |
|-------------|---------|-------------|
| `dag_id`    | TEXT PK | DAG identifier (matches `DagDef.dag_id` / `DAGS` keys). |
| `dag_file`  | TEXT    | Path to the `.py` file containing the DAG definition. |
| `updated_at`| INTEGER | Unix epoch seconds of last upsert. |

---

## Table: `dag_runs`

One row per orchestrated DAG execution.

| Column       | Type    | Description |
|-------------|---------|-------------|
| `run_id`    | TEXT PK | UUID string for this run. |
| `dag_id`    | TEXT FK | References logical DAG id (matches `dag_registry.dag_id`). |
| `status`    | TEXT    | Run status: typically `running`, `succeeded`, or `failed`. |
| `created_at`| INTEGER | Unix epoch seconds when the run was created. |

---

## Table: `task_runs`

Per-task state within a run.

| Column     | Type    | Description |
|-----------|---------|-------------|
| `run_id`  | TEXT PK (composite) | Parent run. |
| `task_id` | TEXT PK (composite) | Task id within the DAG. |
| `status`  | TEXT    | Task lifecycle: `pending`, `queued`, `running`, `succeeded`, `failed`. |
| `error`   | TEXT    | Error message when `status` is `failed`, else NULL. |

Primary key: `(run_id, task_id)`.

---

## Table: `scheduler_lease`

Singleton lease so only one scheduler instance actively drives scheduling at a time (best-effort).

| Column        | Type    | Description |
|--------------|---------|-------------|
| `lease_name` | TEXT PK | Fixed to `main` in current code. |
| `owner`      | TEXT    | Scheduler instance id string. |
| `expires_at` | INTEGER | Unix epoch seconds when the lease expires. |

The scheduler renews the lease while its loop is running.

---

## Table: `queue_tasks`

Work queue for tasks ready to execute. Lives in the same DB file as state when using `SQLiteQueue`.

| Column             | Type    | Description |
|-------------------|---------|-------------|
| `id`              | INTEGER PK AUTOINCREMENT | Queue row id (used for ack). |
| `run_id`          | TEXT    | Run this task belongs to. |
| `dag_id`          | TEXT    | DAG id (for worker resolution). |
| `task_id`         | TEXT    | Task to execute. |
| `status`          | TEXT    | `queued`, `leased`, or `done`. |
| `leased_by`       | TEXT    | `worker_id` that holds the lease, if any. |
| `lease_expires_at`| INTEGER | Unix epoch when a `leased` row may be reclaimed. |
| `created_at`      | INTEGER | Unix epoch when the row was enqueued. |

Workers claim rows via a transactional lease; after execution the row is marked `done`.

---

## Typical status values

**Run (`dag_runs.status`):**

- `running` — created until the scheduler marks completion.
- `succeeded` — all tasks succeeded.
- `failed` — at least one task failed or an unrecoverable error occurred.

**Task (`task_runs.status`):**

- `pending` — not yet runnable or not yet scheduled.
- `queued` — scheduler marked runnable and enqueued (mirrors scheduling step).
- `running` — a worker is executing.
- `succeeded` / `failed` — terminal.

**Queue (`queue_tasks.status`):**

- `queued` — available to lease.
- `leased` — owned by a worker until lease expires or task is acked.
- `done` — processed and acknowledged.

---

## Resetting local state

To clear all data for a clean run:

```bash
rm -f airflow_lite.db
```

The next process that initializes the store or queue will recreate tables.
