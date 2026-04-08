import sqlite3
import time
from pathlib import Path
from typing import Iterable

from orchestrator.state.base import StateStoreAdapter


class SQLiteStateStore(StateStoreAdapter):
    """SQLite-backed state store for DAG registry, runs, tasks, and lease state."""

    def __init__(self, db_path: str = "airflow_lite.db"):
        """Initialize the store for a database path."""
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)

    def _conn(self) -> sqlite3.Connection:
        """Create a SQLite connection with row dict-like access."""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def init_schema(self) -> None:
        """Create required tables if they do not already exist."""
        with self._conn() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dag_registry (
                  dag_id TEXT PRIMARY KEY,
                  dag_file TEXT NOT NULL,
                  updated_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dag_runs (
                  run_id TEXT PRIMARY KEY,
                  dag_id TEXT NOT NULL,
                  status TEXT NOT NULL,
                  created_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS task_runs (
                  run_id TEXT NOT NULL,
                  task_id TEXT NOT NULL,
                  status TEXT NOT NULL,
                  error TEXT,
                  PRIMARY KEY (run_id, task_id)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS scheduler_lease (
                  lease_name TEXT PRIMARY KEY,
                  owner TEXT NOT NULL,
                  expires_at INTEGER NOT NULL
                )
                """
            )

    def create_run(self, run_id: str, dag_id: str) -> None:
        """Insert a new DAG run with status `running`."""
        with self._conn() as conn:
            conn.execute(
                "INSERT INTO dag_runs (run_id, dag_id, status, created_at) VALUES (?, ?, ?, ?)",
                (run_id, dag_id, "running", int(time.time())),
            )

    def upsert_dag(self, dag_id: str, dag_file: str) -> None:
        """Insert or update a DAG registration entry."""
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO dag_registry (dag_id, dag_file, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(dag_id) DO UPDATE SET dag_file = excluded.dag_file, updated_at = excluded.updated_at
                """,
                (dag_id, dag_file, int(time.time())),
            )

    def get_dag_file(self, dag_id: str) -> str | None:
        """Return the file path for a registered DAG ID."""
        with self._conn() as conn:
            row = conn.execute("SELECT dag_file FROM dag_registry WHERE dag_id = ?", (dag_id,)).fetchone()
        return None if row is None else str(row["dag_file"])

    def get_run(self, run_id: str) -> dict | None:
        """Fetch one run by ID."""
        with self._conn() as conn:
            row = conn.execute("SELECT run_id, dag_id, status FROM dag_runs WHERE run_id = ?", (run_id,)).fetchone()
        return None if row is None else dict(row)

    def list_active_runs(self) -> list[dict]:
        """List runs still in `running` state."""
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT run_id, dag_id, status FROM dag_runs WHERE status = 'running' ORDER BY created_at ASC"
            ).fetchall()
        return [dict(r) for r in rows]

    def register_tasks(self, run_id: str, task_ids: Iterable[str]) -> None:
        """Create pending task rows for a run."""
        with self._conn() as conn:
            conn.executemany(
                "INSERT OR IGNORE INTO task_runs (run_id, task_id, status, error) VALUES (?, ?, ?, NULL)",
                [(run_id, t, "pending") for t in task_ids],
            )

    def get_run_status(self, run_id: str) -> str | None:
        """Return the current status for a run ID."""
        with self._conn() as conn:
            row = conn.execute("SELECT status FROM dag_runs WHERE run_id = ?", (run_id,)).fetchone()
        return None if row is None else row["status"]

    def mark_run_status(self, run_id: str, status: str) -> None:
        """Update terminal or intermediate run status."""
        with self._conn() as conn:
            conn.execute("UPDATE dag_runs SET status = ? WHERE run_id = ?", (status, run_id))

    def mark_task_status(self, run_id: str, task_id: str, status: str, error: str | None = None) -> None:
        """Update a task status and optional error message."""
        with self._conn() as conn:
            conn.execute(
                "UPDATE task_runs SET status = ?, error = ? WHERE run_id = ? AND task_id = ?",
                (status, error, run_id, task_id),
            )

    def get_task_statuses(self, run_id: str) -> dict[str, str]:
        """Return task_id -> status mapping for a run."""
        with self._conn() as conn:
            rows = conn.execute("SELECT task_id, status FROM task_runs WHERE run_id = ?", (run_id,)).fetchall()
        return {r["task_id"]: r["status"] for r in rows}

    def try_acquire_scheduler_lease(self, owner: str, ttl_seconds: int = 10) -> bool:
        """Acquire or renew the singleton scheduler lease."""
        now = int(time.time())
        expires = now + ttl_seconds
        with self._conn() as conn:
            row = conn.execute(
                "SELECT owner, expires_at FROM scheduler_lease WHERE lease_name = 'main'"
            ).fetchone()
            if row is None or row["expires_at"] < now or row["owner"] == owner:
                conn.execute(
                    """
                    INSERT INTO scheduler_lease (lease_name, owner, expires_at)
                    VALUES ('main', ?, ?)
                    ON CONFLICT(lease_name) DO UPDATE SET owner = excluded.owner, expires_at = excluded.expires_at
                    """,
                    (owner, expires),
                )
                return True
        return False
