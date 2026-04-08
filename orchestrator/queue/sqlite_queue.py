import sqlite3
import time
from pathlib import Path

from orchestrator.queue.base import QueueAdapter


class SQLiteQueue(QueueAdapter):
    """SQLite-backed queue with lease-based task claiming."""

    def __init__(self, db_path: str = "airflow_lite.db"):
        """Initialize queue storage and ensure schema exists."""
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.init_schema()

    def _conn(self) -> sqlite3.Connection:
        """Create a SQLite connection with row dict-like access."""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def init_schema(self) -> None:
        """Create queue table if it does not exist."""
        with self._conn() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS queue_tasks (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  run_id TEXT NOT NULL,
                  dag_id TEXT NOT NULL,
                  task_id TEXT NOT NULL,
                  status TEXT NOT NULL,
                  leased_by TEXT,
                  lease_expires_at INTEGER,
                  created_at INTEGER NOT NULL
                )
                """
            )

    def enqueue(self, run_id: str, dag_id: str, task_id: str) -> None:
        """Add a task to the queue in `queued` state."""
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO queue_tasks (run_id, dag_id, task_id, status, leased_by, lease_expires_at, created_at)
                VALUES (?, ?, ?, 'queued', NULL, NULL, ?)
                """,
                (run_id, dag_id, task_id, int(time.time())),
            )

    def lease_one(self, worker_id: str, lease_seconds: int = 30) -> dict | None:
        """Atomically lease one available task for a worker."""
        now = int(time.time())
        expires_at = now + lease_seconds
        conn = self._conn()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """
                SELECT * FROM queue_tasks
                WHERE status = 'queued' OR (status = 'leased' AND lease_expires_at < ?)
                ORDER BY id ASC
                LIMIT 1
                """,
                (now,),
            ).fetchone()
            if row is None:
                conn.commit()
                return None

            updated = conn.execute(
                """
                UPDATE queue_tasks
                SET status = 'leased', leased_by = ?, lease_expires_at = ?
                WHERE id = ? AND (status = 'queued' OR (status = 'leased' AND lease_expires_at < ?))
                """,
                (worker_id, expires_at, row["id"], now),
            ).rowcount
            if updated == 0:
                conn.commit()
                return None
            conn.commit()
            leased = conn.execute("SELECT * FROM queue_tasks WHERE id = ?", (row["id"],)).fetchone()
            return None if leased is None else dict(leased)
        finally:
            conn.close()

    def ack(self, queue_id: int) -> None:
        """Acknowledge completion and mark queue row as done."""
        with self._conn() as conn:
            conn.execute("UPDATE queue_tasks SET status = 'done' WHERE id = ?", (queue_id,))
