from orchestrator.queue.base import QueueAdapter


class RedisQueuePlaceholder(QueueAdapter):
    """Optional follow-up adapter. Intentionally not implemented in MVP."""

    def enqueue(self, run_id: str, dag_id: str, task_id: str) -> None:
        raise NotImplementedError("Redis adapter is deferred to post-MVP")

    def lease_one(self, worker_id: str, lease_seconds: int = 30) -> dict | None:
        raise NotImplementedError("Redis adapter is deferred to post-MVP")

    def ack(self, queue_id: int) -> None:
        raise NotImplementedError("Redis adapter is deferred to post-MVP")
