from abc import ABC, abstractmethod


class QueueAdapter(ABC):
    @abstractmethod
    def enqueue(self, run_id: str, dag_id: str, task_id: str) -> None:
        raise NotImplementedError

    @abstractmethod
    def lease_one(self, worker_id: str, lease_seconds: int = 30) -> dict | None:
        raise NotImplementedError

    @abstractmethod
    def ack(self, queue_id: int) -> None:
        raise NotImplementedError
