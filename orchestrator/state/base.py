from abc import ABC, abstractmethod
from typing import Iterable


class StateStoreAdapter(ABC):
    @abstractmethod
    def init_schema(self) -> None:
        raise NotImplementedError

    @abstractmethod
    def create_run(self, run_id: str, dag_id: str) -> None:
        raise NotImplementedError

    @abstractmethod
    def get_run_status(self, run_id: str) -> str | None:
        raise NotImplementedError

    @abstractmethod
    def mark_task_status(self, run_id: str, task_id: str, status: str, error: str | None = None) -> None:
        raise NotImplementedError

    @abstractmethod
    def get_task_statuses(self, run_id: str) -> dict[str, str]:
        raise NotImplementedError

    @abstractmethod
    def register_tasks(self, run_id: str, task_ids: Iterable[str]) -> None:
        raise NotImplementedError

    @abstractmethod
    def try_acquire_scheduler_lease(self, owner: str, ttl_seconds: int = 10) -> bool:
        raise NotImplementedError
