import logging

from ._state.backend import StateBackend
from .models import IntervalTask, TaskResult, TaskState

logger = logging.getLogger(__name__)


class DependencyScheduler:
    def __init__(self, backend: StateBackend) -> None:
        self._backend = backend

    def store_run(self, run_id: str, tasks: list[IntervalTask]) -> None:
        self._backend.store_run(run_id, tasks)

    def get_runnable_tasks(self, run_id: str, limit: int = 1) -> list[IntervalTask]:
        return self._backend.get_runnable_tasks(run_id, limit)

    def find_runnable_tasks(self, run_id: str, limit: int = 1) -> list[IntervalTask]:
        return self._backend.find_runnable_tasks(run_id, limit)

    def claim_tasks(
        self, run_id: str, task_ids: list[str], job_name: str | None = None
    ) -> list[IntervalTask]:
        return self._backend.claim_tasks(run_id, task_ids, job_name)

    def mark_succeeded(self, run_id: str, task_id: str, result: TaskResult) -> bool:
        ok = self._backend.transition(task_id, TaskState.RUNNING, TaskState.SUCCEEDED, result)
        if not ok:
            logger.warning(
                "CAS failure marking task succeeded — task was not in RUNNING state: "
                "run_id=%s task_id=%s",
                run_id,
                task_id,
            )
        return ok

    def mark_failed(self, run_id: str, task_id: str, result: TaskResult) -> bool | None:
        ok = self._backend.transition(task_id, TaskState.RUNNING, TaskState.FAILED, result)
        if not ok:
            logger.warning(
                "CAS failure marking task failed — task was not in RUNNING state: "
                "run_id=%s task_id=%s",
                run_id,
                task_id,
            )
            return None
        if result.superseded:
            # The run's plan is out of date; retrying inside it would use it.
            return False
        return self._backend.retry(run_id, task_id)

    def is_run_complete(self, run_id: str) -> bool:
        summary = self._backend.get_run_summary(run_id)
        return summary.get(TaskState.PENDING, 0) + summary.get(TaskState.RUNNING, 0) == 0

    def has_failures(self, run_id: str) -> bool:
        summary = self._backend.get_run_summary(run_id)
        return summary.get(TaskState.FAILED, 0) > 0

    def is_deadlocked(self, run_id: str) -> bool:
        summary = self._backend.get_run_summary(run_id)
        return (
            summary.get(TaskState.RUNNING, 0) == 0
            and summary.get(TaskState.PENDING, 0) > 0
        )

    def get_run_summary(self, run_id: str) -> dict[TaskState, int]:
        return self._backend.get_run_summary(run_id)

    def heartbeat(self, task_ids: list[str]) -> None:
        self._backend.heartbeat(task_ids)

    def recover_stale(self, timeout_seconds: int = 300) -> list[str]:
        return self._backend.recover_stale(timeout_seconds)

    def get_stale_running_tasks(self, timeout_seconds: int = 300) -> list[IntervalTask]:
        return self._backend.get_stale_running_tasks(timeout_seconds)

    def get_tasks_by_ids(self, task_ids: list[str]) -> list[IntervalTask]:
        return self._backend.get_tasks_by_ids(task_ids)

    def revert_to_pending(self, task_ids: list[str]) -> None:
        """Revert RUNNING tasks back to PENDING (e.g. dispatch failure)."""
        self._backend.revert_to_pending(task_ids)

    def get_failure_streaks(
        self, window_seconds: int
    ) -> dict[tuple[str, str, int, int], tuple[int, float]]:
        return self._backend.get_failure_streaks(window_seconds)

    def prune_history(self, older_than_seconds: int) -> int:
        return self._backend.prune(older_than_seconds)
