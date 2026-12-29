from typing import Protocol, runtime_checkable

from ..models import IntervalTask, TaskResult, TaskState


@runtime_checkable
class StateBackend(Protocol):
    def store_run(self, run_id: str, tasks: list[IntervalTask]) -> None: ...

    def get_runnable_tasks(
        self, run_id: str, limit: int = 1
    ) -> list[IntervalTask]: ...

    def find_runnable_tasks(
        self, run_id: str, limit: int = 1
    ) -> list[IntervalTask]:
        """Return PENDING tasks whose dependencies are all SUCCEEDED.
        Does NOT change state. Read-only peek for batching decisions.
        """
        ...

    def claim_tasks(
        self, run_id: str, task_ids: list[str], job_name: str | None = None
    ) -> list[IntervalTask]:
        """Atomically transition specific tasks from PENDING to RUNNING.
        Tasks that are no longer PENDING are silently skipped.
        """
        ...

    def transition(
        self,
        task_id: str,
        from_state: TaskState,
        to_state: TaskState,
        result: TaskResult | None = None,
    ) -> bool: ...

    def retry(self, run_id: str, task_id: str) -> bool: ...

    def heartbeat(self, task_ids: list[str]) -> None: ...

    def recover_stale(self, timeout_seconds: int = 300) -> list[str]: ...

    def get_run_summary(self, run_id: str) -> dict[TaskState, int]: ...

    def get_task_states(self, run_id: str) -> list[IntervalTask]: ...

    def revert_to_pending(self, task_ids: list[str]) -> None:
        """Revert RUNNING tasks to PENDING, clearing job_name/started_at/heartbeat_at."""
        ...

    def get_stale_running_tasks(
        self, timeout_seconds: int = 300
    ) -> list[IntervalTask]:
        """Return RUNNING tasks with stale heartbeats. Read-only — does NOT change state."""
        ...

    def get_tasks_by_ids(self, task_ids: list[str]) -> list[IntervalTask]:
        """Fetch tasks by ID. Used by reconciliation to rebuild IntervalTask objects."""
        ...

    def get_task_history(
        self,
        model_fqn: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[IntervalTask]: ...

    def get_failure_streaks(
        self, window_seconds: int
    ) -> dict[tuple[str, str, int, int], tuple[int, float]]:
        """Failed runs per (model_fqn, version, interval_start_ms, interval_end_ms)
        in the window: (count, epoch seconds of the last failure)."""
        ...

    def prune(self, older_than_seconds: int) -> int:
        """Delete finished and abandoned tasks older than the given age."""
        ...
