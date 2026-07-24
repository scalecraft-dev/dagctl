"""Mock worker entrypoint for kind e2e testing.

This script uses dagctl's worker module with a built-in mock executor
that succeeds or fails based on environment variables. This validates
the full worker pipeline without needing a real SQLMesh project.
"""

import os
import sys
import time

from dagctl.models import DAGInfo, IntervalTask, TaskResult
from dagctl.worker import run_worker


class MockExecutor:
    """Test executor that succeeds or fails based on env vars."""

    def __init__(self):
        self._fail_attempt = int(os.environ.get("DAGCTL_TEST_FAIL_ATTEMPT", "-1"))
        self._attempt_counter: dict[str, int] = {}

    def check_intervals(self, project_path: str, environment: str) -> list[IntervalTask]:
        return []

    def execute(
        self, task: IntervalTask, project_path: str, environment: str
    ) -> TaskResult:
        attempt = self._attempt_counter.get(task.model_fqn, 0)
        self._attempt_counter[task.model_fqn] = attempt + 1

        # Simulate some work
        time.sleep(0.1)

        if attempt == self._fail_attempt:
            return TaskResult(
                task_id=task.task_id,
                status="failed",
                error_message=f"Simulated failure on attempt {attempt}",
                duration_ms=100,
            )

        return TaskResult(
            task_id=task.task_id,
            status="succeeded",
            duration_ms=150,
            rows_processed=42,
        )

    def get_dag(self, project_path: str, environment: str) -> DAGInfo:
        return DAGInfo(models=(), edges=())


if __name__ == "__main__":
    executor = MockExecutor()
    project_path = os.environ.get("DAGCTL_PROJECT_PATH", ".")
    environment = os.environ.get("DAGCTL_ENVIRONMENT", "test")

    exit_code = run_worker(
        executor=executor,
        project_path=project_path,
        environment=environment,
    )
    sys.exit(exit_code)
