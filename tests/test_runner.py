"""Tests for Runner."""

import pytest

from dagctl._state.sqlite import SQLiteBackend
from dagctl.config import ExecutorConfig
from dagctl.events import NullEventHandler
from dagctl.models import (
    DAGInfo,
    IntervalTask,
    RunResult,
    TaskResult,
    TaskState,
    make_task_id,
)
from dagctl.runner import Runner
from dagctl.scheduler import DependencyScheduler


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_interval_task(
    model_fqn: str,
    start: int,
    end: int,
    deps: frozenset[str] | None = None,
    max_retries: int = 0,
) -> IntervalTask:
    """Build a minimal IntervalTask as check_intervals would return it (run_id='')."""
    return IntervalTask(
        task_id=make_task_id(model_fqn, start, end, ""),
        run_id="",
        model_fqn=model_fqn,
        interval_start_ms=start,
        interval_end_ms=end,
        state=TaskState.PENDING,
        dependencies=deps or frozenset(),
        max_retries=max_retries,
    )


class MockExecutor:
    """Configurable mock executor that satisfies the Executor protocol."""

    def __init__(
        self,
        interval_tasks: list[IntervalTask],
        execute_results: dict[str, TaskResult] | None = None,
        default_status: str = "succeeded",
    ) -> None:
        self._interval_tasks = interval_tasks
        # Keyed by model_fqn for easy configuration
        self._execute_results = execute_results or {}
        self._default_status = default_status

    def check_intervals(self, project_path: str, environment: str) -> list[IntervalTask]:
        return self._interval_tasks

    def execute(
        self, task: IntervalTask, project_path: str, environment: str
    ) -> TaskResult:
        if task.model_fqn in self._execute_results:
            r = self._execute_results[task.model_fqn]
            # Return a TaskResult with the correct task_id (Runner rebuilds IDs)
            return TaskResult(
                task_id=task.task_id,
                status=r.status,
                error_message=r.error_message,
                duration_ms=r.duration_ms,
                rows_processed=r.rows_processed,
                bytes_processed=r.bytes_processed,
            )
        return TaskResult(
            task_id=task.task_id,
            status=self._default_status,  # type: ignore[arg-type]
            duration_ms=100,
        )

    def get_dag(self, project_path: str, environment: str) -> DAGInfo:
        return DAGInfo(models=(), edges=())


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def backend(tmp_path):
    db = SQLiteBackend(tmp_path / "runner_test.db")
    yield db
    db.close()


@pytest.fixture
def scheduler(backend):
    return DependencyScheduler(backend)


def _make_runner(
    executor: MockExecutor,
    scheduler: DependencyScheduler,
    max_retries: int = 0,
) -> Runner:
    config = ExecutorConfig(
        project_path=".",
        environment="dev",
        max_retries=max_retries,
        poll_interval_seconds=5,
    )
    return Runner(
        executor=executor,
        scheduler=scheduler,
        event_handler=NullEventHandler(),
        config=config,
    )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestRunOnceIdle:
    def test_run_once_idle(self, scheduler):
        """check_intervals returns empty list — RunResult status must be 'idle'."""
        executor = MockExecutor(interval_tasks=[])
        runner = _make_runner(executor, scheduler)

        result = runner.run_once()

        assert isinstance(result, RunResult)
        assert result.status == "idle"
        assert result.run_id == ""
        assert result.summary == {}


class TestRunOnceSuccess:
    def test_run_once_success_two_independent_tasks(self, scheduler):
        """Two independent tasks both succeed — RunResult status 'completed', 2 succeeded."""
        task_a = _make_interval_task("model_a", 0, 1000)
        task_b = _make_interval_task("model_b", 0, 1000)
        executor = MockExecutor(interval_tasks=[task_a, task_b], default_status="succeeded")
        runner = _make_runner(executor, scheduler)

        result = runner.run_once()

        assert result.status == "completed"
        assert result.run_id != ""
        assert result.summary.get("succeeded", 0) == 2
        assert result.summary.get("failed", 0) == 0


class TestRunOnceWithFailures:
    def test_run_once_single_task_fails(self, scheduler):
        """Single task fails with max_retries=0 — RunResult status 'failed'."""
        task = _make_interval_task("model_a", 0, 1000)
        execute_results = {
            "model_a": TaskResult(
                task_id="placeholder",
                status="failed",
                error_message="something exploded",
            )
        }
        executor = MockExecutor(
            interval_tasks=[task],
            execute_results=execute_results,
        )
        runner = _make_runner(executor, scheduler, max_retries=0)

        result = runner.run_once()

        assert result.status == "failed"
        assert result.summary.get("failed", 0) == 1
        assert result.summary.get("succeeded", 0) == 0


class TestRunBlockedByFailure:
    def test_run_blocked_by_a_failed_task_ends_as_failed(self, scheduler):
        """
        Task A (no deps) fails with max_retries=0.
        Task B depends on A — stays PENDING forever.
        The run must end, reported as failed with B still pending.
        """
        task_a = _make_interval_task("model_a", 0, 1000)
        # B's dependency references A's task_id (run_id="" variant — Runner remaps it)
        task_b = _make_interval_task(
            "model_b",
            0,
            1000,
            deps=frozenset([task_a.task_id]),
        )
        execute_results = {
            "model_a": TaskResult(
                task_id="placeholder",
                status="failed",
                error_message="fatal error",
            )
        }
        executor = MockExecutor(
            interval_tasks=[task_a, task_b],
            execute_results=execute_results,
        )
        runner = _make_runner(executor, scheduler, max_retries=0)

        result = runner.run_once()

        assert result.status == "failed"
        assert result.summary == {"failed": 1, "pending": 1}
        assert result.run_id != ""


class TestSigintSetsRunningFalse:
    def test_sigint_sets_running_false(self, scheduler):
        """Calling _handle_sigint must set _running to False."""
        executor = MockExecutor(interval_tasks=[])
        runner = _make_runner(executor, scheduler)
        runner._running.set()

        runner._handle_sigint(2, None)

        assert not runner._running.is_set()
