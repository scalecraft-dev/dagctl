"""Tests for dispatcher module."""

import pytest

from dagctl.dispatcher import InProcessDispatcher, DispatchStatus, batch_tasks
from dagctl.config import ExecutorConfig
from dagctl.models import (
    DAGInfo,
    IntervalTask,
    TaskResult,
    TaskState,
    make_task_id,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _task(model: str, start: int, end: int) -> IntervalTask:
    return IntervalTask(
        task_id=make_task_id(model, start, end, "run1"),
        run_id="run1",
        model_fqn=model,
        interval_start_ms=start,
        interval_end_ms=end,
        state=TaskState.RUNNING,
        dependencies=frozenset(),
    )


class MockExecutor:
    def __init__(self, default_status: str = "succeeded"):
        self._default_status = default_status
        self.executed: list[str] = []

    def check_intervals(self, project_path: str, environment: str) -> list[IntervalTask]:
        return []

    def execute(
        self, task: IntervalTask, project_path: str, environment: str
    ) -> TaskResult:
        self.executed.append(task.task_id)
        return TaskResult(
            task_id=task.task_id,
            status=self._default_status,
            duration_ms=100,
        )

    def get_dag(self, project_path: str, environment: str) -> DAGInfo:
        return DAGInfo(models=(), edges=())


# ---------------------------------------------------------------------------
# InProcessDispatcher tests
# ---------------------------------------------------------------------------


class TestInProcessDispatcher:
    def test_dispatch_executes_tasks(self):
        executor = MockExecutor()
        dispatcher = InProcessDispatcher(executor)
        config = ExecutorConfig(project_path=".", environment="dev")

        t1 = _task("model_a", 0, 1000)
        t2 = _task("model_b", 0, 1000)

        dispatch_id = dispatcher.dispatch([t1, t2], "run1", config)

        assert dispatch_id
        assert len(executor.executed) == 2
        assert t1.task_id in executor.executed
        assert t2.task_id in executor.executed

    def test_dispatch_returns_correct_task_ids_in_results(self):
        executor = MockExecutor()
        dispatcher = InProcessDispatcher(executor)
        config = ExecutorConfig(project_path=".", environment="dev")

        t1 = _task("model_a", 0, 1000)
        t2 = _task("model_b", 0, 1000)

        dispatch_id = dispatcher.dispatch([t1, t2], "run1", config)
        status = dispatcher.poll(dispatch_id)

        assert status.results[t1.task_id].task_id == t1.task_id
        assert status.results[t2.task_id].task_id == t2.task_id

    def test_poll_always_complete(self):
        executor = MockExecutor()
        dispatcher = InProcessDispatcher(executor)
        config = ExecutorConfig(project_path=".", environment="dev")

        t1 = _task("model_a", 0, 1000)
        dispatch_id = dispatcher.dispatch([t1], "run1", config)

        status = dispatcher.poll(dispatch_id)
        assert status.is_complete is True
        assert len(status.results) == 1

    def test_poll_unknown_dispatch_id(self):
        executor = MockExecutor()
        dispatcher = InProcessDispatcher(executor)

        status = dispatcher.poll("nonexistent")
        assert status.is_complete is False
        assert status.results == {}

    def test_cancel_is_noop(self):
        executor = MockExecutor()
        dispatcher = InProcessDispatcher(executor)
        dispatcher.cancel("anything")

    def test_dispatch_empty_list(self):
        executor = MockExecutor()
        dispatcher = InProcessDispatcher(executor)
        config = ExecutorConfig(project_path=".", environment="dev")

        dispatch_id = dispatcher.dispatch([], "run1", config)
        status = dispatcher.poll(dispatch_id)

        assert status.is_complete is True
        assert status.results == {}

    def test_failed_task_result(self):
        executor = MockExecutor(default_status="failed")
        dispatcher = InProcessDispatcher(executor)
        config = ExecutorConfig(project_path=".", environment="dev")

        t1 = _task("model_a", 0, 1000)
        dispatch_id = dispatcher.dispatch([t1], "run1", config)

        status = dispatcher.poll(dispatch_id)
        assert status.results[t1.task_id].status == "failed"


# ---------------------------------------------------------------------------
# batch_tasks tests
# ---------------------------------------------------------------------------


class TestBatchTasks:
    def test_same_model_consecutive_intervals(self):
        tasks = [_task("model_a", i * 1000, (i + 1) * 1000) for i in range(24)]
        batches = batch_tasks(tasks, batch_size_limit=24)
        assert len(batches) == 1
        assert len(batches[0]) == 24

    def test_gap_splits_batch(self):
        t1 = _task("model_a", 0, 1000)
        t2 = _task("model_a", 1000, 2000)
        t3 = _task("model_a", 5000, 6000)  # gap
        t4 = _task("model_a", 6000, 7000)

        batches = batch_tasks([t1, t2, t3, t4], batch_size_limit=24)
        assert len(batches) == 2
        assert len(batches[0]) == 2
        assert len(batches[1]) == 2

    def test_cap_at_limit(self):
        tasks = [_task("model_a", i * 1000, (i + 1) * 1000) for i in range(48)]
        batches = batch_tasks(tasks, batch_size_limit=24)
        assert len(batches) == 2
        assert all(len(b) == 24 for b in batches)

    def test_multiple_models(self):
        tasks = [
            _task("model_a", 0, 1000),
            _task("model_b", 0, 1000),
            _task("model_c", 0, 1000),
        ]
        batches = batch_tasks(tasks, batch_size_limit=24)
        assert len(batches) == 3
        for b in batches:
            assert len(b) == 1

    def test_empty_input(self):
        batches = batch_tasks([], batch_size_limit=24)
        assert batches == []

    def test_single_task(self):
        batches = batch_tasks([_task("m", 0, 1000)], batch_size_limit=24)
        assert len(batches) == 1
        assert len(batches[0]) == 1

    def test_unsorted_input_gets_sorted(self):
        t1 = _task("model_a", 2000, 3000)
        t2 = _task("model_a", 0, 1000)
        t3 = _task("model_a", 1000, 2000)

        batches = batch_tasks([t1, t2, t3], batch_size_limit=24)
        assert len(batches) == 1
        assert batches[0][0].interval_start_ms == 0
        assert batches[0][1].interval_start_ms == 1000
        assert batches[0][2].interval_start_ms == 2000

    def test_batch_size_limit_one(self):
        tasks = [_task("model_a", i * 1000, (i + 1) * 1000) for i in range(3)]
        batches = batch_tasks(tasks, batch_size_limit=1)
        assert len(batches) == 3
        assert all(len(b) == 1 for b in batches)
