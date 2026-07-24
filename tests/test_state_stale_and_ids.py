"""Tests for get_stale_running_tasks() and get_tasks_by_ids() backend methods."""

import time

import pytest

from dagctl._state.sqlite import SQLiteBackend
from dagctl.models import IntervalTask, TaskState
from dagctl.scheduler import DependencyScheduler


@pytest.fixture
def backend(tmp_path):
    db = SQLiteBackend(tmp_path / "stale_ids_test.db")
    yield db
    db.close()


@pytest.fixture
def scheduler(backend):
    return DependencyScheduler(backend)


def _make_task(task_id, run_id="run1", model_fqn="model_a", start=0, end=1000):
    return IntervalTask(
        task_id=task_id,
        run_id=run_id,
        model_fqn=model_fqn,
        interval_start_ms=start,
        interval_end_ms=end,
        state=TaskState.PENDING,
        dependencies=frozenset(),
    )


class TestGetStaleRunningTasks:
    def test_returns_stale_running_tasks(self, backend, scheduler):
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        # Force heartbeat into the past
        backend._conn.execute(
            "UPDATE interval_tasks SET heartbeat_at = datetime('now', '-600 seconds') WHERE task_id = 't1'"
        )
        backend._conn.commit()

        stale = backend.get_stale_running_tasks(timeout_seconds=300)
        assert len(stale) == 1
        assert stale[0].task_id == "t1"
        assert stale[0].state == TaskState.RUNNING

    def test_does_not_return_fresh_running_tasks(self, backend, scheduler):
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        stale = backend.get_stale_running_tasks(timeout_seconds=300)
        assert len(stale) == 0

    def test_does_not_return_pending_tasks(self, backend, scheduler):
        task = _make_task("t1")
        scheduler.store_run("run1", [task])

        stale = backend.get_stale_running_tasks(timeout_seconds=0)
        assert len(stale) == 0

    def test_does_not_mutate_state(self, backend, scheduler):
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        backend._conn.execute(
            "UPDATE interval_tasks SET heartbeat_at = datetime('now', '-600 seconds') WHERE task_id = 't1'"
        )
        backend._conn.commit()

        backend.get_stale_running_tasks(timeout_seconds=300)

        # Task should still be RUNNING — not reverted
        tasks = backend.get_task_states("run1")
        assert tasks[0].state == TaskState.RUNNING

    def test_includes_job_name(self, backend, scheduler):
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.claim_tasks("run1", ["t1"], "dagctl-abc123")

        backend._conn.execute(
            "UPDATE interval_tasks SET heartbeat_at = datetime('now', '-600 seconds') WHERE task_id = 't1'"
        )
        backend._conn.commit()

        stale = backend.get_stale_running_tasks(timeout_seconds=300)
        assert len(stale) == 1
        assert stale[0].job_name == "dagctl-abc123"

    def test_mixed_stale_and_fresh(self, backend, scheduler):
        t1 = _make_task("t1")
        t2 = _make_task("t2", model_fqn="model_b")
        scheduler.store_run("run1", [t1, t2])
        scheduler.get_runnable_tasks("run1", limit=2)

        # Only t1 is stale
        backend._conn.execute(
            "UPDATE interval_tasks SET heartbeat_at = datetime('now', '-600 seconds') WHERE task_id = 't1'"
        )
        backend._conn.commit()

        stale = backend.get_stale_running_tasks(timeout_seconds=300)
        assert len(stale) == 1
        assert stale[0].task_id == "t1"


class TestGetTasksByIds:
    def test_returns_matching_tasks(self, backend, scheduler):
        t1 = _make_task("t1")
        t2 = _make_task("t2", model_fqn="model_b")
        scheduler.store_run("run1", [t1, t2])

        result = backend.get_tasks_by_ids(["t1", "t2"])
        assert len(result) == 2
        ids = {t.task_id for t in result}
        assert ids == {"t1", "t2"}

    def test_returns_subset(self, backend, scheduler):
        t1 = _make_task("t1")
        t2 = _make_task("t2", model_fqn="model_b")
        scheduler.store_run("run1", [t1, t2])

        result = backend.get_tasks_by_ids(["t1"])
        assert len(result) == 1
        assert result[0].task_id == "t1"

    def test_skips_unknown_ids(self, backend, scheduler):
        t1 = _make_task("t1")
        scheduler.store_run("run1", [t1])

        result = backend.get_tasks_by_ids(["t1", "nonexistent"])
        assert len(result) == 1
        assert result[0].task_id == "t1"

    def test_empty_input(self, backend):
        result = backend.get_tasks_by_ids([])
        assert result == []

    def test_all_unknown(self, backend):
        result = backend.get_tasks_by_ids(["nope1", "nope2"])
        assert result == []

    def test_reflects_current_state(self, backend, scheduler):
        t1 = _make_task("t1")
        scheduler.store_run("run1", [t1])
        scheduler.get_runnable_tasks("run1", limit=1)

        result = backend.get_tasks_by_ids(["t1"])
        assert result[0].state == TaskState.RUNNING


class TestSchedulerPassthrough:
    def test_get_stale_running_tasks_via_scheduler(self, backend, scheduler):
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        backend._conn.execute(
            "UPDATE interval_tasks SET heartbeat_at = datetime('now', '-600 seconds') WHERE task_id = 't1'"
        )
        backend._conn.commit()

        stale = scheduler.get_stale_running_tasks(timeout_seconds=300)
        assert len(stale) == 1

    def test_get_tasks_by_ids_via_scheduler(self, backend, scheduler):
        task = _make_task("t1")
        scheduler.store_run("run1", [task])

        result = scheduler.get_tasks_by_ids(["t1"])
        assert len(result) == 1
