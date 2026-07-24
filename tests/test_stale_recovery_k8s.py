"""Tests for Runner._recover_stale_k8s() — K8s-aware stale task recovery."""

import pytest

from dagctl._state.sqlite import SQLiteBackend
from dagctl.config import ExecutorConfig
from dagctl.dispatcher import InProcessDispatcher
from dagctl.events import NullEventHandler
from dagctl.models import IntervalTask, TaskResult, TaskState
from dagctl.runner import Runner
from dagctl.scheduler import DependencyScheduler


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class StubExecutor:
    def check_intervals(self, project_path, environment):
        return []

    def execute(self, task, project_path, environment):
        return TaskResult(task_id=task.task_id, status="succeeded")


class MockK8sDispatcher:
    """Dispatcher that also exposes check_job_alive() like K8sDispatcher."""

    def __init__(self, job_statuses: dict[str, str] | None = None):
        self._job_statuses = job_statuses or {}
        self.check_alive_calls: list[str] = []

    def dispatch(self, tasks, run_id, config, **kwargs):
        return "mock-dispatch"

    def poll(self, dispatch_id):
        raise NotImplementedError

    def cancel(self, dispatch_id):
        pass

    def check_job_alive(self, job_name: str) -> str:
        self.check_alive_calls.append(job_name)
        return self._job_statuses.get(job_name, "not_found")


class EventCapture:
    def __init__(self):
        self.events = []

    def on_event(self, event):
        self.events.append(event)


def _make_task(task_id, run_id="run1", model_fqn="model_a", start=0, end=1000, max_retries=0):
    return IntervalTask(
        task_id=task_id,
        run_id=run_id,
        model_fqn=model_fqn,
        interval_start_ms=start,
        interval_end_ms=end,
        state=TaskState.PENDING,
        dependencies=frozenset(),
        max_retries=max_retries,
    )


@pytest.fixture
def backend(tmp_path):
    db = SQLiteBackend(tmp_path / "stale_k8s_test.db")
    yield db
    db.close()


@pytest.fixture
def scheduler(backend):
    return DependencyScheduler(backend)


def _make_runner(scheduler, dispatcher, events=None):
    config = ExecutorConfig(
        project_path=".", environment="dev", heartbeat_interval_seconds=30
    )
    return Runner(
        executor=StubExecutor(),
        scheduler=scheduler,
        event_handler=events or NullEventHandler(),
        config=config,
        dispatcher=dispatcher,
    )


def _make_task_stale(backend, task_id, seconds_ago=600):
    backend._conn.execute(
        "UPDATE interval_tasks SET heartbeat_at = datetime('now', ? || ' seconds') WHERE task_id = ?",
        (f"-{seconds_ago}", task_id),
    )
    backend._conn.commit()


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestRecoverStaleK8s:
    def test_stale_task_running_job_not_recovered(self, backend, scheduler):
        """Task stale but K8s Job alive -> heartbeat refreshed, stays RUNNING."""
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.claim_tasks("run1", ["t1"], "dagctl-abc")
        _make_task_stale(backend, "t1")

        events = EventCapture()
        dispatcher = MockK8sDispatcher(job_statuses={"dagctl-abc": "running"})
        runner = _make_runner(scheduler, dispatcher, events)

        recovered = runner._recover_stale_k8s()

        assert recovered == []
        tasks = backend.get_task_states("run1")
        assert tasks[0].state == TaskState.RUNNING

        stale_skipped = [e for e in events.events if e.event_type == "stale.skipped"]
        assert len(stale_skipped) == 1
        assert stale_skipped[0].task_id == "t1"

    def test_stale_task_completed_job_not_recovered(self, backend, scheduler):
        """Task stale, K8s Job completed -> no action (poll loop handles it)."""
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.claim_tasks("run1", ["t1"], "dagctl-abc")
        _make_task_stale(backend, "t1")

        events = EventCapture()
        dispatcher = MockK8sDispatcher(job_statuses={"dagctl-abc": "completed"})
        runner = _make_runner(scheduler, dispatcher, events)

        recovered = runner._recover_stale_k8s()

        assert recovered == []
        tasks = backend.get_task_states("run1")
        assert tasks[0].state == TaskState.RUNNING

        assert len(events.events) == 0

    def test_stale_task_missing_job_failed(self, backend, scheduler):
        """Task stale, K8s Job 404 -> marked FAILED, not reverted to PENDING."""
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.claim_tasks("run1", ["t1"], "dagctl-abc")
        _make_task_stale(backend, "t1")

        events = EventCapture()
        dispatcher = MockK8sDispatcher(job_statuses={"dagctl-abc": "not_found"})
        runner = _make_runner(scheduler, dispatcher, events)

        recovered = runner._recover_stale_k8s()

        assert recovered == []
        tasks = backend.get_task_states("run1")
        assert tasks[0].state == TaskState.FAILED
        assert "no longer exists" in tasks[0].error_message

        failed_events = [e for e in events.events if e.event_type == "task.failed"]
        assert len(failed_events) == 1

    def test_stale_task_null_job_name_reverted(self, backend, scheduler):
        """Task stale with job_name=NULL -> reverted to PENDING."""
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)
        _make_task_stale(backend, "t1")

        events = EventCapture()
        dispatcher = MockK8sDispatcher()
        runner = _make_runner(scheduler, dispatcher, events)

        recovered = runner._recover_stale_k8s()

        assert recovered == ["t1"]
        tasks = backend.get_task_states("run1")
        assert tasks[0].state == TaskState.PENDING

        recovered_events = [e for e in events.events if e.event_type == "stale.recovered"]
        assert len(recovered_events) == 1

    def test_mixed_stale_tasks_grouped_by_job(self, backend, scheduler):
        """Multiple stale tasks across 2 Jobs — groups by job_name."""
        t1 = _make_task("t1", model_fqn="model_a")
        t2 = _make_task("t2", model_fqn="model_b")
        t3 = _make_task("t3", model_fqn="model_c")
        t4 = _make_task("t4", model_fqn="model_d")
        t5 = _make_task("t5", model_fqn="model_e")
        scheduler.store_run("run1", [t1, t2, t3, t4, t5])
        scheduler.claim_tasks("run1", ["t1", "t2"], "job-a")
        scheduler.claim_tasks("run1", ["t3", "t4", "t5"], "job-b")
        for tid in ["t1", "t2", "t3", "t4", "t5"]:
            _make_task_stale(backend, tid)

        events = EventCapture()
        dispatcher = MockK8sDispatcher(
            job_statuses={"job-a": "running", "job-b": "completed"}
        )
        runner = _make_runner(scheduler, dispatcher, events)

        recovered = runner._recover_stale_k8s()

        assert recovered == []
        assert len(dispatcher.check_alive_calls) == 2
        assert set(dispatcher.check_alive_calls) == {"job-a", "job-b"}

        skipped = [e for e in events.events if e.event_type == "stale.skipped"]
        assert len(skipped) == 2
        skipped_ids = {e.task_id for e in skipped}
        assert skipped_ids == {"t1", "t2"}

    def test_no_stale_tasks_returns_empty(self, backend, scheduler):
        """No stale tasks -> returns empty, no K8s calls."""
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.claim_tasks("run1", ["t1"], "dagctl-abc")

        dispatcher = MockK8sDispatcher()
        runner = _make_runner(scheduler, dispatcher)

        recovered = runner._recover_stale_k8s()

        assert recovered == []
        assert dispatcher.check_alive_calls == []

    def test_heartbeat_refreshed_for_running_job(self, backend, scheduler):
        """Stale task with running Job -> heartbeat refreshed to recent."""
        task = _make_task("t1")
        scheduler.store_run("run1", [task])
        scheduler.claim_tasks("run1", ["t1"], "dagctl-abc")
        _make_task_stale(backend, "t1", seconds_ago=600)

        dispatcher = MockK8sDispatcher(job_statuses={"dagctl-abc": "running"})
        runner = _make_runner(scheduler, dispatcher)

        runner._recover_stale_k8s()

        stale_after = backend.get_stale_running_tasks(timeout_seconds=300)
        assert len(stale_after) == 0
