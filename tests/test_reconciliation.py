"""Tests for Runner._reconcile_k8s_jobs() — startup reconciliation."""

from uuid import uuid4

import pytest

from dagctl._state.sqlite import SQLiteBackend
from dagctl.config import ExecutorConfig
from dagctl.dispatcher import DispatchStatus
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


class EventCapture:
    def __init__(self):
        self.events = []

    def on_event(self, event):
        self.events.append(event)


class MockReconcileDispatcher:
    """Mock dispatcher that supports reconcile() and poll() for reconciliation tests."""

    def __init__(
        self,
        discovered: dict[str, tuple[str, list[str], bool]] | None = None,
        poll_results: dict[str, DispatchStatus] | None = None,
    ):
        self._discovered = discovered or {}
        self._poll_results = poll_results or {}
        self._dispatches: dict[str, tuple[str, list[str]]] = {}

    def dispatch(self, tasks, run_id, config, **kwargs):
        return "mock-dispatch"

    def poll(self, dispatch_id):
        if dispatch_id in self._poll_results:
            return self._poll_results[dispatch_id]
        return DispatchStatus(dispatch_id=dispatch_id, is_complete=False)

    def cancel(self, dispatch_id):
        pass

    def reconcile(self):
        return dict(self._discovered)

    def check_job_alive(self, job_name):
        return "not_found"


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
    db = SQLiteBackend(tmp_path / "reconcile_test.db")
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


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestReconcileK8sJobs:
    def test_discovers_running_jobs(self, backend, scheduler):
        """Running K8s Jobs -> added to _in_flight with new dispatch_ids."""
        t1 = _make_task("t1")
        t2 = _make_task("t2", model_fqn="model_b")
        scheduler.store_run("run1", [t1, t2])
        scheduler.claim_tasks("run1", ["t1"], "job-a")
        scheduler.claim_tasks("run1", ["t2"], "job-b")

        d1 = uuid4().hex
        d2 = uuid4().hex
        dispatcher = MockReconcileDispatcher(
            discovered={
                d1: ("job-a", ["t1"], False),
                d2: ("job-b", ["t2"], False),
            }
        )
        runner = _make_runner(scheduler, dispatcher)

        runner._reconcile_k8s_jobs()

        assert len(runner._in_flight) == 2
        all_task_ids = set()
        for tasks in runner._in_flight.values():
            for t in tasks:
                all_task_ids.add(t.task_id)
        assert all_task_ids == {"t1", "t2"}

    def test_processes_completed_jobs(self, backend, scheduler):
        """Completed K8s Job -> results processed, task marked succeeded."""
        t1 = _make_task("t1")
        scheduler.store_run("run1", [t1])
        scheduler.claim_tasks("run1", ["t1"], "job-a")

        d1 = uuid4().hex
        dispatcher = MockReconcileDispatcher(
            discovered={d1: ("job-a", ["t1"], True)},
            poll_results={
                d1: DispatchStatus(
                    dispatch_id=d1,
                    is_complete=True,
                    results={"t1": TaskResult(task_id="t1", status="succeeded", duration_ms=500)},
                )
            },
        )
        events = EventCapture()
        runner = _make_runner(scheduler, dispatcher, events)

        runner._reconcile_k8s_jobs()

        tasks = backend.get_task_states("run1")
        assert tasks[0].state == TaskState.SUCCEEDED

        completed = [e for e in events.events if e.event_type == "task.completed"]
        assert len(completed) == 1

        assert len(runner._in_flight) == 0

    def test_completed_job_no_logs(self, backend, scheduler):
        """Completed Job but no results -> tasks marked FAILED."""
        t1 = _make_task("t1")
        scheduler.store_run("run1", [t1])
        scheduler.claim_tasks("run1", ["t1"], "job-a")

        d1 = uuid4().hex
        dispatcher = MockReconcileDispatcher(
            discovered={d1: ("job-a", ["t1"], True)},
            poll_results={
                d1: DispatchStatus(
                    dispatch_id=d1,
                    is_complete=True,
                    results={},
                )
            },
        )
        events = EventCapture()
        runner = _make_runner(scheduler, dispatcher, events)

        runner._reconcile_k8s_jobs()

        tasks = backend.get_task_states("run1")
        assert tasks[0].state == TaskState.FAILED
        assert "No result received" in tasks[0].error_message

    def test_live_job_with_only_terminal_tasks_is_waited_for_without_tasks(
        self, backend, scheduler
    ):
        """A Job that is still running is waited for even when state has
        nothing left to record against it; planning beside it could run its
        intervals a second time."""
        t1 = _make_task("t1")
        scheduler.store_run("run1", [t1])
        scheduler.claim_tasks("run1", ["t1"], "job-a")
        result = TaskResult(task_id="t1", status="succeeded")
        scheduler.mark_succeeded("run1", "t1", result)

        d1 = uuid4().hex
        dispatcher = MockReconcileDispatcher(
            discovered={d1: ("job-a", ["t1"], False)}
        )
        runner = _make_runner(scheduler, dispatcher)

        runner._reconcile_k8s_jobs()

        assert runner._in_flight == {d1: []}

    def test_task_ids_not_in_db(self, backend, scheduler):
        """K8s annotation has task_id not in DB -> those are skipped."""
        t1 = _make_task("t1")
        scheduler.store_run("run1", [t1])
        scheduler.claim_tasks("run1", ["t1"], "job-a")

        d1 = uuid4().hex
        dispatcher = MockReconcileDispatcher(
            discovered={d1: ("job-a", ["t1", "nonexistent"], False)}
        )
        runner = _make_runner(scheduler, dispatcher)

        runner._reconcile_k8s_jobs()

        assert len(runner._in_flight) == 1
        tasks = list(runner._in_flight.values())[0]
        assert len(tasks) == 1
        assert tasks[0].task_id == "t1"

    def test_summary_event_emitted(self, backend, scheduler):
        """Non-empty reconciliation emits daemon.reconciled event."""
        t1 = _make_task("t1")
        t2 = _make_task("t2", model_fqn="model_b")
        scheduler.store_run("run1", [t1, t2])
        scheduler.claim_tasks("run1", ["t1"], "job-a")
        scheduler.claim_tasks("run1", ["t2"], "job-b")

        d1, d2 = uuid4().hex, uuid4().hex
        dispatcher = MockReconcileDispatcher(
            discovered={
                d1: ("job-a", ["t1"], False),
                d2: ("job-b", ["t2"], True),
            },
            poll_results={
                d2: DispatchStatus(
                    dispatch_id=d2,
                    is_complete=True,
                    results={"t2": TaskResult(task_id="t2", status="succeeded")},
                )
            },
        )
        events = EventCapture()
        runner = _make_runner(scheduler, dispatcher, events)

        runner._reconcile_k8s_jobs()

        reconciled = [e for e in events.events if e.event_type == "daemon.reconciled"]
        assert len(reconciled) == 1
        assert reconciled[0].data.summary["jobs_running"] == 1
        assert reconciled[0].data.summary["jobs_completed"] == 1
        assert reconciled[0].data.summary["jobs_completed_processed"] == 1

    def test_empty_reconciliation_no_event(self, backend, scheduler):
        """Empty reconciliation -> no daemon.reconciled event."""
        dispatcher = MockReconcileDispatcher(discovered={})
        events = EventCapture()
        runner = _make_runner(scheduler, dispatcher, events)

        runner._reconcile_k8s_jobs()

        reconciled = [e for e in events.events if e.event_type == "daemon.reconciled"]
        assert len(reconciled) == 0

    def test_no_reconcile_method_skips(self, scheduler):
        """Dispatcher without reconcile() method -> silently skips."""
        class BasicDispatcher:
            def dispatch(self, tasks, run_id, config, **kwargs):
                return "x"
            def poll(self, dispatch_id):
                raise NotImplementedError
            def cancel(self, dispatch_id):
                pass

        events = EventCapture()
        runner = _make_runner(scheduler, BasicDispatcher(), events)

        runner._reconcile_k8s_jobs()

        assert len(events.events) == 0
        assert len(runner._in_flight) == 0
