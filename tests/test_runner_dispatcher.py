"""Tests for Runner's dispatcher abstraction and _process_results."""

import pytest

from dagctl._state.sqlite import SQLiteBackend
from dagctl.config import ExecutorConfig
from dagctl.dispatcher import InProcessDispatcher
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
    def __init__(
        self,
        interval_tasks: list[IntervalTask],
        execute_results: dict[str, TaskResult] | None = None,
        default_status: str = "succeeded",
    ) -> None:
        self._interval_tasks = interval_tasks
        self._execute_results = execute_results or {}
        self._default_status = default_status

    def check_intervals(self, project_path: str, environment: str) -> list[IntervalTask]:
        return self._interval_tasks

    def execute(
        self, task: IntervalTask, project_path: str, environment: str
    ) -> TaskResult:
        if task.model_fqn in self._execute_results:
            r = self._execute_results[task.model_fqn]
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
            status=self._default_status,
            duration_ms=100,
        )

    def get_dag(self, project_path: str, environment: str) -> DAGInfo:
        return DAGInfo(models=(), edges=())


class EventCapture:
    def __init__(self):
        self.events = []

    def on_event(self, event):
        self.events.append(event)


@pytest.fixture
def backend(tmp_path):
    db = SQLiteBackend(tmp_path / "runner_disp_test.db")
    yield db
    db.close()


@pytest.fixture
def scheduler(backend):
    return DependencyScheduler(backend)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestRunnerDefaultDispatcher:
    def test_default_dispatcher_is_in_process(self, scheduler):
        executor = MockExecutor(interval_tasks=[])
        config = ExecutorConfig(project_path=".", environment="dev")
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
        )

        assert isinstance(runner._dispatcher, InProcessDispatcher)

    def test_custom_dispatcher_used(self, scheduler):
        executor = MockExecutor(interval_tasks=[])
        config = ExecutorConfig(project_path=".", environment="dev")
        custom = InProcessDispatcher(executor)
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
            dispatcher=custom,
        )

        assert runner._dispatcher is custom


class TestRunnerInProcessPreserved:
    def test_run_once_still_works(self, scheduler):
        """Verify the in-process path via run_once is unchanged."""
        task_a = _make_interval_task("model_a", 0, 1000)
        task_b = _make_interval_task("model_b", 0, 1000)
        executor = MockExecutor(
            interval_tasks=[task_a, task_b], default_status="succeeded"
        )
        config = ExecutorConfig(project_path=".", environment="dev")
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
        )

        result = runner.run_once()

        assert result.status == "completed"
        assert result.summary.get("succeeded", 0) == 2


class TestProcessResults:
    def test_emits_completed_event(self, scheduler):
        executor = MockExecutor(interval_tasks=[])
        capture = EventCapture()
        config = ExecutorConfig(project_path=".", environment="dev")
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=capture,
            config=config,
        )

        task = IntervalTask(
            task_id="t1",
            run_id="run1",
            model_fqn="model_a",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.RUNNING,
            dependencies=frozenset(),
        )
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        results = {
            "t1": TaskResult(
                task_id="t1",
                status="succeeded",
                duration_ms=500,
                rows_processed=100,
            ),
        }

        runner._process_results("run1", [task], results)

        completed_events = [e for e in capture.events if e.event_type == "task.completed"]
        assert len(completed_events) == 1
        assert completed_events[0].data.duration_ms == 500
        assert completed_events[0].data.rows_processed == 100

    def test_emits_failed_event(self, scheduler):
        executor = MockExecutor(interval_tasks=[])
        capture = EventCapture()
        config = ExecutorConfig(project_path=".", environment="dev")
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=capture,
            config=config,
        )

        task = IntervalTask(
            task_id="t1",
            run_id="run1",
            model_fqn="model_a",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.RUNNING,
            dependencies=frozenset(),
            max_retries=0,
        )
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        results = {
            "t1": TaskResult(
                task_id="t1",
                status="failed",
                error_message="boom",
            ),
        }

        runner._process_results("run1", [task], results)

        failed_events = [e for e in capture.events if e.event_type == "task.failed"]
        assert len(failed_events) == 1
        assert failed_events[0].data.error_message == "boom"
        assert failed_events[0].data.will_retry is False

    def test_emits_retrying_event(self, scheduler):
        executor = MockExecutor(interval_tasks=[])
        capture = EventCapture()
        config = ExecutorConfig(project_path=".", environment="dev")
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=capture,
            config=config,
        )

        task = IntervalTask(
            task_id="t1",
            run_id="run1",
            model_fqn="model_a",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.RUNNING,
            dependencies=frozenset(),
            max_retries=3,
            attempt=0,
        )
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        results = {
            "t1": TaskResult(
                task_id="t1",
                status="failed",
                error_message="transient error",
            ),
        }

        runner._process_results("run1", [task], results)

        retrying_events = [e for e in capture.events if e.event_type == "task.retrying"]
        assert len(retrying_events) == 1
        assert retrying_events[0].data.will_retry is True
        assert retrying_events[0].data.error_message == "transient error"

    def test_missing_result_creates_failed(self, scheduler):
        executor = MockExecutor(interval_tasks=[])
        capture = EventCapture()
        config = ExecutorConfig(project_path=".", environment="dev")
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=capture,
            config=config,
        )

        task = IntervalTask(
            task_id="t1",
            run_id="run1",
            model_fqn="model_a",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.RUNNING,
            dependencies=frozenset(),
            max_retries=0,
        )
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        runner._process_results("run1", [task], {})

        failed_events = [e for e in capture.events if e.event_type == "task.failed"]
        assert len(failed_events) == 1
        assert "No result received" in failed_events[0].data.error_message

    def test_ignores_unknown_task_ids_in_results(self, scheduler):
        executor = MockExecutor(interval_tasks=[])
        capture = EventCapture()
        config = ExecutorConfig(project_path=".", environment="dev")
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=capture,
            config=config,
        )

        task = IntervalTask(
            task_id="t1",
            run_id="run1",
            model_fqn="model_a",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.RUNNING,
            dependencies=frozenset(),
        )
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        results = {
            "t1": TaskResult(task_id="t1", status="succeeded", duration_ms=100),
            "unknown_id": TaskResult(task_id="unknown_id", status="succeeded", duration_ms=50),
        }

        runner._process_results("run1", [task], results)

        completed_events = [e for e in capture.events if e.event_type == "task.completed"]
        assert len(completed_events) == 1


class TestProcessResultsIdempotent:
    """Calling _process_results twice with the same results must not emit duplicate events.

    This is critical for reconciliation replay: the daemon may crash after partially
    processing results, and on restart it re-processes the entire batch.
    """

    def test_succeeded_no_duplicate_events(self, scheduler):
        executor = MockExecutor(interval_tasks=[])
        capture = EventCapture()
        config = ExecutorConfig(project_path=".", environment="dev")
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=capture,
            config=config,
        )

        task = IntervalTask(
            task_id="t1",
            run_id="run1",
            model_fqn="model_a",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.RUNNING,
            dependencies=frozenset(),
        )
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        results = {
            "t1": TaskResult(task_id="t1", status="succeeded", duration_ms=500),
        }

        runner._process_results("run1", [task], results)
        runner._process_results("run1", [task], results)

        completed_events = [e for e in capture.events if e.event_type == "task.completed"]
        assert len(completed_events) == 1

    def test_failed_no_duplicate_events(self, scheduler):
        executor = MockExecutor(interval_tasks=[])
        capture = EventCapture()
        config = ExecutorConfig(project_path=".", environment="dev")
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=capture,
            config=config,
        )

        task = IntervalTask(
            task_id="t1",
            run_id="run1",
            model_fqn="model_a",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.RUNNING,
            dependencies=frozenset(),
            max_retries=0,
        )
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        results = {
            "t1": TaskResult(task_id="t1", status="failed", error_message="boom"),
        }

        runner._process_results("run1", [task], results)
        runner._process_results("run1", [task], results)

        failed_events = [e for e in capture.events if e.event_type == "task.failed"]
        assert len(failed_events) == 1

    def test_mark_succeeded_returns_bool(self, scheduler):
        task = IntervalTask(
            task_id="t1",
            run_id="run1",
            model_fqn="model_a",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.RUNNING,
            dependencies=frozenset(),
        )
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        result = TaskResult(task_id="t1", status="succeeded", duration_ms=100)
        first = scheduler.mark_succeeded("run1", "t1", result)
        second = scheduler.mark_succeeded("run1", "t1", result)

        assert first is True
        assert second is False

    def test_mark_failed_returns_none_on_cas_failure(self, scheduler):
        task = IntervalTask(
            task_id="t1",
            run_id="run1",
            model_fqn="model_a",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.RUNNING,
            dependencies=frozenset(),
            max_retries=0,
        )
        scheduler.store_run("run1", [task])
        scheduler.get_runnable_tasks("run1", limit=1)

        result = TaskResult(task_id="t1", status="failed", error_message="boom")
        first = scheduler.mark_failed("run1", "t1", result)
        second = scheduler.mark_failed("run1", "t1", result)

        assert first is False  # Transition applied, no retry
        assert second is None  # CAS failure, no transition


class TestRunOnceK8s:
    def test_run_once_k8s_executes_tasks_standalone(self, scheduler):
        """run_once_k8s() called directly (not through run()) must execute tasks."""
        task_a = _make_interval_task("model_a", 0, 1000)
        task_b = _make_interval_task("model_b", 0, 1000)
        executor = MockExecutor(
            interval_tasks=[task_a, task_b], default_status="succeeded"
        )
        config = ExecutorConfig(
            project_path=".",
            environment="dev",
            dispatch_mode="k8s",
            heartbeat_interval_seconds=300,
        )
        dispatcher = InProcessDispatcher(executor)
        capture = EventCapture()
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=capture,
            config=config,
            dispatcher=dispatcher,
        )
        runner._running.set()

        result = runner.run_once_k8s()

        assert result.status == "completed"
        assert result.summary.get("succeeded", 0) == 2

        started_events = [e for e in capture.events if e.event_type == "task.started"]
        completed_events = [e for e in capture.events if e.event_type == "task.completed"]
        assert len(started_events) == 2
        assert len(completed_events) == 2

    def test_run_once_k8s_idle_when_no_tasks(self, scheduler):
        executor = MockExecutor(interval_tasks=[])
        config = ExecutorConfig(
            project_path=".",
            environment="dev",
            dispatch_mode="k8s",
            heartbeat_interval_seconds=300,
        )
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
        )

        result = runner.run_once_k8s()

        assert result.status == "idle"

    def test_run_once_k8s_blocked_by_a_failed_task_ends_as_failed(self, scheduler):
        task_a = _make_interval_task("model_a", 0, 1000)
        task_b = _make_interval_task(
            "model_b", 0, 1000, deps=frozenset([task_a.task_id])
        )
        execute_results = {
            "model_a": TaskResult(
                task_id="placeholder",
                status="failed",
                error_message="fatal",
            )
        }
        executor = MockExecutor(
            interval_tasks=[task_a, task_b],
            execute_results=execute_results,
        )
        config = ExecutorConfig(
            project_path=".",
            environment="dev",
            dispatch_mode="k8s",
            heartbeat_interval_seconds=300,
        )
        dispatcher = InProcessDispatcher(executor)
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
            dispatcher=dispatcher,
        )
        runner._running.set()

        result = runner.run_once_k8s()

        assert result.status == "failed"
        assert result.summary == {"failed": 1, "pending": 1}


class TestDispatchFailureRollback:
    def test_dispatch_failure_reverts_and_no_started_events(self, backend, scheduler):
        """When dispatch() raises, tasks revert to PENDING and no task.started is emitted."""
        call_count = 0

        class FailOnceThenSucceed:
            """First dispatch call raises; second succeeds."""

            def __init__(self, inner):
                self._inner = inner

            def dispatch(self, tasks, run_id, config, **kwargs):
                nonlocal call_count
                call_count += 1
                if call_count == 1:
                    raise RuntimeError("K8s API unavailable")
                return self._inner.dispatch(tasks, run_id, config, **kwargs)

            def poll(self, dispatch_id):
                return self._inner.poll(dispatch_id)

            def cancel(self, dispatch_id):
                self._inner.cancel(dispatch_id)

        task_a = _make_interval_task("model_a", 0, 1000)
        executor = MockExecutor(
            interval_tasks=[task_a], default_status="succeeded"
        )
        config = ExecutorConfig(
            project_path=".",
            environment="dev",
            dispatch_mode="k8s",
            heartbeat_interval_seconds=300,
        )
        capture = EventCapture()
        inner_dispatcher = InProcessDispatcher(executor)
        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=capture,
            config=config,
            dispatcher=FailOnceThenSucceed(inner_dispatcher),
        )
        runner._running.set()

        result = runner.run_once_k8s()

        assert result.status == "completed"
        assert call_count == 2

        started_events = [e for e in capture.events if e.event_type == "task.started"]
        assert len(started_events) == 1

    def test_revert_to_pending_clears_job_fields(self, backend, scheduler):
        """Reverted tasks must have job_name, started_at, heartbeat_at cleared."""
        task = IntervalTask(
            task_id="t_rollback",
            run_id="run_rb",
            model_fqn="model_a",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.PENDING,
            dependencies=frozenset(),
        )
        scheduler.store_run("run_rb", [task])

        claimed = scheduler.claim_tasks("run_rb", ["t_rollback"], "dagctl-fake")
        assert len(claimed) == 1
        assert claimed[0].job_name == "dagctl-fake"
        assert claimed[0].started_at is not None

        scheduler.revert_to_pending(["t_rollback"])

        tasks = backend.get_task_states("run_rb")
        reverted = tasks[0]
        assert reverted.state == TaskState.PENDING
        assert reverted.job_name is None
        assert reverted.started_at is None
        assert reverted.heartbeat_at is None
