"""Integration tests for Runner leader election + health integration.

Tests cover:
- Leadership wait gate before run_once_k8s() is called
- Loop exit on leadership loss (and heartbeat thread cleanup)
- Run without leader election
- Health heartbeat updated inside run_once_k8s() poll loop
- first_cycle_completed set after a completed cycle
- Heartbeat thread stops after run_once_k8s() returns

All tests mock LeaderElector and HealthServer at the module level to avoid
requiring a live Kubernetes cluster. HealthState is used directly (real object)
for tests 4–6 since it has no external dependencies.
"""

import threading
import time
from unittest.mock import MagicMock, patch

import pytest

from dagctl._health import HealthState
from dagctl._state.sqlite import SQLiteBackend
from dagctl.config import ExecutorConfig
from dagctl.dispatcher import InProcessDispatcher
from dagctl.events import NullEventHandler
from dagctl.models import (
    DAGInfo,
    IntervalTask,
    TaskResult,
    TaskState,
    make_task_id,
)
from dagctl.runner import Runner
from dagctl.scheduler import DependencyScheduler


# ---------------------------------------------------------------------------
# Shared helpers (mirrors test_runner_dispatcher.py style exactly)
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


@pytest.fixture
def backend(tmp_path):
    db = SQLiteBackend(tmp_path / "runner_leader_test.db")
    yield db
    db.close()


@pytest.fixture
def scheduler(backend):
    return DependencyScheduler(backend)


def _k8s_config(**overrides) -> ExecutorConfig:
    """Return a minimal k8s-mode ExecutorConfig suitable for leader tests.

    heartbeat_interval_seconds=1 so the heartbeat thread wakes quickly when
    _cycle_active is set to False, keeping test run times reasonable.
    """
    defaults = dict(
        project_path=".",
        environment="dev",
        dispatch_mode="k8s",
        heartbeat_interval_seconds=1,
        poll_interval_seconds=1,
        leader_lease_duration_seconds=30,
        leader_retry_period_seconds=1,
    )
    defaults.update(overrides)
    return ExecutorConfig(**defaults)


def _make_mock_health_server() -> MagicMock:
    """Return a HealthServer mock whose start/stop do nothing."""
    srv = MagicMock()
    srv.start.return_value = None
    srv.stop.return_value = None
    return srv


# ---------------------------------------------------------------------------
# Test 1 — run() waits for leadership before dispatching work
# ---------------------------------------------------------------------------


class TestRunWaitsForLeadership:
    def test_run_waits_for_leadership(self, scheduler):
        """run_once_k8s() must NOT be called until the elector is_leader is True.

        Strategy:
        - Mock LeaderElector so is_leader starts False, flips True after a delay.
        - Run run() on a background thread.
        - Assert run_once_k8s was not called while is_leader was still False.
        - Flip is_leader, then set _running=False to let the loop exit.
        """
        task_a = _make_interval_task("model_a", 0, 1000)
        executor = MockExecutor(interval_tasks=[task_a], default_status="succeeded")
        config = _k8s_config(leader_election_enabled=True)
        dispatcher = InProcessDispatcher(executor)

        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
            dispatcher=dispatcher,
        )

        # Track calls to run_once_k8s
        calls_before_leader = []
        original_run_once_k8s = runner.run_once_k8s

        mock_elector = MagicMock()
        mock_elector.is_leader = False
        mock_elector._retry_period = 0.05
        mock_elector.start.return_value = None
        mock_elector.stop.return_value = None
        # on_stopped_leading: store the callback so we can inspect it, but don't fire it
        stopped_leading_callback = []
        mock_elector.on_stopped_leading.side_effect = lambda cb: stopped_leading_callback.append(cb)

        def patched_run_once_k8s():
            # Record whether elector was leader when this was called
            calls_before_leader.append(mock_elector.is_leader)
            runner._running.clear()  # stop after first call
            return original_run_once_k8s()

        mock_health_server = _make_mock_health_server()

        with patch("dagctl._leader.LeaderElector", return_value=mock_elector), \
             patch("dagctl._health.HealthServer", return_value=mock_health_server), \
             patch("dagctl.runner.signal"):

            runner.run_once_k8s = patched_run_once_k8s

            # Run in a background thread so we can control timing from here
            t = threading.Thread(target=runner.run, daemon=True)
            t.start()

            # Give the wait loop time to spin a couple times while not leader
            time.sleep(0.15)

            # run_once_k8s should NOT have been called yet
            assert calls_before_leader == [], (
                "run_once_k8s was called before leadership was acquired"
            )

            # Now promote to leader
            mock_elector.is_leader = True

            # Give run() time to detect the leadership and call run_once_k8s
            t.join(timeout=5.0)
            assert not t.is_alive(), "run() thread did not exit within 5 s"

        # run_once_k8s was called exactly once, and is_leader was True at that point
        assert len(calls_before_leader) == 1
        assert calls_before_leader[0] is True


# ---------------------------------------------------------------------------
# Test 2 — run() stops cleanly on leadership loss; heartbeat thread not alive
# ---------------------------------------------------------------------------


class TestRunStopsOnLeadershipLoss:
    def test_run_stops_on_leadership_loss(self, scheduler):
        """When on_stopped_leading fires (_running=False), the loop exits and
        the heartbeat thread (from run_once_k8s) is not alive after exit.
        """
        task_a = _make_interval_task("model_a", 0, 1000)
        executor = MockExecutor(interval_tasks=[task_a], default_status="succeeded")
        config = _k8s_config(leader_election_enabled=True)
        dispatcher = InProcessDispatcher(executor)

        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
            dispatcher=dispatcher,
        )

        mock_elector = MagicMock()
        mock_elector.is_leader = True  # starts as leader
        mock_elector._retry_period = 0.05
        mock_elector.start.return_value = None
        mock_elector.stop.return_value = None

        stopped_leading_callbacks = []
        mock_elector.on_stopped_leading.side_effect = (
            lambda cb: stopped_leading_callbacks.append(cb)
        )

        captured_heartbeat_thread: list[threading.Thread] = []
        original_start_heartbeat = runner._start_heartbeat

        def patched_start_heartbeat():
            ht = original_start_heartbeat()
            captured_heartbeat_thread.append(ht)
            return ht

        mock_health_server = _make_mock_health_server()

        with patch("dagctl._leader.LeaderElector", return_value=mock_elector), \
             patch("dagctl._health.HealthServer", return_value=mock_health_server), \
             patch("dagctl.runner.signal"):

            runner._start_heartbeat = patched_start_heartbeat

            t = threading.Thread(target=runner.run, daemon=True)
            t.start()

            # Wait until run_once_k8s has been entered (heartbeat thread starts)
            deadline = time.monotonic() + 5.0
            while not captured_heartbeat_thread and time.monotonic() < deadline:
                time.sleep(0.05)

            assert captured_heartbeat_thread, "heartbeat thread never started"

            # Simulate leadership loss: fire the on_stopped_leading callback
            # which sets runner._running = False
            assert stopped_leading_callbacks, "on_stopped_leading never registered"
            for cb in stopped_leading_callbacks:
                cb()
            # Also drop is_leader so the loop condition check breaks
            mock_elector.is_leader = False

            t.join(timeout=10.0)
            assert not t.is_alive(), "run() thread did not exit after leadership loss"

        # The heartbeat thread must have stopped because _cycle_active was cleared
        ht = captured_heartbeat_thread[0]
        # Allow the daemon thread a moment to observe the flag
        ht.join(timeout=5.0)
        assert not ht.is_alive(), (
            "Heartbeat thread still alive after run_once_k8s() returned — "
            "_cycle_active flag may not be working correctly"
        )


# ---------------------------------------------------------------------------
# Test 3 — run() without leader election runs immediately
# ---------------------------------------------------------------------------


class TestRunWithoutLeaderElection:
    def test_run_without_leader_election(self, scheduler):
        """With leader_election_enabled=False, run() must not instantiate a
        LeaderElector and must call run_once() (in-process dispatch mode here)
        and exit cleanly when _running is set to False.
        """
        executor = MockExecutor(interval_tasks=[], default_status="succeeded")
        config = ExecutorConfig(
            project_path=".",
            environment="dev",
            dispatch_mode="in-process",
            poll_interval_seconds=1,
            leader_election_enabled=False,
            leader_lease_duration_seconds=30,
        )

        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
        )

        elector_constructor_calls = []

        run_once_calls = []
        original_run_once = runner.run_once

        def patched_run_once():
            run_once_calls.append(True)
            runner._running.clear()  # stop after first call
            return original_run_once()

        mock_health_server = _make_mock_health_server()

        with patch("dagctl._leader.LeaderElector") as mock_elector_cls, \
             patch("dagctl._health.HealthServer", return_value=mock_health_server), \
             patch("dagctl.runner.signal"):

            runner.run_once = patched_run_once

            t = threading.Thread(target=runner.run, daemon=True)
            t.start()
            t.join(timeout=5.0)

            assert not t.is_alive(), "run() did not exit within 5 s"
            # LeaderElector must never have been constructed
            mock_elector_cls.assert_not_called()

        assert len(run_once_calls) >= 1, "run_once() was never called"


# ---------------------------------------------------------------------------
# Test 4 — health heartbeat updated inside run_once_k8s() poll loop
# ---------------------------------------------------------------------------


class TestHealthHeartbeatUpdatedInPollLoop:
    def test_health_heartbeat_updated_in_poll_loop(self, scheduler):
        """After run_once_k8s() returns, _health_state.last_heartbeat_at must be set.

        Sets runner._health_state directly to a real HealthState so we can
        inspect it after the method returns.
        """
        task_a = _make_interval_task("model_a", 0, 1000)
        executor = MockExecutor(interval_tasks=[task_a], default_status="succeeded")
        config = _k8s_config()
        dispatcher = InProcessDispatcher(executor)

        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
            dispatcher=dispatcher,
        )
        runner._running.set()

        health_state = HealthState(poll_interval_seconds=60)
        assert health_state.last_heartbeat_at is None

        runner._health_state = health_state

        result = runner.run_once_k8s()

        assert result.status == "completed"
        assert health_state.last_heartbeat_at is not None, (
            "last_heartbeat_at was not updated — "
            "_health_state.update_heartbeat() not called in poll loop"
        )


# ---------------------------------------------------------------------------
# Test 5 — health state marks first_cycle_completed after a run
# ---------------------------------------------------------------------------


class TestHealthStateMarksFirstCycle:
    def test_health_state_marks_first_cycle(self, scheduler):
        """After run_once_k8s() completes a run, first_cycle_completed must be True.

        This is set by update_heartbeat(), which sets both last_heartbeat_at and
        first_cycle_completed.
        """
        task_a = _make_interval_task("model_a", 0, 1000)
        executor = MockExecutor(interval_tasks=[task_a], default_status="succeeded")
        config = _k8s_config()
        dispatcher = InProcessDispatcher(executor)

        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
            dispatcher=dispatcher,
        )
        runner._running.set()

        health_state = HealthState(poll_interval_seconds=60)
        assert health_state.first_cycle_completed is False

        runner._health_state = health_state

        result = runner.run_once_k8s()

        assert result.status == "completed"
        assert health_state.first_cycle_completed is True, (
            "first_cycle_completed was not set — update_heartbeat() not called"
        )


# ---------------------------------------------------------------------------
# Test 6 — heartbeat thread stops after run_once_k8s() returns
# ---------------------------------------------------------------------------


class TestHeartbeatThreadStopsOnCycleExit:
    def test_heartbeat_thread_stops_on_cycle_exit(self, scheduler):
        """The heartbeat daemon thread started by run_once_k8s() must not be alive
        after the method returns normally. This validates _cycle_active is set to
        False in the finally block.
        """
        task_a = _make_interval_task("model_a", 0, 1000)
        executor = MockExecutor(interval_tasks=[task_a], default_status="succeeded")
        config = _k8s_config()
        dispatcher = InProcessDispatcher(executor)

        runner = Runner(
            executor=executor,
            scheduler=scheduler,
            event_handler=NullEventHandler(),
            config=config,
            dispatcher=dispatcher,
        )
        runner._running.set()

        # Intercept _start_heartbeat to capture the thread reference
        captured: list[threading.Thread] = []
        original_start = runner._start_heartbeat

        def patched_start_heartbeat():
            ht = original_start()
            captured.append(ht)
            return ht

        runner._start_heartbeat = patched_start_heartbeat

        result = runner.run_once_k8s()

        assert result.status == "completed"
        assert captured, "heartbeat thread was never started"

        ht = captured[0]
        # The finally block sets _cycle_active=False and calls join(timeout=5).
        # By the time run_once_k8s() returns the thread should already be done.
        # Give it a brief moment to observe the flag if it hasn't yet.
        ht.join(timeout=2.0)
        assert not ht.is_alive(), (
            "Heartbeat thread is still alive after run_once_k8s() returned — "
            "_cycle_active flag in finally block may be broken"
        )
