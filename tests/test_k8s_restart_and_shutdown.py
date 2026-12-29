"""Scheduler shutdown, restart and rejected-Job behaviour in k8s dispatch mode.

A fake "cluster" outlives the Runner so a restart can be simulated: the Jobs a
first scheduler created are still there for the second one to find.
"""

import signal
import threading
import time
from uuid import uuid4

import pytest

from dagctl._state.sqlite import SQLiteBackend
from dagctl.config import ExecutorConfig
from dagctl.dispatcher import DispatchRejectedError, DispatchStatus
from dagctl.models import IntervalTask, TaskResult, TaskState, make_task_id
from dagctl.runner import Runner
from dagctl.scheduler import DependencyScheduler

MODEL = '"db"."schema"."orders"'


class FakeCluster:
    def __init__(self):
        self.jobs: dict[str, dict] = {}
        self.created: list[str] = []
        self.deleted: list[str] = []

    def finish(self, job_name: str, status: str = "succeeded") -> None:
        job = self.jobs[job_name]
        job["results"] = {
            tid: TaskResult(task_id=tid, status=status) for tid in job["task_ids"]
        }
        job["complete"] = True


class FakeK8sDispatcher:
    """Same surface as K8sDispatcher, backed by a FakeCluster."""

    def __init__(self, cluster: FakeCluster, reject_with: str | None = None):
        self._cluster = cluster
        self._dispatches: dict[str, str] = {}
        self._reject_with = reject_with
        self.dispatch_calls = 0

    def dispatch(self, tasks, run_id, config, *, job_name=None):
        self.dispatch_calls += 1
        if self._reject_with:
            raise DispatchRejectedError(self._reject_with)
        job_name = job_name or f"dagctl-{uuid4().hex[:8]}"
        self._cluster.jobs[job_name] = {
            "task_ids": [t.task_id for t in tasks], "complete": False, "results": {},
        }
        self._cluster.created.append(job_name)
        dispatch_id = uuid4().hex
        self._dispatches[dispatch_id] = job_name
        return dispatch_id

    def poll(self, dispatch_id):
        job = self._cluster.jobs[self._dispatches[dispatch_id]]
        if not job["complete"]:
            return DispatchStatus(dispatch_id=dispatch_id, is_complete=False)
        return DispatchStatus(dispatch_id=dispatch_id, is_complete=True, results=job["results"])

    def cancel(self, dispatch_id):
        job_name = self._dispatches.pop(dispatch_id, None)
        if job_name and job_name in self._cluster.jobs:
            del self._cluster.jobs[job_name]
            self._cluster.deleted.append(job_name)

    def reconcile(self):
        tracked = set(self._dispatches.values())
        discovered = {}
        for job_name, job in self._cluster.jobs.items():
            if job_name in tracked:
                continue
            dispatch_id = uuid4().hex
            self._dispatches[dispatch_id] = job_name
            discovered[dispatch_id] = (job_name, list(job["task_ids"]), job["complete"])
        return discovered

    def check_job_alive(self, job_name):
        job = self._cluster.jobs.get(job_name)
        if job is None:
            return "not_found"
        return "completed" if job["complete"] else "running"


class Executor:
    """Reports the interval as missing until told it has been filled."""

    def __init__(self):
        self.missing = True
        self.check_calls = 0

    def check_intervals(self, project_path, environment):
        self.check_calls += 1
        if not self.missing:
            return []
        return [
            IntervalTask(
                task_id=make_task_id(MODEL, 0, 3_600_000), run_id="", model_fqn=MODEL,
                interval_start_ms=0, interval_end_ms=3_600_000,
                state=TaskState.PENDING, dependencies=frozenset(),
            )
        ]

    def execute(self, task, project_path, environment):
        raise AssertionError("k8s mode never executes in the scheduler process")


class Events:
    def __init__(self):
        self.events = []

    def on_event(self, event):
        self.events.append(event)

    def of(self, event_type):
        return [e for e in self.events if e.event_type == event_type]


@pytest.fixture
def backend(tmp_path):
    db = SQLiteBackend(tmp_path / "state.db")
    yield db
    db.close()


def _runner(backend, dispatcher, executor, events=None, max_retries=0):
    config = ExecutorConfig(
        project_path=".", environment="prod", dispatch_mode="k8s",
        heartbeat_interval_seconds=1, max_retries=max_retries,
    )
    return Runner(
        executor=executor, scheduler=DependencyScheduler(backend),
        event_handler=events or Events(), config=config, dispatcher=dispatcher,
    )


def _start_cycle(runner) -> threading.Thread:
    runner.enable()
    thread = threading.Thread(target=runner.run_once_k8s, daemon=True)
    thread.start()
    return thread


def _wait_for(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError("condition not reached in time")


def _join(thread, timeout=20.0):
    thread.join(timeout)
    assert not thread.is_alive(), "scheduler cycle did not stop"


def test_sigterm_leaves_running_jobs_alone(backend):
    cluster = FakeCluster()
    runner = _runner(backend, FakeK8sDispatcher(cluster), Executor())
    cycle = _start_cycle(runner)
    _wait_for(lambda: len(cluster.jobs) == 1)

    runner._handle_sigint(signal.SIGTERM, None)
    _join(cycle)

    assert cluster.deleted == []
    assert len(cluster.jobs) == 1


def test_sigint_cancels_running_jobs(backend):
    cluster = FakeCluster()
    runner = _runner(backend, FakeK8sDispatcher(cluster), Executor())
    cycle = _start_cycle(runner)
    _wait_for(lambda: len(cluster.jobs) == 1)

    runner._handle_sigint(signal.SIGINT, None)
    _join(cycle)

    assert cluster.deleted == cluster.created
    assert cluster.jobs == {}


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
def test_signal_handler_does_not_need_the_in_flight_lock(backend, signum):
    """The handler runs on the main thread, which may already hold the lock."""
    runner = _runner(backend, FakeK8sDispatcher(FakeCluster()), Executor())
    runner.enable()
    done = threading.Event()

    def handle_while_locked():
        with runner._in_flight_lock:
            runner._handle_sigint(signum, None)
        done.set()

    threading.Thread(target=handle_while_locked, daemon=True).start()

    assert done.wait(5), "signal handler blocked on _in_flight_lock"
    assert not runner._running.is_set()


def test_restart_waits_for_surviving_job_instead_of_running_the_interval_twice(backend):
    cluster = FakeCluster()
    executor = Executor()

    first = _runner(backend, FakeK8sDispatcher(cluster), executor)
    cycle = _start_cycle(first)
    _wait_for(lambda: len(cluster.jobs) == 1)
    first._handle_sigint(signal.SIGTERM, None)  # rollout: old scheduler goes away
    _join(cycle)
    (job_name,) = cluster.jobs
    checks_before_restart = executor.check_calls

    events = Events()
    second = _runner(backend, FakeK8sDispatcher(cluster), executor, events=events)
    cycle = _start_cycle(second)
    time.sleep(3)  # long enough for a cycle that did not wait to plan and dispatch

    assert cluster.created == [job_name], "a second Job was created for the same interval"
    assert executor.check_calls == checks_before_restart, "planned while the old Job ran"

    executor.missing = False  # the surviving Job fills the interval
    cluster.finish(job_name)
    _join(cycle)

    assert cluster.created == [job_name]
    assert executor.check_calls == checks_before_restart + 1
    (task,) = backend.get_tasks_by_ids(cluster.jobs[job_name]["task_ids"])
    assert task.state == TaskState.SUCCEEDED
    assert len(events.of("task.completed")) == 1


def test_restart_records_failure_of_surviving_job_then_replans(backend):
    cluster = FakeCluster()
    executor = Executor()
    first = _runner(backend, FakeK8sDispatcher(cluster), executor)
    cycle = _start_cycle(first)
    _wait_for(lambda: len(cluster.jobs) == 1)
    first._handle_sigint(signal.SIGTERM, None)
    _join(cycle)
    (old_job,) = cluster.jobs
    cluster.finish(old_job, status="failed")

    events = Events()
    second = _runner(backend, FakeK8sDispatcher(cluster), executor, events=events)
    cycle = _start_cycle(second)
    _wait_for(lambda: len(cluster.created) == 2)  # interval still missing: run it again

    assert len(events.of("task.failed")) == 1
    second._handle_sigint(signal.SIGTERM, None)
    _join(cycle)


def test_rejected_job_fails_the_task_with_the_reason_instead_of_retrying_forever(backend):
    events = Events()
    dispatcher = FakeK8sDispatcher(
        FakeCluster(), reject_with="Kubernetes rejected Job 'j' (HTTP 422): bad label"
    )
    runner = _runner(backend, dispatcher, Executor(), events=events, max_retries=2)
    runner.enable()

    result = runner.run_once_k8s()

    assert result.status == "failed"
    assert dispatcher.dispatch_calls == 3  # first attempt + max_retries, then stop
    (failed,) = events.of("task.failed")
    assert "HTTP 422" in failed.data.error_message
    assert events.of("task.started") == []


# ---------------------------------------------------------------------------
# Restart cases where the surviving Job is not the simple "never failed" one
# ---------------------------------------------------------------------------


def _retried_task_running_as(backend, cluster, *, first_listed: str):
    """One task whose first attempt (job-a) failed and whose retry (job-b) is
    running. The failed Job is still in the cluster, as it is until its TTL."""
    scheduler = DependencyScheduler(backend)
    task = IntervalTask(
        task_id="task-1", run_id="old-run", model_fqn=MODEL,
        interval_start_ms=0, interval_end_ms=3_600_000,
        state=TaskState.PENDING, dependencies=frozenset(), max_retries=3,
    )
    scheduler.store_run("old-run", [task])
    scheduler.claim_tasks("old-run", ["task-1"], "job-a")
    assert scheduler.mark_failed(
        "old-run", "task-1", TaskResult(task_id="task-1", status="failed")
    ) is True
    scheduler.claim_tasks("old-run", ["task-1"], "job-b")

    failed = {
        "task_ids": ["task-1"], "complete": True,
        "results": {"task-1": TaskResult(task_id="task-1", status="failed")},
    }
    running = {"task_ids": ["task-1"], "complete": False, "results": {}}
    order = [("job-a", failed), ("job-b", running)]
    if first_listed == "job-b":
        order.reverse()
    cluster.jobs.update(order)


@pytest.mark.parametrize("first_listed", ["job-a", "job-b"])
def test_restart_during_a_retry_waits_for_the_retry_and_keeps_its_result(backend, first_listed):
    cluster = FakeCluster()
    _retried_task_running_as(backend, cluster, first_listed=first_listed)
    executor = Executor()

    runner = _runner(backend, FakeK8sDispatcher(cluster), executor)
    cycle = _start_cycle(runner)
    time.sleep(3)

    assert cluster.created == [], "the interval was started again beside its running retry"
    assert executor.check_calls == 0
    (task,) = backend.get_tasks_by_ids(["task-1"])
    assert task.state == TaskState.RUNNING and task.job_name == "job-b"

    executor.missing = False
    cluster.finish("job-b")
    _join(cycle)

    (task,) = backend.get_tasks_by_ids(["task-1"])
    assert task.state == TaskState.SUCCEEDED
    assert cluster.created == []


def test_restart_with_a_lost_state_database_still_waits_for_live_jobs(backend):
    cluster = FakeCluster()
    cluster.jobs["dagctl-survivor"] = {
        "task_ids": ["unknown-to-this-database"], "complete": False, "results": {},
    }
    executor = Executor()

    runner = _runner(backend, FakeK8sDispatcher(cluster), executor)
    cycle = _start_cycle(runner)
    time.sleep(3)

    assert cluster.created == [], "planned over a live Job it had no record of"
    assert executor.check_calls == 0

    executor.missing = False
    cluster.finish("dagctl-survivor")
    _join(cycle)

    assert executor.check_calls == 1
    assert cluster.created == []


def test_finished_jobs_with_no_record_do_not_hold_up_planning(backend):
    cluster = FakeCluster()
    cluster.jobs["dagctl-old"] = {"task_ids": ["gone"], "complete": True, "results": {}}
    executor = Executor()
    executor.missing = False
    runner = _runner(backend, FakeK8sDispatcher(cluster), executor)
    runner.enable()

    assert runner.run_once_k8s().status == "idle"
    assert executor.check_calls == 1


def test_failed_job_listing_stops_the_cycle_before_anything_is_planned(backend):
    class ListFails(FakeK8sDispatcher):
        def reconcile(self):
            raise RuntimeError("503 from the API server")

    cluster = FakeCluster()
    executor = Executor()
    runner = _runner(backend, ListFails(cluster), executor)
    runner.enable()

    with pytest.raises(RuntimeError, match="503"):
        runner.run_once_k8s()

    assert executor.check_calls == 0
    assert cluster.created == []


def test_sigint_while_waiting_for_surviving_jobs_cancels_them(backend):
    cluster = FakeCluster()
    executor = Executor()
    first = _runner(backend, FakeK8sDispatcher(cluster), executor)
    cycle = _start_cycle(first)
    _wait_for(lambda: len(cluster.jobs) == 1)
    first._handle_sigint(signal.SIGTERM, None)
    _join(cycle)

    second = _runner(backend, FakeK8sDispatcher(cluster), executor)
    cycle = _start_cycle(second)
    time.sleep(1)
    second._handle_sigint(signal.SIGINT, None)
    _join(cycle)

    assert cluster.jobs == {}
    assert cluster.deleted == cluster.created


def test_stopped_run_is_reported_as_interrupted_not_completed(backend):
    cluster = FakeCluster()
    events = Events()
    runner = _runner(backend, FakeK8sDispatcher(cluster), Executor(), events=events)
    cycle = _start_cycle(runner)
    _wait_for(lambda: len(cluster.jobs) == 1)

    runner._handle_sigint(signal.SIGTERM, None)
    _join(cycle)

    (completed,) = events.of("run.completed")
    assert completed.data.status == "interrupted"


def test_stop_requested_during_interval_check_records_no_run(backend):
    events = Events()
    cluster = FakeCluster()

    class StopsDuringCheck(Executor):
        def check_intervals(self, project_path, environment):
            tasks = super().check_intervals(project_path, environment)
            runner._handle_sigint(signal.SIGTERM, None)
            return tasks

    runner = _runner(backend, FakeK8sDispatcher(cluster), StopsDuringCheck(), events=events)
    runner.enable()

    assert runner.run_once_k8s().status == "idle"
    assert events.of("run.started") == []
    assert cluster.created == []


def test_liveness_is_reported_before_the_long_interval_check_and_while_draining(backend):
    class Health:
        def __init__(self):
            self.touches = 0

        def touch(self):
            self.touches += 1

        def update_heartbeat(self):
            pass

    health = Health()
    seen_at_check = []

    class Recording(Executor):
        def check_intervals(self, project_path, environment):
            seen_at_check.append(health.touches)
            self.missing = False
            return super().check_intervals(project_path, environment)

    cluster = FakeCluster()
    cluster.jobs["dagctl-survivor"] = {"task_ids": ["x"], "complete": False, "results": {}}
    runner = _runner(backend, FakeK8sDispatcher(cluster), Recording())
    runner._health_state = health
    cycle = _start_cycle(runner)
    time.sleep(3)
    touches_while_draining = health.touches
    cluster.finish("dagctl-survivor")
    _join(cycle)

    assert touches_while_draining >= 2, "no liveness progress while waiting for Jobs"
    assert seen_at_check and seen_at_check[0] > touches_while_draining - 1
    assert health.touches > seen_at_check[0], "no liveness progress after the check"
