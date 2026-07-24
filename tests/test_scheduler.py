"""Tests for DependencyScheduler."""

import pytest

from dagctl._state.sqlite import SQLiteBackend
from dagctl.models import IntervalTask, TaskResult, TaskState, make_task_id
from dagctl.scheduler import DependencyScheduler


@pytest.fixture
def backend(tmp_path):
    db = SQLiteBackend(tmp_path / "scheduler_test.db")
    yield db
    db.close()


@pytest.fixture
def scheduler(backend):
    return DependencyScheduler(backend)


def _make_task(
    model: str,
    start: int,
    end: int,
    run_id: str = "run-1",
    deps: frozenset[str] | None = None,
    max_retries: int = 3,
) -> IntervalTask:
    return IntervalTask(
        task_id=make_task_id(model, start, end),
        run_id=run_id,
        model_fqn=model,
        interval_start_ms=start,
        interval_end_ms=end,
        state=TaskState.PENDING,
        dependencies=deps or frozenset(),
        max_retries=max_retries,
    )


class TestFanIn:
    def test_fan_in_blocks_until_all_complete(self, scheduler):
        hourly_0 = _make_task("hourly", 0, 1000)
        hourly_1 = _make_task("hourly", 1000, 2000)
        daily = IntervalTask(
            task_id=make_task_id("daily", 0, 2000),
            run_id="run-1",
            model_fqn="daily",
            interval_start_ms=0,
            interval_end_ms=2000,
            state=TaskState.PENDING,
            dependencies=frozenset([hourly_0.task_id, hourly_1.task_id]),
        )

        scheduler.store_run("run-1", [hourly_0, hourly_1, daily])

        # Claim both hourlies — daily must not be runnable yet
        runnable = scheduler.get_runnable_tasks("run-1", limit=10)
        assert len(runnable) == 2
        task_ids = {t.task_id for t in runnable}
        assert hourly_0.task_id in task_ids
        assert hourly_1.task_id in task_ids

        # Succeed hourly_0 — daily still blocked
        result_0 = TaskResult(hourly_0.task_id, "succeeded")
        scheduler.mark_succeeded("run-1", hourly_0.task_id, result_0)
        runnable = scheduler.get_runnable_tasks("run-1", limit=10)
        assert len(runnable) == 0

        # Succeed hourly_1 — daily now runnable
        result_1 = TaskResult(hourly_1.task_id, "succeeded")
        scheduler.mark_succeeded("run-1", hourly_1.task_id, result_1)
        runnable = scheduler.get_runnable_tasks("run-1", limit=10)
        assert len(runnable) == 1
        assert runnable[0].task_id == daily.task_id


class TestFailurePropagation:
    def test_failure_propagates(self, scheduler):
        upstream = _make_task("upstream", 0, 1000, max_retries=0)
        downstream = IntervalTask(
            task_id=make_task_id("downstream", 0, 1000),
            run_id="run-1",
            model_fqn="downstream",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.PENDING,
            dependencies=frozenset([upstream.task_id]),
        )

        scheduler.store_run("run-1", [upstream, downstream])

        # Claim and fail upstream — no retries left
        scheduler.get_runnable_tasks("run-1", limit=1)
        result = TaskResult(upstream.task_id, "failed", error_message="exploded")
        retried = scheduler.mark_failed("run-1", upstream.task_id, result)
        assert retried is False  # max_retries=0, no retry possible

        # Downstream never becomes runnable
        runnable = scheduler.get_runnable_tasks("run-1", limit=10)
        assert len(runnable) == 0

        assert scheduler.has_failures("run-1") is True

        # Run is not complete — downstream is still PENDING
        assert scheduler.is_run_complete("run-1") is False

        # But it is deadlocked: nothing running, something pending
        assert scheduler.is_deadlocked("run-1") is True


class TestRetryRequeue:
    def test_retry_requeues(self, scheduler):
        task = _make_task("model_a", 0, 1000, max_retries=2)
        scheduler.store_run("run-1", [task])

        # Claim and fail — should retry
        scheduler.get_runnable_tasks("run-1", limit=1)
        result = TaskResult(task.task_id, "failed", error_message="transient")
        retried = scheduler.mark_failed("run-1", task.task_id, result)
        assert retried is True

        # Task should be runnable again
        runnable = scheduler.get_runnable_tasks("run-1", limit=1)
        assert len(runnable) == 1
        assert runnable[0].task_id == task.task_id

        # Attempt counter must have incremented
        assert runnable[0].attempt == 1


class TestIndependentBranchesAfterFailure:
    def test_independent_branches_after_failure(self, scheduler):
        # A -> B (A fails, B blocked)
        task_a = _make_task("model_a", 0, 1000, max_retries=0)
        task_b = IntervalTask(
            task_id=make_task_id("model_b", 0, 1000),
            run_id="run-1",
            model_fqn="model_b",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.PENDING,
            dependencies=frozenset([task_a.task_id]),
        )
        # C -> D (independent; both should succeed)
        task_c = _make_task("model_c", 0, 1000)
        task_d = IntervalTask(
            task_id=make_task_id("model_d", 0, 1000),
            run_id="run-1",
            model_fqn="model_d",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.PENDING,
            dependencies=frozenset([task_c.task_id]),
        )

        scheduler.store_run("run-1", [task_a, task_b, task_c, task_d])

        # A and C are runnable initially
        runnable = scheduler.get_runnable_tasks("run-1", limit=10)
        runnable_ids = {t.task_id for t in runnable}
        assert task_a.task_id in runnable_ids
        assert task_c.task_id in runnable_ids
        assert task_b.task_id not in runnable_ids
        assert task_d.task_id not in runnable_ids

        # Fail A — retries exhausted
        fail_result = TaskResult(task_a.task_id, "failed", error_message="fatal")
        scheduler.mark_failed("run-1", task_a.task_id, fail_result)

        # Succeed C — D should now be runnable
        scheduler.mark_succeeded("run-1", task_c.task_id, TaskResult(task_c.task_id, "succeeded"))
        runnable = scheduler.get_runnable_tasks("run-1", limit=10)
        runnable_ids = {t.task_id for t in runnable}
        assert task_d.task_id in runnable_ids
        assert task_b.task_id not in runnable_ids

        # Succeed D
        scheduler.mark_succeeded("run-1", task_d.task_id, TaskResult(task_d.task_id, "succeeded"))

        # B is still blocked, failures exist, run is deadlocked
        assert scheduler.has_failures("run-1") is True
        assert scheduler.is_deadlocked("run-1") is True
        assert scheduler.is_run_complete("run-1") is False


class TestDeadlockDetection:
    def test_deadlock_detection(self, scheduler):
        upstream = _make_task("upstream", 0, 1000, max_retries=0)
        downstream = IntervalTask(
            task_id=make_task_id("downstream", 0, 1000),
            run_id="run-1",
            model_fqn="downstream",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.PENDING,
            dependencies=frozenset([upstream.task_id]),
        )

        scheduler.store_run("run-1", [upstream, downstream])

        # Claim, fail — retries exhausted
        scheduler.get_runnable_tasks("run-1", limit=1)
        scheduler.mark_failed(
            "run-1",
            upstream.task_id,
            TaskResult(upstream.task_id, "failed", error_message="fatal"),
        )

        # upstream is FAILED, downstream is PENDING, nothing running
        assert scheduler.is_deadlocked("run-1") is True
        assert scheduler.is_run_complete("run-1") is False


class TestIsRunComplete:
    def test_all_succeeded_is_complete(self, scheduler):
        task_a = _make_task("model_a", 0, 1000)
        task_b = _make_task("model_b", 0, 1000)
        scheduler.store_run("run-1", [task_a, task_b])

        scheduler.get_runnable_tasks("run-1", limit=10)
        scheduler.mark_succeeded("run-1", task_a.task_id, TaskResult(task_a.task_id, "succeeded"))
        scheduler.mark_succeeded("run-1", task_b.task_id, TaskResult(task_b.task_id, "succeeded"))

        assert scheduler.is_run_complete("run-1") is True
        assert scheduler.has_failures("run-1") is False

    def test_succeeded_and_failed_no_pending_running_is_complete(self, scheduler):
        # Two independent tasks: one succeeds, one fails (retries exhausted).
        # No PENDING or RUNNING remain -> complete.
        task_a = _make_task("model_a", 0, 1000, max_retries=0)
        task_b = _make_task("model_b", 0, 1000, max_retries=0)
        scheduler.store_run("run-1", [task_a, task_b])

        scheduler.get_runnable_tasks("run-1", limit=10)
        scheduler.mark_succeeded("run-1", task_a.task_id, TaskResult(task_a.task_id, "succeeded"))
        scheduler.mark_failed(
            "run-1",
            task_b.task_id,
            TaskResult(task_b.task_id, "failed", error_message="err"),
        )

        # No PENDING or RUNNING left
        assert scheduler.is_run_complete("run-1") is True
        assert scheduler.has_failures("run-1") is True


class TestRecoverStale:
    def test_recover_stale_tasks(self, scheduler, backend):
        task = _make_task("model_a", 0, 1000)
        scheduler.store_run("run-1", [task])

        # Claim the task (transitions to RUNNING)
        scheduler.get_runnable_tasks("run-1", limit=1)

        # Manually backdate the heartbeat to simulate a stale runner
        backend._conn.execute(
            "UPDATE interval_tasks SET heartbeat_at = datetime('now', '-600 seconds') WHERE task_id = ?",
            (task.task_id,),
        )
        backend._conn.commit()

        recovered = scheduler.recover_stale(timeout_seconds=300)
        assert len(recovered) == 1
        assert recovered[0] == task.task_id

        # Task must be claimable again (back to PENDING)
        runnable = scheduler.get_runnable_tasks("run-1", limit=1)
        assert len(runnable) == 1
        assert runnable[0].task_id == task.task_id
