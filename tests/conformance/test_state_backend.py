import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from dagctl._state.sqlite import SQLiteBackend
from dagctl.models import IntervalTask, TaskResult, TaskState, make_task_id


@pytest.fixture
def backend(tmp_path):
    db = SQLiteBackend(tmp_path / "test.db")
    yield db
    db.close()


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


class TestStoreRun:
    def test_store_run_all_or_nothing(self, backend):
        task_a = _make_task("model_a", 0, 1000)
        task_b = _make_task("model_b", 0, 1000)
        backend.store_run("run-1", [task_a, task_b])

        states = backend.get_task_states("run-1")
        assert len(states) == 2
        assert all(t.state == TaskState.PENDING for t in states)

        # Duplicate store_run should fail (primary key conflict)
        with pytest.raises(Exception):
            backend.store_run("run-1", [task_a])

        # Original data should still be intact
        states = backend.get_task_states("run-1")
        assert len(states) == 2


class TestGetRunnableTasks:
    def test_claim_and_dispatch(self, backend):
        task_a = _make_task("model_a", 0, 1000)
        task_b_id = make_task_id("model_b", 0, 1000)
        task_b = IntervalTask(
            task_id=task_b_id,
            run_id="run-1",
            model_fqn="model_b",
            interval_start_ms=0,
            interval_end_ms=1000,
            state=TaskState.PENDING,
            dependencies=frozenset([task_a.task_id]),
        )

        backend.store_run("run-1", [task_a, task_b])

        runnable = backend.get_runnable_tasks("run-1", limit=10)
        assert len(runnable) == 1
        assert runnable[0].task_id == task_a.task_id
        assert runnable[0].state == TaskState.RUNNING

        # task_b should not be runnable (task_a not yet succeeded)
        runnable2 = backend.get_runnable_tasks("run-1", limit=10)
        assert len(runnable2) == 0

    def test_atomicity(self, tmp_path):
        db_path = tmp_path / "concurrent.db"
        backend = SQLiteBackend(db_path)
        task = _make_task("model_a", 0, 1000)
        backend.store_run("run-1", [task])
        backend.close()

        results = []
        barrier = threading.Barrier(2)

        def claim():
            b = SQLiteBackend(db_path)
            barrier.wait()
            got = b.get_runnable_tasks("run-1", limit=1)
            results.append(len(got))
            b.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(claim)
            f2 = pool.submit(claim)
            f1.result()
            f2.result()

        # Exactly one thread should claim the task
        assert sorted(results) == [0, 1]


class TestTransition:
    def test_cas_guard(self, backend):
        task = _make_task("model_a", 0, 1000)
        backend.store_run("run-1", [task])
        backend.get_runnable_tasks("run-1", limit=1)

        ok = backend.transition(
            task.task_id, TaskState.RUNNING, TaskState.SUCCEEDED
        )
        assert ok is True

        # Second transition from RUNNING should fail (already SUCCEEDED)
        ok2 = backend.transition(
            task.task_id, TaskState.RUNNING, TaskState.SUCCEEDED
        )
        assert ok2 is False


class TestRetry:
    def test_retry_semantics(self, backend):
        task = _make_task("model_a", 0, 1000, max_retries=2)
        backend.store_run("run-1", [task])

        # Claim and fail
        backend.get_runnable_tasks("run-1", limit=1)
        backend.transition(
            task.task_id,
            TaskState.RUNNING,
            TaskState.FAILED,
            result=TaskResult(task.task_id, "failed", error_message="error1"),
        )

        # First retry (attempt 0 -> 1)
        ok = backend.retry("run-1", task.task_id)
        assert ok is True

        states = backend.get_task_states("run-1")
        retried = states[0]
        assert retried.state == TaskState.PENDING
        assert retried.attempt == 1

        # Claim, fail, retry again (attempt 1 -> 2)
        backend.get_runnable_tasks("run-1", limit=1)
        backend.transition(
            task.task_id,
            TaskState.RUNNING,
            TaskState.FAILED,
            result=TaskResult(task.task_id, "failed", error_message="error2"),
        )
        ok = backend.retry("run-1", task.task_id)
        assert ok is True

        # Claim, fail — retries exhausted (attempt 2 >= max_retries 2)
        backend.get_runnable_tasks("run-1", limit=1)
        backend.transition(
            task.task_id,
            TaskState.RUNNING,
            TaskState.FAILED,
            result=TaskResult(task.task_id, "failed", error_message="error3"),
        )
        ok = backend.retry("run-1", task.task_id)
        assert ok is False


class TestFanIn:
    def test_fan_in_blocking(self, backend):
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

        backend.store_run("run-1", [hourly_0, hourly_1, daily])

        # Both hourlies should be runnable, daily should not
        runnable = backend.get_runnable_tasks("run-1", limit=10)
        assert len(runnable) == 2
        task_ids = {t.task_id for t in runnable}
        assert hourly_0.task_id in task_ids
        assert hourly_1.task_id in task_ids

        # Complete one hourly — daily still blocked
        backend.transition(
            hourly_0.task_id, TaskState.RUNNING, TaskState.SUCCEEDED
        )
        runnable = backend.get_runnable_tasks("run-1", limit=10)
        assert len(runnable) == 0

        # Complete second hourly — daily now runnable
        backend.transition(
            hourly_1.task_id, TaskState.RUNNING, TaskState.SUCCEEDED
        )
        runnable = backend.get_runnable_tasks("run-1", limit=10)
        assert len(runnable) == 1
        assert runnable[0].task_id == daily.task_id


class TestFailureBlocking:
    def test_failure_blocks_downstream(self, backend):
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

        backend.store_run("run-1", [upstream, downstream])

        # Claim and fail upstream (no retries)
        backend.get_runnable_tasks("run-1", limit=1)
        backend.transition(
            upstream.task_id,
            TaskState.RUNNING,
            TaskState.FAILED,
            result=TaskResult(upstream.task_id, "failed", error_message="boom"),
        )
        ok = backend.retry("run-1", upstream.task_id)
        assert ok is False

        # Downstream should never become runnable
        runnable = backend.get_runnable_tasks("run-1", limit=10)
        assert len(runnable) == 0

        # Run should have failures
        summary = backend.get_run_summary("run-1")
        assert summary.get(TaskState.FAILED) == 1
        assert summary.get(TaskState.PENDING) == 1


class TestRecoverStale:
    def test_recover_stale(self, backend):
        task = _make_task("model_a", 0, 1000)
        backend.store_run("run-1", [task])
        backend.get_runnable_tasks("run-1", limit=1)

        # Manually backdate heartbeat
        backend._conn.execute(
            "UPDATE interval_tasks SET heartbeat_at = datetime('now', '-600 seconds') WHERE task_id = ?",
            (task.task_id,),
        )
        backend._conn.commit()

        recovered = backend.recover_stale(timeout_seconds=300)
        assert len(recovered) == 1
        assert recovered[0] == task.task_id

        # Task should be back to PENDING
        states = backend.get_task_states("run-1")
        assert states[0].state == TaskState.PENDING


class TestRunSummary:
    def test_run_summary(self, backend):
        task_a = _make_task("model_a", 0, 1000)
        task_b = _make_task("model_b", 0, 1000)
        task_c = _make_task("model_c", 0, 1000, max_retries=0)

        backend.store_run("run-1", [task_a, task_b, task_c])

        # Claim a and b
        backend.get_runnable_tasks("run-1", limit=2)

        # Succeed a, fail c (still pending)
        backend.transition(
            task_a.task_id, TaskState.RUNNING, TaskState.SUCCEEDED
        )
        backend.transition(
            task_b.task_id, TaskState.RUNNING, TaskState.FAILED,
            result=TaskResult(task_b.task_id, "failed", error_message="err"),
        )

        summary = backend.get_run_summary("run-1")
        assert summary[TaskState.SUCCEEDED] == 1
        assert summary[TaskState.FAILED] == 1
        assert summary[TaskState.PENDING] == 1
