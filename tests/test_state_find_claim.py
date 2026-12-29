"""Tests for find_runnable_tasks() and claim_tasks() on SQLiteBackend."""

import threading

import pytest

from dagctl._state.sqlite import SQLiteBackend
from dagctl.models import IntervalTask, TaskState, make_task_id


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _task(model: str, start: int, end: int, run_id: str = "run1",
          deps: frozenset[str] | None = None) -> IntervalTask:
    return IntervalTask(
        task_id=make_task_id(model, start, end, run_id),
        run_id=run_id,
        model_fqn=model,
        interval_start_ms=start,
        interval_end_ms=end,
        state=TaskState.PENDING,
        dependencies=deps or frozenset(),
    )


@pytest.fixture
def backend(tmp_path):
    db = SQLiteBackend(tmp_path / "test_find_claim.db")
    yield db
    db.close()


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestFindRunnableTasks:
    def test_find_does_not_claim(self, backend):
        t1 = _task("model_a", 0, 1000)
        backend.store_run("run1", [t1])

        found = backend.find_runnable_tasks("run1", limit=10)

        assert len(found) == 1
        assert found[0].task_id == t1.task_id
        assert found[0].state == TaskState.PENDING

        states = backend.get_task_states("run1")
        assert states[0].state == TaskState.PENDING

    def test_find_respects_dependencies(self, backend):
        t1 = _task("model_a", 0, 1000)
        t2 = _task("model_b", 0, 1000, deps=frozenset([t1.task_id]))
        backend.store_run("run1", [t1, t2])

        found = backend.find_runnable_tasks("run1", limit=10)

        assert len(found) == 1
        assert found[0].task_id == t1.task_id

    def test_find_respects_limit(self, backend):
        tasks = [_task("model_a", i * 1000, (i + 1) * 1000) for i in range(5)]
        backend.store_run("run1", tasks)

        found = backend.find_runnable_tasks("run1", limit=2)

        assert len(found) == 2

    def test_find_returns_empty_when_none_runnable(self, backend):
        t1 = _task("model_a", 0, 1000)
        t2 = _task("model_b", 0, 1000, deps=frozenset([t1.task_id]))
        backend.store_run("run1", [t1, t2])

        backend.get_runnable_tasks("run1", limit=1)
        found = backend.find_runnable_tasks("run1", limit=10)

        assert found == []


class TestClaimTasks:
    def test_claim_transitions_to_running(self, backend):
        t1 = _task("model_a", 0, 1000)
        t2 = _task("model_b", 0, 1000)
        backend.store_run("run1", [t1, t2])

        claimed = backend.claim_tasks("run1", [t1.task_id, t2.task_id])

        assert len(claimed) == 2
        for c in claimed:
            assert c.state == TaskState.RUNNING
            assert c.started_at is not None
            assert c.heartbeat_at is not None

    def test_claim_stamps_job_name(self, backend):
        t1 = _task("model_a", 0, 1000)
        backend.store_run("run1", [t1])

        claimed = backend.claim_tasks("run1", [t1.task_id], job_name="dagctl-abc12345")

        assert len(claimed) == 1
        assert claimed[0].job_name == "dagctl-abc12345"

    def test_claim_skips_non_pending(self, backend):
        t1 = _task("model_a", 0, 1000)
        backend.store_run("run1", [t1])

        backend.get_runnable_tasks("run1", limit=1)
        claimed = backend.claim_tasks("run1", [t1.task_id])

        assert claimed == []

    def test_claim_empty_list(self, backend):
        claimed = backend.claim_tasks("run1", [])
        assert claimed == []

    def test_find_then_claim_round_trip(self, backend):
        t1 = _task("model_a", 0, 1000)
        t2 = _task("model_b", 0, 1000)
        backend.store_run("run1", [t1, t2])

        found = backend.find_runnable_tasks("run1", limit=10)
        assert len(found) == 2

        task_ids = [t.task_id for t in found]
        claimed = backend.claim_tasks("run1", task_ids, job_name="dagctl-test")

        assert len(claimed) == 2
        for c in claimed:
            assert c.state == TaskState.RUNNING
            assert c.job_name == "dagctl-test"

        states = backend.get_task_states("run1")
        for s in states:
            assert s.state == TaskState.RUNNING

    def test_concurrent_claim_one_wins(self, backend):
        t1 = _task("model_a", 0, 1000)
        backend.store_run("run1", [t1])

        results = []
        barrier = threading.Barrier(2)

        def claim_thread(job_name):
            barrier.wait()
            claimed = backend.claim_tasks("run1", [t1.task_id], job_name=job_name)
            results.append((job_name, len(claimed)))

        threads = [
            threading.Thread(target=claim_thread, args=("job-a",)),
            threading.Thread(target=claim_thread, args=("job-b",)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        winners = [name for name, count in results if count == 1]
        losers = [name for name, count in results if count == 0]
        assert len(winners) == 1
        assert len(losers) == 1
