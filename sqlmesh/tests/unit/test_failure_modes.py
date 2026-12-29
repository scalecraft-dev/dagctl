"""Tests for executor failure handling.

Validates error propagation, environment-modified handling,
and that failed results carry proper error messages.
"""

from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest
from dagctl.models import IntervalTask, TaskState, make_task_id


def _make_synthetic_task(model_fqn: str) -> IntervalTask:
    start_ms = int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
    end_ms = int(datetime(2024, 1, 2, tzinfo=timezone.utc).timestamp() * 1000)
    tid = make_task_id(model_fqn, start_ms, end_ms)
    return IntervalTask(
        task_id=tid,
        run_id="test-run",
        model_fqn=model_fqn,
        interval_start_ms=start_ms,
        interval_end_ms=end_ms,
        state=TaskState.RUNNING,
        dependencies=frozenset(),
    )


def _model_fqn(ctx, short_name: str) -> str:
    """Full name of a model in the prod environment (project files are not loaded)."""
    env = ctx.state_sync.get_environment("prod")
    return next(str(s.name) for s in env.snapshots if short_name in str(s.name))


def _warm_executor(executor, project_path):
    """Ensure executor has a cached context so we can mock ctx.run."""
    executor.get_dag(project_path, "prod")
    return executor._ctx


class TestUnfinalizedEnvironment:
    def test_returns_failed_when_env_not_finalized(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = _model_fqn(ctx, "events_by_day")
        task = _make_synthetic_task(str(events_fqn))

        with patch("dagctl_sqlmesh.executor.get_environment") as mock_env:
            mock_env.return_value = None
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "failed"
        assert result.superseded
        assert "not finalized" in result.error_message

    def test_returns_failed_when_finalized_ts_is_none(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = _model_fqn(ctx, "events_by_day")
        task = _make_synthetic_task(str(events_fqn))

        class FakeEnv:
            finalized_ts = None

        with patch("dagctl_sqlmesh.executor.get_environment") as mock_env:
            mock_env.return_value = FakeEnv()
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "failed"
        assert result.superseded
        assert "not finalized" in result.error_message


def _unrecorded_task(executor, project_path) -> IntervalTask:
    """A task for an interval that is really missing in the environment."""
    tasks = executor.check_intervals(project_path, "prod")
    task = next(t for t in tasks if "events_by_day" in t.model_fqn)
    return IntervalTask(
        task_id=task.task_id,
        run_id="test-run",
        model_fqn=task.model_fqn,
        interval_start_ms=task.interval_start_ms,
        interval_end_ms=task.interval_end_ms,
        state=TaskState.RUNNING,
        dependencies=frozenset(),
    )


def _recorded_task(ctx) -> IntervalTask:
    """A task for one day that the environment has already filled."""
    env = ctx.state_sync.get_environment("prod")
    info = next(s for s in env.snapshots if "events_by_day" in str(s.name))
    snapshot = ctx.state_sync.get_snapshots([info.snapshot_id])[info.snapshot_id]
    start_ms = snapshot.intervals[0][0]
    end_ms = start_ms + 24 * 3600 * 1000
    assert end_ms <= snapshot.intervals[0][1]
    return IntervalTask(
        task_id=make_task_id(str(info.name), start_ms, end_ms),
        run_id="test-run",
        model_fqn=str(info.name),
        interval_start_ms=start_ms,
        interval_end_ms=end_ms,
        state=TaskState.RUNNING,
        dependencies=frozenset(),
    )


INTERRUPTIONS = [
    SystemExit(1),
    UnboundLocalError("local variable 'completion_status' referenced before assignment"),
]


def _apply_a_change(project_path: str) -> None:
    """Apply a plan that changes a model nothing else reads, giving the
    environment a new plan id without touching other models."""
    from pathlib import Path

    from sqlmesh import Context
    from sqlmesh.utils import sys_path

    (Path(project_path) / "models" / "extra_for_new_plan.sql").write_text(
        "MODEL (name test_db.extra_for_new_plan, kind FULL);\nSELECT 1 AS x\n"
    )
    with sys_path(Path(project_path)):
        ctx = Context(paths=[project_path])
        ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
        ctx.close()


class TestEnvironmentChangedDuringRun:
    """SQLMesh exits the run when a plan replaces the environment part-way.
    The task is only done if its interval ended up recorded."""

    @pytest.mark.parametrize("interruption", INTERRUPTIONS)
    def test_run_cut_short_by_a_new_plan_is_superseded(
        self, executor, simple_project_with_gaps, interruption
    ):
        task = _unrecorded_task(executor, simple_project_with_gaps)

        def plan_lands_then_sqlmesh_exits(**kwargs):
            _apply_a_change(simple_project_with_gaps)
            raise interruption

        with patch.object(executor._ctx, "run", side_effect=plan_lands_then_sqlmesh_exits):
            result = executor.execute(task, simple_project_with_gaps, "prod")

        assert result.status == "failed"
        assert result.superseded
        assert "modified during execution" in result.error_message
        assert result.duration_ms is not None

    def test_exit_without_a_new_plan_is_a_real_failure(self, executor, simple_project_with_gaps):
        """A model that calls sys.exit() must not look like a plan landing: the
        scheduler would plan it again every couple of seconds, forever."""
        task = _unrecorded_task(executor, simple_project_with_gaps)

        with patch.object(executor._ctx, "run", side_effect=SystemExit(3)):
            result = executor.execute(task, simple_project_with_gaps, "prod")

        assert result.status == "failed"
        assert not result.superseded
        assert "exit code 3" in result.error_message

    @pytest.mark.parametrize("interruption", INTERRUPTIONS)
    def test_interval_already_recorded_is_a_success(self, executor, simple_project, interruption):
        ctx = _warm_executor(executor, simple_project)
        task = _recorded_task(ctx)

        with patch.object(ctx, "run", side_effect=interruption):
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "succeeded"

    def test_reraises_other_unbound_local_errors(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = _model_fqn(ctx, "events_by_day")
        task = _make_synthetic_task(str(events_fqn))

        with patch.object(ctx, "run", side_effect=UnboundLocalError("some_other_variable")):
            with pytest.raises(UnboundLocalError, match="some_other_variable"):
                executor.execute(task, simple_project, "prod")


class TestWorkPlannedAgainstAnOlderEnvironment:
    """A plan can finish between the scheduler planning a task and a worker
    starting it. The worker must notice, not run stale work and call it done."""

    def _planned_task(self, executor, project_path) -> IntervalTask:
        return next(
            t for t in executor.check_intervals(project_path, "prod")
            if "events_by_day" in t.model_fqn
        )

    def test_task_for_a_model_that_has_since_changed_is_superseded_without_running(
        self, executor, simple_project_with_gaps
    ):
        from pathlib import Path

        from sqlmesh import Context
        from sqlmesh.utils import sys_path

        task = self._planned_task(executor, simple_project_with_gaps)
        assert task.version

        model_file = next(Path(simple_project_with_gaps).glob("models/*events_by_day*"))
        model_file.write_text(model_file.read_text().rstrip() + "\n-- changed\nLIMIT 1000000\n")
        with sys_path(Path(simple_project_with_gaps)):
            ctx = Context(paths=[simple_project_with_gaps])
            ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
            ctx.close()

        with patch.object(executor._ctx, "run") as run:
            result = executor.execute(task, simple_project_with_gaps, "prod")

        run.assert_not_called()
        assert result.status == "failed"
        assert result.superseded
        assert "has changed" in result.error_message

    def test_task_for_a_model_no_longer_in_the_environment_is_superseded(
        self, executor, simple_project_with_gaps
    ):
        task = self._planned_task(executor, simple_project_with_gaps)
        gone = IntervalTask(**{**task.__dict__, "model_fqn": '"db"."test_db"."removed_model"'})

        with patch.object(executor._ctx, "run") as run:
            result = executor.execute(gone, simple_project_with_gaps, "prod")

        run.assert_not_called()
        assert result.superseded
        assert "no longer part of environment" in result.error_message

    def _change_the_model(self, project_path: str) -> None:
        from pathlib import Path

        from sqlmesh import Context
        from sqlmesh.utils import sys_path

        model_file = next(Path(project_path).glob("models/*events_by_day*"))
        model_file.write_text(model_file.read_text().rstrip() + "\n-- changed\nLIMIT 1000000\n")
        with sys_path(Path(project_path)):
            ctx = Context(paths=[project_path])
            ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
            ctx.close()

    def test_plan_that_lands_while_the_task_runs_supersedes_a_clean_return(
        self, executor, simple_project_with_gaps
    ):
        """SQLMesh does not always notice. The outcome is only trusted if the
        model is still the version the work was planned for."""
        task = self._planned_task(executor, simple_project_with_gaps)

        def model_changes_then_run_returns(**kwargs):
            self._change_the_model(simple_project_with_gaps)
            return MagicMock(is_failure=False)

        with patch.object(executor._ctx, "run", side_effect=model_changes_then_run_returns):
            result = executor.execute(task, simple_project_with_gaps, "prod")

        assert result.superseded
        assert "has changed" in result.error_message

    @pytest.mark.parametrize("how", ["reported failure", "exception"])
    def test_failure_of_work_that_was_overtaken_is_superseded_not_a_failure(
        self, executor, simple_project_with_gaps, how
    ):
        task = self._planned_task(executor, simple_project_with_gaps)

        def model_changes_then_run_fails(**kwargs):
            self._change_the_model(simple_project_with_gaps)
            if how == "exception":
                raise RuntimeError("relation does not exist")
            return MagicMock(is_failure=True)

        with patch.object(executor._ctx, "run", side_effect=model_changes_then_run_fails):
            result = executor.execute(task, simple_project_with_gaps, "prod")

        assert result.status == "failed"
        assert result.superseded, "a failure caused by the plan landing counted as the task's own"

    def test_task_whose_model_is_unchanged_still_runs_after_an_unrelated_plan(
        self, executor, simple_project_with_gaps
    ):
        task = self._planned_task(executor, simple_project_with_gaps)
        _apply_a_change(simple_project_with_gaps)

        result = executor.execute(task, simple_project_with_gaps, "prod")

        assert result.status == "succeeded", result.error_message


class TestNothingToRun:
    """SQLMesh returns without error when it decides nothing is due. That is
    only a success if the interval is in fact recorded."""

    def test_nothing_run_and_interval_still_missing_is_a_failure(
        self, executor, simple_project_with_gaps
    ):
        task = _unrecorded_task(executor, simple_project_with_gaps)
        nothing_to_do = MagicMock(is_failure=False)

        with patch.object(executor._ctx, "run", return_value=nothing_to_do):
            result = executor.execute(task, simple_project_with_gaps, "prod")

        assert result.status == "failed"
        assert not result.superseded
        assert "still missing" in result.error_message

    def test_nothing_run_because_someone_else_filled_it_is_a_success(
        self, executor, simple_project_with_gaps
    ):
        from dagctl_sqlmesh import SQLMeshExecutor

        task = _unrecorded_task(executor, simple_project_with_gaps)
        other = SQLMeshExecutor()
        try:
            assert other.execute(task, simple_project_with_gaps, "prod").status == "succeeded"
        finally:
            other.close()

        result = executor.execute(task, simple_project_with_gaps, "prod")

        assert result.status == "succeeded"

    def test_real_run_of_a_missing_interval_records_it(self, executor, simple_project_with_gaps):
        task = _unrecorded_task(executor, simple_project_with_gaps)

        result = executor.execute(task, simple_project_with_gaps, "prod")

        assert result.status == "succeeded", result.error_message
        remaining = executor.check_intervals(simple_project_with_gaps, "prod")
        assert (task.model_fqn, task.interval_start_ms) not in {
            (t.model_fqn, t.interval_start_ms) for t in remaining
        }


class TestExecutionFailure:
    def test_general_exception_returns_failed(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = _model_fqn(ctx, "events_by_day")
        task = _make_synthetic_task(str(events_fqn))

        with patch.object(ctx, "run", side_effect=RuntimeError("connection timeout")):
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "failed"
        assert "connection timeout" in result.error_message
        assert result.duration_ms is not None

    def test_is_execution_failure_returns_failed(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = _model_fqn(ctx, "events_by_day")
        task = _make_synthetic_task(str(events_fqn))

        mock_result = MagicMock()
        mock_result.is_failure = True

        with patch.object(ctx, "run", return_value=mock_result):
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "failed"
        assert result.error_message is not None
        assert result.duration_ms is not None
