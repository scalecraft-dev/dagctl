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


def _warm_executor(executor, project_path):
    """Ensure executor has a cached context so we can mock ctx.run."""
    executor.get_dag(project_path, "prod")
    return executor._ctx


class TestUnfinalizedEnvironment:
    def test_returns_failed_when_env_not_finalized(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = next(
            n for n in ctx.models if "events_by_day" in str(n)
        )
        task = _make_synthetic_task(str(events_fqn))

        with patch("dagctl_sqlmesh.executor.get_environment_state") as mock_env:
            mock_env.return_value = None
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "failed"
        assert "not finalized" in result.error_message

    def test_returns_failed_when_finalized_ts_is_none(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = next(
            n for n in ctx.models if "events_by_day" in str(n)
        )
        task = _make_synthetic_task(str(events_fqn))

        class FakeEnv:
            finalized_ts = None

        with patch("dagctl_sqlmesh.executor.get_environment_state") as mock_env:
            mock_env.return_value = FakeEnv()
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "failed"
        assert "not finalized" in result.error_message


class TestSystemExitHandling:
    def test_returns_succeeded_on_system_exit(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = next(
            n for n in ctx.models if "events_by_day" in str(n)
        )
        task = _make_synthetic_task(str(events_fqn))

        with patch.object(ctx, "run", side_effect=SystemExit(1)):
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "succeeded"
        assert "modified during execution" in result.error_message
        assert result.duration_ms is not None


class TestUnboundLocalErrorHandling:
    def test_returns_succeeded_on_completion_status_error(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = next(
            n for n in ctx.models if "events_by_day" in str(n)
        )
        task = _make_synthetic_task(str(events_fqn))

        with patch.object(
            ctx, "run",
            side_effect=UnboundLocalError(
                "local variable 'completion_status' referenced before assignment"
            ),
        ):
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "succeeded"
        assert "modified during execution" in result.error_message

    def test_reraises_other_unbound_local_errors(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = next(
            n for n in ctx.models if "events_by_day" in str(n)
        )
        task = _make_synthetic_task(str(events_fqn))

        with patch.object(ctx, "run", side_effect=UnboundLocalError("some_other_variable")):
            with pytest.raises(UnboundLocalError, match="some_other_variable"):
                executor.execute(task, simple_project, "prod")


class TestExecutionFailure:
    def test_general_exception_returns_failed(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = next(
            n for n in ctx.models if "events_by_day" in str(n)
        )
        task = _make_synthetic_task(str(events_fqn))

        with patch.object(ctx, "run", side_effect=RuntimeError("connection timeout")):
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "failed"
        assert "connection timeout" in result.error_message
        assert result.duration_ms is not None

    def test_is_execution_failure_returns_failed(self, executor, simple_project):
        ctx = _warm_executor(executor, simple_project)
        events_fqn = next(
            n for n in ctx.models if "events_by_day" in str(n)
        )
        task = _make_synthetic_task(str(events_fqn))

        mock_result = MagicMock()
        mock_result.is_failure = True

        with patch.object(ctx, "run", return_value=mock_result):
            result = executor.execute(task, simple_project, "prod")

        assert result.status == "failed"
        assert result.error_message is not None
        assert result.duration_ms is not None
