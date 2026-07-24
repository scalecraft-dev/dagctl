"""Tests for dagctl logs CLI command."""

from pathlib import Path

import pytest
from click.testing import CliRunner

from dagctl.cli import cli
from dagctl.models import IntervalTask, TaskState
from dagctl._state.sqlite import SQLiteBackend


@pytest.fixture
def runner():
    return CliRunner()


@pytest.fixture
def db_with_tasks(tmp_path):
    db_path = tmp_path / ".dagctl" / "state.db"
    db_path.parent.mkdir(parents=True)
    backend = SQLiteBackend(db_path)

    tasks = [
        IntervalTask(
            task_id="task_aaa",
            run_id="run_111",
            model_fqn="db.schema.model_a",
            interval_start_ms=0,
            interval_end_ms=3600000,
            state=TaskState.PENDING,
            dependencies=frozenset(),
        ),
        IntervalTask(
            task_id="task_bbb",
            run_id="run_111",
            model_fqn="db.schema.model_b",
            interval_start_ms=0,
            interval_end_ms=3600000,
            state=TaskState.PENDING,
            dependencies=frozenset(),
            job_name="dagctl-abc123",
        ),
    ]
    backend.store_run("run_111", tasks)
    backend.transition("task_aaa", TaskState.PENDING, TaskState.RUNNING)
    backend.transition(
        "task_aaa",
        TaskState.RUNNING,
        TaskState.SUCCEEDED,
    )
    return tmp_path, backend


class TestLogsCommand:
    def test_logs_no_target(self, runner):
        result = runner.invoke(cli, ["logs"])
        assert result.exit_code != 0
        assert "run_id or task_id" in result.output.lower() or "usage" in result.output.lower()

    def test_logs_missing_db(self, runner, tmp_path):
        result = runner.invoke(
            cli, ["logs", "run_111", "--project-path", str(tmp_path)]
        )
        assert "does not exist" in result.output.lower()

    def test_logs_by_run_id_in_process(self, runner, db_with_tasks):
        project_path, backend = db_with_tasks
        result = runner.invoke(
            cli,
            ["logs", "run_111", "--project-path", str(project_path)],
        )
        assert result.exit_code == 0
        assert "model_a" in result.output
        assert "in-process execution" in result.output.lower()
        backend.close()

    def test_logs_latest(self, runner, db_with_tasks):
        project_path, backend = db_with_tasks
        result = runner.invoke(
            cli,
            ["logs", "--latest", "--project-path", str(project_path)],
        )
        assert result.exit_code == 0
        assert "model_a" in result.output
        backend.close()

    def test_logs_unknown_target(self, runner, db_with_tasks):
        project_path, backend = db_with_tasks
        result = runner.invoke(
            cli,
            ["logs", "nonexistent", "--project-path", str(project_path)],
        )
        assert "no tasks found" in result.output.lower()
        backend.close()
