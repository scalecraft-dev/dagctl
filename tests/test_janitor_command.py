"""`dagctl janitor` drives the executor's optional janitor capability."""

from unittest import mock

from click.testing import CliRunner

from dagctl.cli import cli
from dagctl.executor import ExecutorError


class _JanitorExecutor:
    instances: list = []

    def __init__(self):
        self.calls = []
        self.closed = False
        type(self).instances.append(self)

    def run_janitor(self, project_path):
        self.calls.append(project_path)

    def close(self):
        self.closed = True


class _FailingJanitorExecutor(_JanitorExecutor):
    def run_janitor(self, project_path):
        raise RuntimeError("state database unreachable")


class _NoJanitorExecutor:
    pass


def _invoke(executor_cls, args, env=None):
    executor_cls.instances = [] if hasattr(executor_cls, "instances") else None
    with mock.patch("dagctl.executor.resolve_executor", return_value=executor_cls):
        return CliRunner().invoke(cli, ["janitor", *args], env=env)


def test_runs_janitor_for_the_project_and_closes_the_executor(tmp_path):
    result = _invoke(_JanitorExecutor, ["--project-path", str(tmp_path)])

    assert result.exit_code == 0, result.output
    (executor,) = _JanitorExecutor.instances
    assert executor.calls == [str(tmp_path)]
    assert executor.closed


def test_project_path_from_environment(tmp_path):
    result = _invoke(_JanitorExecutor, [], env={"DAGCTL_PROJECT_PATH": str(tmp_path)})

    assert result.exit_code == 0, result.output
    assert _JanitorExecutor.instances[0].calls == [str(tmp_path)]


def test_failure_exits_nonzero_with_the_cause_and_still_closes(tmp_path):
    result = _invoke(_FailingJanitorExecutor, ["--project-path", str(tmp_path)])

    assert result.exit_code == 1
    assert "state database unreachable" in result.output
    assert "Janitor finished" not in result.output
    assert _FailingJanitorExecutor.instances[0].closed


def test_executor_without_janitor_support_is_an_error(tmp_path):
    result = _invoke(_NoJanitorExecutor, ["--project-path", str(tmp_path)])

    assert result.exit_code == 1
    assert "does not support janitor" in result.output


def test_unresolvable_executor_is_a_usage_error(tmp_path):
    with mock.patch(
        "dagctl.executor.resolve_executor", side_effect=ExecutorError("none installed")
    ):
        result = CliRunner().invoke(cli, ["janitor", "--project-path", str(tmp_path)])

    assert result.exit_code == 2
    assert "none installed" in result.output
