"""`dagctl apply` drives the executor's optional apply capability."""

from unittest import mock

import pytest
from click.testing import CliRunner

from dagctl.cli import cli
from dagctl.cloud import protection
from dagctl.executor import ExecutorError


class _Applier:
    instances: list = []

    def __init__(self):
        self.calls = []
        self.closed = False
        self.target_seen = None
        type(self).instances.append(self)

    def apply(self, project_path, environment, *, skip_backfill=False, skip_tests=False):
        self.target_seen = protection._target_environment
        self.calls.append((project_path, environment, skip_backfill, skip_tests))
        return f"Applied to '{environment}': 1 added, 0 modified, 0 removed."

    def close(self):
        self.closed = True


class _FailingApplier(_Applier):
    def apply(self, project_path, environment, **kwargs):
        raise RuntimeError("unit test 'test_orders' failed")


class _NoApply:
    pass


@pytest.fixture(autouse=True)
def _reset_target_environment():
    protection.set_target_environment(None)
    yield
    protection.set_target_environment(None)


def _invoke(executor_cls, args, env=None):
    if hasattr(executor_cls, "instances"):
        executor_cls.instances = []
    with mock.patch("dagctl.executor.resolve_executor", return_value=executor_cls):
        return CliRunner().invoke(cli, ["apply", *args], env=env)


def test_applies_and_prints_the_summary(tmp_path):
    result = _invoke(_Applier, ["--environment", "prod", "--project-path", str(tmp_path)])

    assert result.exit_code == 0, result.output
    assert "Applied to 'prod': 1 added" in result.output
    (executor,) = _Applier.instances
    assert executor.calls == [(str(tmp_path), "prod", False, False)]
    assert executor.closed


def test_flags_are_passed_through(tmp_path):
    _invoke(
        _Applier,
        [
            "--environment", "prod", "--project-path", str(tmp_path),
            "--skip-backfill", "--skip-tests",
        ],
    )

    assert _Applier.instances[0].calls == [(str(tmp_path), "prod", True, True)]


def test_settings_come_from_the_environment_when_flags_are_absent(tmp_path):
    result = _invoke(
        _Applier, [], env={"DAGCTL_ENVIRONMENT": "prod", "DAGCTL_PROJECT_PATH": str(tmp_path)}
    )

    assert result.exit_code == 0, result.output
    assert _Applier.instances[0].calls == [(str(tmp_path), "prod", False, False)]


def test_environment_is_required(tmp_path):
    result = _invoke(_Applier, ["--project-path", str(tmp_path)])

    assert result.exit_code == 2
    assert _Applier.instances == []


def test_target_environment_is_recorded_before_the_project_is_touched(tmp_path):
    """A hosted project's protection check must see the environment being applied to."""
    _invoke(_Applier, ["--environment", "prod", "--project-path", str(tmp_path)])

    assert _Applier.instances[0].target_seen == "prod"


def test_failure_exits_nonzero_with_the_cause_and_still_closes(tmp_path):
    result = _invoke(_FailingApplier, ["--environment", "prod", "--project-path", str(tmp_path)])

    assert result.exit_code == 1
    assert "Apply to 'prod' failed" in result.output
    assert "test_orders" in result.output
    assert _FailingApplier.instances[0].closed


def test_executor_without_apply_support_is_an_error(tmp_path):
    result = _invoke(_NoApply, ["--environment", "prod", "--project-path", str(tmp_path)])

    assert result.exit_code == 1
    assert "does not support applying" in result.output


def test_unresolvable_executor_is_a_usage_error(tmp_path):
    with mock.patch(
        "dagctl.executor.resolve_executor", side_effect=ExecutorError("none installed")
    ):
        result = CliRunner().invoke(
            cli, ["apply", "--environment", "prod", "--project-path", str(tmp_path)]
        )

    assert result.exit_code == 2
    assert "none installed" in result.output
