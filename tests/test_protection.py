"""Environment protection must see the environment `dagctl run`/`worker` target."""

from unittest import mock

import pytest
from click.testing import CliRunner

from dagctl.cli import cli
from dagctl.cloud import protection
from dagctl.executor import ExecutorError


@pytest.fixture(autouse=True)
def _reset_target_environment():
    protection.set_target_environment(None)
    yield
    protection.set_target_environment(None)


def _checked_environment(argv, default_environment="dev_me", allowed=True):
    """Run the check with a stubbed API; return the environment it asked about."""
    config = mock.Mock()
    config.is_authenticated.return_value = True
    config.get_current_project_id.return_value = "proj-1"
    config.get_api_url.return_value = "https://api.example.test"
    config.get_access_token.return_value = "token"
    config.get_current_org.return_value = "org-1"
    response = mock.Mock(status_code=200)
    response.json.return_value = {"allowed": allowed, "environment": "prod"}

    with (
        mock.patch.object(protection, "DagctlConfig", return_value=config),
        mock.patch.object(protection.requests, "get", return_value=response) as get,
        mock.patch.object(protection.sys, "argv", argv),
    ):
        protection.check_environment_protection(default_environment=default_environment)
    return get.call_args.kwargs["params"].get("environment")


def test_sqlmesh_positional_environment_is_checked():
    assert _checked_environment(["sqlmesh", "run", "prod"]) == "prod"


def test_default_environment_used_when_nothing_else_names_one():
    assert _checked_environment(["sqlmesh", "plan"]) == "dev_me"


@pytest.mark.parametrize(
    "argv",
    [
        ["dagctl", "run", "--environment", "prod", "--once"],
        ["dagctl", "run", "--environment=prod"],
        ["dagctl", "worker"],  # environment from DAGCTL_ENVIRONMENT
    ],
)
def test_recorded_target_wins_over_default_environment(argv):
    protection.set_target_environment("prod")

    assert _checked_environment(argv) == "prod"


def test_denied_target_environment_raises():
    protection.set_target_environment("prod")

    with pytest.raises(RuntimeError, match="protected"):
        _checked_environment(["dagctl", "run", "--environment", "prod"], allowed=False)


@pytest.mark.parametrize(
    "args,env",
    [
        (["run", "--environment", "prod", "--once"], {}),
        (["run", "--environment=prod", "--dry-run"], {}),
        (["worker", "--environment", "prod"], {}),
        (["worker"], {"DAGCTL_ENVIRONMENT": "prod"}),
    ],
)
def test_commands_record_target_before_loading_the_project(args, env):
    """The command records its environment before the executor (and so the
    project's config.py) is resolved."""
    seen = []

    def resolve(_name):
        seen.append(protection._target_environment)
        raise ExecutorError("stop before running anything")

    with mock.patch("dagctl.executor.resolve_executor", side_effect=resolve):
        result = CliRunner().invoke(cli, args, env=env)

    assert seen == ["prod"], result.output
