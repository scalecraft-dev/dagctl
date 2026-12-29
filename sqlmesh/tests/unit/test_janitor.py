"""SQLMeshExecutor.run_janitor removes expired environments and nothing else."""

from pathlib import Path

from dagctl.executor import SupportsJanitor
from sqlmesh import Context
from sqlmesh.utils import sys_path


def _environment_names(project_path: str) -> set[str]:
    with sys_path(Path(project_path)):
        ctx = Context(paths=[project_path])
    try:
        return {env.name for env in ctx.state_reader.get_environments()}
    finally:
        ctx.close()


def _create_dev_environment(project_path: str, name: str, *, expired: bool) -> None:
    with sys_path(Path(project_path)):
        ctx = Context(paths=[project_path])
    try:
        ctx.plan(environment=name, no_prompts=True, auto_apply=True, include_unmodified=True)
        if expired:
            ctx.invalidate_environment(name)
    finally:
        ctx.close()


def test_executor_declares_janitor_support(executor):
    assert isinstance(executor, SupportsJanitor)


def test_removes_expired_environment_and_keeps_live_ones(executor, simple_project):
    _create_dev_environment(simple_project, "dev_expired", expired=True)
    _create_dev_environment(simple_project, "dev_live", expired=False)
    assert {"prod", "dev_expired", "dev_live"} <= _environment_names(simple_project)

    executor.run_janitor(simple_project)

    remaining = _environment_names(simple_project)
    assert "dev_expired" not in remaining
    assert {"prod", "dev_live"} <= remaining
