"""SQLMeshExecutor.apply and how the scheduler behaves around a plan."""

from pathlib import Path

import pytest
from sqlmesh import Context
from sqlmesh.utils import sys_path

from dagctl.executor import EnvironmentNotReadyError, SupportsApply
from dagctl_sqlmesh import SQLMeshExecutor


@pytest.fixture()
def project(tmp_path):
    """Two models, no plan applied yet."""
    root = tmp_path / "project"
    (root / "models").mkdir(parents=True)
    (root / "config.yaml").write_text(
        "gateways:\n  local:\n    connection:\n      type: duckdb\n"
        f"      database: {root / 'db.duckdb'}\n"
        "default_gateway: local\nmodel_defaults:\n  dialect: duckdb\n"
    )
    (root / "models" / "up.sql").write_text(
        "MODEL (name t.up, kind FULL, cron '@daily', start '2 days ago');\nSELECT 1 AS x\n"
    )
    (root / "models" / "down.sql").write_text(
        "MODEL (name t.down, kind FULL, cron '@daily', start '2 days ago');\n"
        "SELECT x FROM t.up\n"
    )
    return str(root)


def _models(tasks):
    return sorted({t.model_fqn.split(".")[-1].strip('"') for t in tasks})


def _query(project, sql):
    with sys_path(Path(project)):
        ctx = Context(paths=[project])
    try:
        return ctx.engine_adapter.fetchall(sql)
    finally:
        ctx.close()


def test_executor_declares_apply_support(executor):
    assert isinstance(executor, SupportsApply)


def test_first_apply_creates_the_environment_filled(executor, project):
    summary = executor.apply(project, "prod")

    assert summary == "Applied to 'prod': 2 added, 0 modified, 0 removed."
    assert executor.check_intervals(project, "prod") == []
    assert _query(project, "SELECT x FROM t.down") == [(1,)]


def test_applying_again_does_nothing(executor, project):
    executor.apply(project, "prod")

    assert executor.apply(project, "prod") == (
        "No changes: environment 'prod' already matches the project."
    )


def test_skip_backfill_leaves_the_filling_to_the_scheduler(executor, project):
    executor.apply(project, "prod", skip_backfill=True)

    tasks = executor.check_intervals(project, "prod")

    assert _models(tasks) == ["down", "up"]
    assert _query(project, "SELECT count(*) FROM t.down") == [(0,)]


def test_changed_model_is_applied_and_filled(executor, project):
    executor.apply(project, "prod")
    (Path(project) / "models" / "up.sql").write_text(
        "MODEL (name t.up, kind FULL, cron '@daily', start '2 days ago');\nSELECT 2 AS x\n"
    )

    summary = executor.apply(project, "prod")

    assert "0 added, 2 modified, 0 removed" in summary  # down changes with what it reads
    assert _query(project, "SELECT x FROM t.down") == [(2,)]
    assert executor.check_intervals(project, "prod") == []


def test_due_intervals_are_not_a_change_and_are_left_for_the_scheduler(
    executor, simple_project_with_gaps
):
    before = executor.check_intervals(simple_project_with_gaps, "prod")
    assert before, "fixture should have intervals due"

    summary = executor.apply(simple_project_with_gaps, "prod")

    assert summary.startswith("No changes")
    after = executor.check_intervals(simple_project_with_gaps, "prod")
    assert len(after) == len(before)


def test_failing_project_test_blocks_the_apply(executor, project):
    (Path(project) / "tests").mkdir()
    (Path(project) / "tests" / "test_up.yaml").write_text(
        "test_up:\n  model: t.up\n  outputs:\n    query:\n      rows:\n        - x: 999\n"
    )

    with pytest.raises(Exception):
        executor.apply(project, "prod")
    with pytest.raises(EnvironmentNotReadyError):
        executor.check_intervals(project, "prod")

    assert executor.apply(project, "prod", skip_tests=True).startswith("Applied")


# ---------------------------------------------------------------------------
# While a plan is changing the environment
# ---------------------------------------------------------------------------


def _set_finalized(project, finalized: bool) -> None:
    """Put the environment in (or out of) the state it has while a plan is
    part-way through making its changes live."""
    with sys_path(Path(project)):
        ctx = Context(paths=[project])
    try:
        env = ctx.state_sync.get_environment("prod")
        if finalized:
            ctx.state_sync.finalize(env)
        else:
            ctx.engine_adapter.execute(
                "UPDATE sqlmesh._environments SET finalized_ts = NULL WHERE name = 'prod'"
            )
    finally:
        ctx.close()


def test_scheduler_does_not_plan_against_an_environment_a_plan_is_changing(executor, project):
    executor.apply(project, "prod", skip_backfill=True)
    _set_finalized(project, False)

    with pytest.raises(EnvironmentNotReadyError, match="being changed by a plan"):
        executor.check_intervals(project, "prod")

    _set_finalized(project, True)
    assert _models(executor.check_intervals(project, "prod")) == ["down", "up"]


def test_task_started_while_a_plan_is_changing_the_environment_is_superseded(executor, project):
    executor.apply(project, "prod", skip_backfill=True)
    task = next(t for t in executor.check_intervals(project, "prod") if not t.dependencies)
    _set_finalized(project, False)

    result = SQLMeshExecutor().execute(task, project, "prod")

    assert result.status == "failed"
    assert result.superseded, "a task overtaken by a plan must not count as a real failure"
