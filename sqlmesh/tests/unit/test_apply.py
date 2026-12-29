"""SQLMeshExecutor.apply and how the scheduler behaves around a plan."""

from pathlib import Path

import pytest
from dagctl.executor import EnvironmentNotReadyError, SupportsApply
from sqlmesh import Context
from sqlmesh.utils import sys_path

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


# ---------------------------------------------------------------------------
# What an apply fills, and what it refuses
# ---------------------------------------------------------------------------


def _make_newest_interval_due(project, model_substring: str) -> None:
    with sys_path(Path(project)):
        ctx = Context(paths=[project])
    try:
        snapshot = next(s for s in ctx.snapshots.values() if model_substring in s.name)
        end = snapshot.intervals[-1][1]
        ctx.state_sync.remove_intervals([(snapshot, (end - 24 * 3600 * 1000, end))])
    finally:
        ctx.close()


@pytest.fixture()
def project_with_an_unrelated_model(project):
    (Path(project) / "models" / "other.sql").write_text(
        "MODEL (name t.other, kind INCREMENTAL_BY_TIME_RANGE (time_column ds), "
        "cron '@daily', start '2 days ago');\nSELECT @start_ds::DATE AS ds, 1 AS n\n"
    )
    return project


def test_apply_fills_what_changed_and_leaves_other_due_work_to_the_scheduler(
    executor, project_with_an_unrelated_model
):
    """Left to itself a plan also fills whatever else is due. That is the
    scheduler's work, and may be running in its Jobs at that very moment."""
    project = project_with_an_unrelated_model
    executor.apply(project, "prod")
    _make_newest_interval_due(project, "other")
    (Path(project) / "models" / "up.sql").write_text(
        "MODEL (name t.up, kind FULL, cron '@daily', start '2 days ago');\nSELECT 2 AS x\n"
    )

    executor.apply(project, "prod")

    assert _query(project, "SELECT x FROM t.down") == [(2,)], "the change was not filled"
    assert _models(executor.check_intervals(project, "prod")) == ["other"]


def test_removing_a_model_is_reported_and_fills_nothing_else(
    executor, project_with_an_unrelated_model
):
    project = project_with_an_unrelated_model
    executor.apply(project, "prod")
    _make_newest_interval_due(project, "other")
    (Path(project) / "models" / "down.sql").unlink()

    summary = executor.apply(project, "prod")

    assert summary == "Applied to 'prod': 0 added, 0 modified, 1 removed."
    assert _models(executor.check_intervals(project, "prod")) == ["other"]


def test_project_with_no_models_is_refused(executor, project):
    """An empty project is a wrong path or an empty volume far more often than
    a wish to drop every model, and nothing would ask before doing it."""
    executor.apply(project, "prod")
    for model in (Path(project) / "models").glob("*.sql"):
        model.unlink()

    with pytest.raises(RuntimeError, match="contains no models"):
        executor.apply(project, "prod")

    assert len(executor.get_dag(project, "prod").models) == 2, "the environment was changed"


@pytest.mark.parametrize("edit", ["add", "change"])
def test_change_that_touches_only_a_standalone_audit_is_applied(executor, project, edit):
    """An audit has no data to fill; asking SQLMesh to fill "just the audit"
    made the whole apply fail."""
    audits = Path(project) / "audits"
    audits.mkdir()
    audit = audits / "check.sql"
    header = "AUDIT (name up_ok, standalone true);\n"
    if edit == "change":
        audit.write_text(header + "SELECT 1 FROM t.up WHERE x IS NULL\n")
        executor.apply(project, "prod")
        audit.write_text(header + "SELECT 1 FROM t.up WHERE x < 0\n")
    else:
        executor.apply(project, "prod")
        audit.write_text(header + "SELECT 1 FROM t.up WHERE x IS NULL\n")

    summary = executor.apply(project, "prod")

    assert summary.startswith("Applied to 'prod'")
    assert executor.apply(project, "prod").startswith("No changes")
