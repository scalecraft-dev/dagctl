"""Shared fixtures for dagctl-sqlmesh tests."""

import shutil
from datetime import datetime, timezone
from pathlib import Path

import pytest

from dagctl_sqlmesh import SQLMeshExecutor

FIXTURES_DIR = Path(__file__).parent / "fixtures"
SIMPLE_PROJECT = FIXTURES_DIR / "test_project"
COMPLEX_PROJECT = FIXTURES_DIR / "complex_project"


def _copy_project(source: Path, tmp_path: Path) -> Path:
    """Copy a fixture project and give it a database file of its own.

    The fixture configs name the DuckDB file by a relative path, which DuckDB
    resolves against the working directory: without this every test would
    share one database (and one SQLMesh state) in whatever directory pytest
    was started from.
    """
    project = tmp_path / source.name
    shutil.copytree(source, project)
    config = project / "config.yaml"
    config.write_text(
        config.read_text().replace("database: db.duckdb", f"database: {project / 'db.duckdb'}")
    )
    return project


def _apply_plan(project_path: str, allow_destructive=None):
    from sqlmesh import Context
    from sqlmesh.utils import sys_path

    with sys_path(Path(project_path)):
        ctx = Context(paths=[project_path])
        kwargs = dict(environment="prod", no_prompts=True, auto_apply=True)
        if allow_destructive:
            kwargs["allow_destructive_models"] = allow_destructive
        ctx.plan(**kwargs)
    return ctx


def _remove_intervals(ctx, model_substrings: list[str], days_back: int = 2):
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    cutoff_ms = now_ms - days_back * 86400000
    for _sid, snap in ctx.snapshots.items():
        name = str(snap.name)
        if any(sub in name for sub in model_substrings):
            ctx.state_sync.remove_intervals([(snap, (cutoff_ms, now_ms))])


@pytest.fixture()
def executor():
    ex = SQLMeshExecutor()
    yield ex
    ex.close()


@pytest.fixture()
def simple_project(tmp_path):
    project = _copy_project(SIMPLE_PROJECT, tmp_path)
    ctx = _apply_plan(str(project))
    ctx.close()
    return str(project)


@pytest.fixture()
def simple_project_with_gaps(tmp_path):
    project = _copy_project(SIMPLE_PROJECT, tmp_path)
    ctx = _apply_plan(str(project))
    _remove_intervals(ctx, ["events_by_day", "daily_summary"])
    ctx.close()
    return str(project)


@pytest.fixture()
def complex_project(tmp_path):
    project = _copy_project(COMPLEX_PROJECT, tmp_path)
    ctx = _apply_plan(str(project), allow_destructive=["test_db.mart_user_dim"])
    ctx.close()
    return str(project)


@pytest.fixture()
def complex_project_with_gaps(tmp_path):
    project = _copy_project(COMPLEX_PROJECT, tmp_path)
    ctx = _apply_plan(str(project), allow_destructive=["test_db.mart_user_dim"])
    _remove_intervals(ctx, [
        "int_events_hourly", "int_user_sessions",
        "mart_daily_events", "mart_user_activity",
        "mart_events_wide", "mart_events_summary",
    ])
    ctx.close()
    return str(project)
