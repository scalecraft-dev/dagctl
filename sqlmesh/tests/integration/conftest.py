"""Integration test fixtures — requires Kind cluster with Postgres."""

import shutil
import socket
from datetime import datetime, timezone
from pathlib import Path

import pytest

from dagctl_sqlmesh import SQLMeshExecutor

INTEGRATION_DIR = Path(__file__).parent
PROJECT_DIR = INTEGRATION_DIR / "project"

PG_HOST = "localhost"
PG_PORT = 54320


def _pg_ready() -> bool:
    try:
        with socket.create_connection((PG_HOST, PG_PORT), timeout=2):
            return True
    except OSError:
        return False


@pytest.fixture(scope="session", autouse=True)
def require_pg():
    if not _pg_ready():
        pytest.skip(
            f"Postgres not reachable at {PG_HOST}:{PG_PORT} "
            "— run 'make up' in tests/integration/"
        )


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
def pg_project(tmp_path):
    """Complex project with Postgres state backend."""
    project = tmp_path / "complex_project"
    shutil.copytree(PROJECT_DIR, project)
    ctx = _apply_plan(str(project), allow_destructive=["test_db.mart_user_dim"])
    ctx.close()
    return str(project)


@pytest.fixture()
def pg_project_with_gaps(tmp_path):
    """Complex project with Postgres state backend and missing intervals."""
    project = tmp_path / "complex_project"
    shutil.copytree(PROJECT_DIR, project)
    ctx = _apply_plan(str(project), allow_destructive=["test_db.mart_user_dim"])
    _remove_intervals(ctx, [
        "int_events_hourly", "int_user_sessions",
        "mart_daily_events", "mart_user_activity",
        "mart_events_wide", "mart_events_summary",
    ])
    ctx.close()
    return str(project)
