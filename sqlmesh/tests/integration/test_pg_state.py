"""Executor tests against Postgres state backend.

Validates that check_intervals, execute, and get_dag work identically
whether state is stored in DuckDB (unit tests) or PostgreSQL (here).
"""

import pytest
from collections import defaultdict

pytestmark = pytest.mark.integration


def _short_name(fqn: str) -> str:
    return fqn.split(".")[-1].strip('"')


def _tasks_by_model(tasks):
    by_model = defaultdict(list)
    for t in tasks:
        by_model[_short_name(t.model_fqn)].append(t)
    return dict(by_model)


class TestCheckIntervalsWithPG:
    def test_detects_gaps(self, executor, pg_project_with_gaps):
        tasks = executor.check_intervals(pg_project_with_gaps, "prod")
        assert len(tasks) > 0

    def test_no_gaps_returns_empty(self, executor, pg_project):
        tasks = executor.check_intervals(pg_project, "prod")
        assert len(tasks) == 0

    def test_cross_grain_deps_with_pg(self, executor, pg_project_with_gaps):
        tasks = executor.check_intervals(pg_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        task_by_id = {t.task_id: t for t in tasks}

        assert len(by_model.get("mart_daily_events", [])) >= 1
        for daily_task in by_model["mart_daily_events"]:
            assert len(daily_task.dependencies) > 0
            for dep_id in daily_task.dependencies:
                dep = task_by_id[dep_id]
                assert _short_name(dep.model_fqn) == "int_events_hourly"

    def test_fan_in_deps_with_pg(self, executor, pg_project_with_gaps):
        tasks = executor.check_intervals(pg_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        task_by_id = {t.task_id: t for t in tasks}

        assert len(by_model.get("mart_user_activity", [])) >= 1
        for t in by_model["mart_user_activity"]:
            dep_names = {_short_name(task_by_id[d].model_fqn) for d in t.dependencies}
            assert "int_events_hourly" in dep_names
            assert "int_user_sessions" in dep_names


class TestExecuteWithPG:
    def test_execute_hourly_task(self, executor, pg_project_with_gaps):
        tasks = executor.check_intervals(pg_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        hourly_task = by_model["int_events_hourly"][0]
        result = executor.execute(hourly_task, pg_project_with_gaps, "prod")
        assert result.status == "succeeded"
        assert result.duration_ms is not None

    def test_execute_daily_after_hourly_deps(self, executor, pg_project_with_gaps):
        tasks = executor.check_intervals(pg_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        task_by_id = {t.task_id: t for t in tasks}

        daily_task = by_model["mart_daily_events"][0]
        hourly_deps = [task_by_id[dep_id] for dep_id in daily_task.dependencies]
        for h in hourly_deps:
            result = executor.execute(h, pg_project_with_gaps, "prod")
            assert result.status == "succeeded"

        result = executor.execute(daily_task, pg_project_with_gaps, "prod")
        assert result.status == "succeeded"


class TestGetDagWithPG:
    def test_returns_dag_info(self, executor, pg_project):
        dag = executor.get_dag(pg_project, "prod")
        assert len(dag.models) > 0
        assert len(dag.edges) > 0

    def test_dag_includes_views_with_correct_type(self, executor, pg_project):
        dag = executor.get_dag(pg_project, "prod")
        types = {m.fqn.split(".")[-1].strip('"'): m.model_type for m in dag.models}
        assert types["stg_events"] == "VIEW"
        assert types["stg_users"] == "VIEW"
        assert types["rpt_executive_dashboard"] == "VIEW"
