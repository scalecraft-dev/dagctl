"""Tests for VIEW-through dependency resolution.

Validates that VIEW and EMBEDDED models are:
1. Never returned as interval tasks
2. Correctly resolved through when computing dependencies
"""

from collections import defaultdict


def _short_name(fqn: str) -> str:
    return fqn.split(".")[-1].strip('"')


def _tasks_by_model(tasks):
    by_model = defaultdict(list)
    for t in tasks:
        by_model[_short_name(t.model_fqn)].append(t)
    return dict(by_model)


VIEW_MODELS = {"stg_events", "stg_users", "stg_enriched_events", "rpt_executive_dashboard"}


class TestViewSkipping:
    def test_views_never_appear_as_tasks(self, executor, complex_project_with_gaps):
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        task_models = {_short_name(t.model_fqn) for t in tasks}
        for view_model in VIEW_MODELS:
            assert view_model not in task_models

    def test_embedded_never_appears_as_task(self, executor, complex_project_with_gaps):
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        task_models = {_short_name(t.model_fqn) for t in tasks}
        assert "stg_enriched_events" not in task_models

    def test_views_in_dag_but_not_in_tasks(self, executor, complex_project_with_gaps):
        """get_dag includes VIEWs in the model list, but check_intervals excludes them."""
        dag = executor.get_dag(complex_project_with_gaps, "prod")
        dag_models = {_short_name(m.fqn) for m in dag.models}
        assert "stg_events" in dag_models
        assert "stg_users" in dag_models
        assert "rpt_executive_dashboard" in dag_models

        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        task_models = {_short_name(t.model_fqn) for t in tasks}
        for view_model in VIEW_MODELS:
            assert view_model not in task_models


class TestViewThroughResolution:
    def test_hourly_depends_on_nothing_when_sources_fully_backfilled(
        self, executor, complex_project_with_gaps
    ):
        """int_events_hourly depends on stg_enriched_events (EMBEDDED) ->
        stg_events (VIEW) -> src_events (FULL). Since src_events is FULL
        and fully backfilled, hourly tasks should have no dependencies."""
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)

        for t in by_model.get("int_events_hourly", []):
            assert len(t.dependencies) == 0

    def test_user_sessions_resolved_through_view(
        self, executor, complex_project_with_gaps
    ):
        """int_user_sessions depends on stg_events (VIEW) -> src_events (FULL).
        Since src_events is fully backfilled, no dependencies."""
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)

        for t in by_model.get("int_user_sessions", []):
            assert len(t.dependencies) == 0


class TestDagModelTypes:
    def test_view_model_type_reported(self, executor, complex_project):
        dag = executor.get_dag(complex_project, "prod")
        types = {_short_name(m.fqn): m.model_type for m in dag.models}
        assert types["stg_events"] == "VIEW"
        assert types["stg_users"] == "VIEW"
        assert types["rpt_executive_dashboard"] == "VIEW"

    def test_embedded_model_type_reported(self, executor, complex_project):
        dag = executor.get_dag(complex_project, "prod")
        types = {_short_name(m.fqn): m.model_type for m in dag.models}
        assert types["stg_enriched_events"] == "EMBEDDED"

    def test_scd_model_type_reported(self, executor, complex_project):
        dag = executor.get_dag(complex_project, "prod")
        types = {_short_name(m.fqn): m.model_type for m in dag.models}
        assert types["mart_user_dim"] == "SCD_TYPE_2"
