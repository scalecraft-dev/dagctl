"""Tests for fan-in and fan-out dependency patterns.

Fan-in:  mart_user_activity depends on BOTH int_events_hourly AND int_user_sessions
Fan-out: mart_events_wide AND mart_events_summary both depend on mart_daily_events
"""

from collections import defaultdict


def _short_name(fqn: str) -> str:
    return fqn.split(".")[-1].strip('"')


def _tasks_by_model(tasks):
    by_model = defaultdict(list)
    for t in tasks:
        by_model[_short_name(t.model_fqn)].append(t)
    return dict(by_model)


def _dep_model_names(task, task_by_id):
    return {_short_name(task_by_id[dep_id].model_fqn) for dep_id in task.dependencies}


class TestFanIn:
    def test_user_activity_depends_on_both_hourly_models(
        self, executor, complex_project_with_gaps
    ):
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        task_by_id = {t.task_id: t for t in tasks}

        assert len(by_model.get("mart_user_activity", [])) >= 1
        for t in by_model["mart_user_activity"]:
            dep_names = _dep_model_names(t, task_by_id)
            assert "int_events_hourly" in dep_names
            assert "int_user_sessions" in dep_names

    def test_fan_in_has_deps_from_multiple_upstream_models(
        self, executor, complex_project_with_gaps
    ):
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        task_by_id = {t.task_id: t for t in tasks}

        assert len(by_model["mart_user_activity"]) >= 1
        for t in by_model["mart_user_activity"]:
            dep_names = _dep_model_names(t, task_by_id)
            assert len(dep_names) >= 2


class TestFanOut:
    def test_both_downstream_depend_on_same_upstream(
        self, executor, complex_project_with_gaps
    ):
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        task_by_id = {t.task_id: t for t in tasks}

        assert len(by_model.get("mart_events_wide", [])) >= 1
        assert len(by_model.get("mart_events_summary", [])) >= 1

        for t in by_model["mart_events_wide"]:
            dep_names = _dep_model_names(t, task_by_id)
            assert "mart_daily_events" in dep_names

        for t in by_model["mart_events_summary"]:
            dep_names = _dep_model_names(t, task_by_id)
            assert "mart_daily_events" in dep_names

    def test_fan_out_siblings_do_not_depend_on_each_other(
        self, executor, complex_project_with_gaps
    ):
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)

        wide_ids = {t.task_id for t in by_model["mart_events_wide"]}
        summary_ids = {t.task_id for t in by_model["mart_events_summary"]}

        for t in by_model["mart_events_wide"]:
            assert not t.dependencies & summary_ids

        for t in by_model["mart_events_summary"]:
            assert not t.dependencies & wide_ids

    def test_execute_fan_out_pipeline(self, executor, complex_project_with_gaps):
        """Execute daily_events then both fan-out downstream models."""
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        task_by_id = {t.task_id: t for t in tasks}

        daily_task = by_model["mart_daily_events"][0]
        hourly_deps = [task_by_id[dep_id] for dep_id in daily_task.dependencies]
        for h in hourly_deps:
            result = executor.execute(h, complex_project_with_gaps, "prod")
            assert result.status == "succeeded"

        result = executor.execute(daily_task, complex_project_with_gaps, "prod")
        assert result.status == "succeeded"

        wide_task = by_model["mart_events_wide"][0]
        result = executor.execute(wide_task, complex_project_with_gaps, "prod")
        assert result.status == "succeeded"

        summary_task = by_model["mart_events_summary"][0]
        result = executor.execute(summary_task, complex_project_with_gaps, "prod")
        assert result.status == "succeeded"
