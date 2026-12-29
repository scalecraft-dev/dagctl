"""Tests for cross-grain interval containment.

Validates that hourly upstream tasks correctly map as dependencies
to daily downstream tasks via the overlap check in graph.py.
"""

from collections import defaultdict


def _short_name(fqn: str) -> str:
    return fqn.split(".")[-1].strip('"')


def _tasks_by_model(tasks):
    by_model = defaultdict(list)
    for t in tasks:
        by_model[_short_name(t.model_fqn)].append(t)
    return dict(by_model)


class TestCrossGrainDependencies:
    def test_daily_depends_on_hourly(self, executor, complex_project_with_gaps):
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        task_by_id = {t.task_id: t for t in tasks}

        assert len(by_model.get("mart_daily_events", [])) >= 1
        assert len(by_model.get("int_events_hourly", [])) >= 1

        for daily_task in by_model["mart_daily_events"]:
            assert len(daily_task.dependencies) > 0
            for dep_id in daily_task.dependencies:
                dep = task_by_id[dep_id]
                assert _short_name(dep.model_fqn) == "int_events_hourly"

    def test_hourly_tasks_overlap_daily_interval(self, executor, complex_project_with_gaps):
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        task_by_id = {t.task_id: t for t in tasks}

        assert len(by_model["mart_daily_events"]) >= 1
        for daily_task in by_model["mart_daily_events"]:
            d_start = daily_task.interval_start_ms
            d_end = daily_task.interval_end_ms

            dep_hourly = [
                task_by_id[dep_id] for dep_id in daily_task.dependencies
            ]
            assert len(dep_hourly) >= 1
            for h in dep_hourly:
                assert h.interval_start_ms < d_end, "hourly start must be before daily end"
                assert h.interval_end_ms > d_start, "hourly end must be after daily start"

    def test_daily_depends_on_many_hourly_tasks(self, executor, complex_project_with_gaps):
        """Each daily task covering a full day should depend on ~24 hourly tasks."""
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)

        assert len(by_model["mart_daily_events"]) >= 1
        full_day_deps = max(
            len(t.dependencies) for t in by_model["mart_daily_events"]
        )
        # A full day has 24 hourly intervals; partial days may have fewer
        assert full_day_deps >= 10

    def test_hourly_tasks_have_no_daily_deps(self, executor, complex_project_with_gaps):
        tasks = executor.check_intervals(complex_project_with_gaps, "prod")
        by_model = _tasks_by_model(tasks)
        task_by_id = {t.task_id: t for t in tasks}

        assert len(by_model["int_events_hourly"]) >= 1
        for hourly_task in by_model["int_events_hourly"]:
            for dep_id in hourly_task.dependencies:
                dep = task_by_id[dep_id]
                assert _short_name(dep.model_fqn) != "mart_daily_events"

    def test_execute_cross_grain_pipeline(self, executor, complex_project_with_gaps):
        """Execute one daily task after its hourly dependencies."""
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
        assert result.duration_ms is not None
