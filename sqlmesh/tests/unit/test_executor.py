"""Integration tests for dagctl-sqlmesh executor against the simple DuckDB test project."""

from datetime import datetime, timezone

import pytest

from dagctl.models import IntervalTask, TaskState, make_task_id
from dagctl_sqlmesh import SQLMeshExecutor


class TestGetDag:
    def test_returns_all_models(self, executor, simple_project):
        dag = executor.get_dag(simple_project, "prod")
        fqns = {m.fqn for m in dag.models}
        assert len(dag.models) == 3
        assert any("raw_events" in f for f in fqns)
        assert any("events_by_day" in f for f in fqns)
        assert any("daily_summary" in f for f in fqns)

    def test_returns_edges(self, executor, simple_project):
        dag = executor.get_dag(simple_project, "prod")
        assert len(dag.edges) == 2
        edge_names = [
            (s.split(".")[-1].strip('"'), d.split(".")[-1].strip('"'))
            for s, d in dag.edges
        ]
        assert ("events_by_day", "daily_summary") in edge_names
        assert ("raw_events", "events_by_day") in edge_names

    def test_model_types(self, executor, simple_project):
        dag = executor.get_dag(simple_project, "prod")
        types_by_name = {
            m.fqn.split(".")[-1].strip('"'): m.model_type for m in dag.models
        }
        assert types_by_name["raw_events"] == "FULL"
        assert types_by_name["events_by_day"] == "INCREMENTAL_BY_TIME_RANGE"
        assert types_by_name["daily_summary"] == "INCREMENTAL_BY_TIME_RANGE"


class TestCheckIntervals:
    def test_no_intervals_after_fresh_plan(self, executor, simple_project):
        tasks = executor.check_intervals(simple_project, "prod")
        assert tasks == []

    def test_finds_tasks_with_missing_intervals(self, executor, simple_project_with_gaps):
        tasks = executor.check_intervals(simple_project_with_gaps, "prod")
        assert len(tasks) >= 2
        model_names = {t.model_fqn for t in tasks}
        assert any("events_by_day" in m for m in model_names)
        assert any("daily_summary" in m for m in model_names)

    def test_dependency_edges_wired(self, executor, simple_project_with_gaps):
        tasks = executor.check_intervals(simple_project_with_gaps, "prod")
        task_by_id = {t.task_id: t for t in tasks}
        summary_tasks = [t for t in tasks if "daily_summary" in t.model_fqn]

        assert len(summary_tasks) >= 1
        for st in summary_tasks:
            assert len(st.dependencies) > 0
            for dep_id in st.dependencies:
                assert "events_by_day" in task_by_id[dep_id].model_fqn

    def test_root_tasks_have_no_deps(self, executor, simple_project_with_gaps):
        tasks = executor.check_intervals(simple_project_with_gaps, "prod")
        events_tasks = [t for t in tasks if "events_by_day" in t.model_fqn]
        for t in events_tasks:
            assert len(t.dependencies) == 0


class TestExecute:
    def test_execute_real_interval(self, executor, simple_project_with_gaps):
        tasks = executor.check_intervals(simple_project_with_gaps, "prod")
        root_tasks = [t for t in tasks if not t.dependencies]
        assert len(root_tasks) >= 1

        result = executor.execute(root_tasks[0], simple_project_with_gaps, "prod")
        assert result.status == "succeeded"
        assert result.task_id == root_tasks[0].task_id
        assert result.duration_ms is not None
        assert result.duration_ms >= 0

    def test_execute_downstream_after_upstream(self, executor, simple_project_with_gaps):
        tasks = executor.check_intervals(simple_project_with_gaps, "prod")
        root_tasks = [t for t in tasks if not t.dependencies]
        dep_tasks = [t for t in tasks if t.dependencies]

        for t in root_tasks:
            result = executor.execute(t, simple_project_with_gaps, "prod")
            assert result.status == "succeeded"

        for t in dep_tasks:
            result = executor.execute(t, simple_project_with_gaps, "prod")
            assert result.status == "succeeded"

    def test_execute_already_backfilled(self, executor, simple_project):
        dag = executor.get_dag(simple_project, "prod")
        events_fqn = next(m.fqn for m in dag.models if "events_by_day" in m.fqn)

        start_ms = int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        end_ms = int(datetime(2024, 1, 2, tzinfo=timezone.utc).timestamp() * 1000)
        tid = make_task_id(events_fqn, start_ms, end_ms)

        task = IntervalTask(
            task_id=tid,
            run_id="test-run",
            model_fqn=events_fqn,
            interval_start_ms=start_ms,
            interval_end_ms=end_ms,
            state=TaskState.RUNNING,
            dependencies=frozenset(),
        )

        result = executor.execute(task, simple_project, "prod")
        assert result.status == "succeeded"
        assert result.task_id == tid


class TestProtocolConformance:
    def test_implements_executor_protocol(self):
        from dagctl.executor import Executor

        assert isinstance(SQLMeshExecutor(), Executor)
