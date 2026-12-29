"""The scheduler's view of the project comes from environment state, not files.

The image a scheduler or worker runs from can be older or newer than the plan
that was last applied, and the project's cache directory can be a mounted
volume. Neither may change what runs, or in which order.
"""

import shutil
import time
from pathlib import Path

import pytest
from sqlmesh import Context
from sqlmesh.utils import sys_path

from dagctl_sqlmesh import SQLMeshExecutor
from dagctl_sqlmesh.graph import TaskGraphBuilder

HOUR = 3_600_000
DAY = 24 * HOUR


def _edges(tasks):
    by_id = {t.task_id: t for t in tasks}
    return {
        (
            (by_id[dep].model_fqn, by_id[dep].interval_start_ms),
            (t.model_fqn, t.interval_start_ms),
        )
        for t in tasks
        for dep in t.dependencies
    }


def _work(tasks):
    return {(t.model_fqn, t.interval_start_ms, t.interval_end_ms) for t in tasks}


def test_work_done_by_another_process_is_seen_on_the_next_check(simple_project_with_gaps):
    scheduler, worker = SQLMeshExecutor(), SQLMeshExecutor()
    try:
        before = scheduler.check_intervals(simple_project_with_gaps, "prod")
        task = next(t for t in before if not t.dependencies)

        result = worker.execute(task, simple_project_with_gaps, "prod")
        assert result.status == "succeeded", result.error_message

        after = scheduler.check_intervals(simple_project_with_gaps, "prod")
        done = (task.model_fqn, task.interval_start_ms, task.interval_end_ms)
        assert done in _work(before)
        assert done not in _work(after)
        assert _work(after) == _work(before) - {done}
    finally:
        scheduler.close()
        worker.close()


def test_checking_intervals_does_not_delete_the_cache_directory(
    executor, simple_project_with_gaps
):
    """The cache directory may be a volume mount point, which cannot be removed."""
    marker = Path(simple_project_with_gaps) / ".cache" / "keep-me"
    marker.parent.mkdir(exist_ok=True)
    marker.write_text("x")

    executor.check_intervals(simple_project_with_gaps, "prod")
    executor.check_intervals(simple_project_with_gaps, "prod")

    assert marker.exists()


def test_order_and_execution_follow_the_environment_not_the_files_on_disk(
    complex_project_with_gaps,
):
    """An image whose model files differ from the applied plan (here: gone
    entirely) still plans the same graph and runs the environment's models."""
    with_files = SQLMeshExecutor()
    try:
        expected = with_files.check_intervals(complex_project_with_gaps, "prod")
    finally:
        with_files.close()
    assert _edges(expected), "fixture should produce dependencies"

    shutil.rmtree(Path(complex_project_with_gaps) / "models")
    shutil.rmtree(Path(complex_project_with_gaps) / ".cache", ignore_errors=True)

    without_files = SQLMeshExecutor()
    try:
        tasks = without_files.check_intervals(complex_project_with_gaps, "prod")
        assert _work(tasks) == _work(expected)
        assert _edges(tasks) == _edges(expected)

        task = next(t for t in tasks if not t.dependencies)
        result = without_files.execute(task, complex_project_with_gaps, "prod")
        assert result.status == "succeeded", result.error_message
    finally:
        without_files.close()


@pytest.fixture()
def late_starting_upstream_project(tmp_path):
    """`up` (full refresh, starts yesterday) feeds `down` (daily, starts three
    days ago). Applied without backfill, so `up` has never been loaded."""
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "config.yaml").write_text(
        "gateways:\n  local:\n    connection:\n      type: duckdb\n"
        f"      database: {project / 'db.duckdb'}\n"
        "default_gateway: local\nmodel_defaults:\n  dialect: duckdb\n"
    )
    (project / "models" / "up.sql").write_text(
        "MODEL (name t.up, kind FULL, cron '@daily');\nSELECT 1 AS x\n"
    )
    (project / "models" / "down.sql").write_text(
        "MODEL (name t.down, kind INCREMENTAL_BY_TIME_RANGE (time_column ds), "
        "cron '@daily', start '3 days ago');\n"
        "SELECT x, @start_ds::DATE AS ds FROM t.up\n"
    )
    with sys_path(project):
        ctx = Context(paths=[str(project)])
        ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
        ctx.close()
    return str(project)


def test_nothing_runs_before_an_upstream_that_has_never_been_loaded(
    executor, late_starting_upstream_project
):
    tasks = executor.check_intervals(late_starting_upstream_project, "prod")
    up = [t for t in tasks if t.model_fqn.endswith('"up"')]
    down = [t for t in tasks if t.model_fqn.endswith('"down"')]
    assert len(up) == 1 and len(down) == 3

    for task in down:
        assert up[0].task_id in task.dependencies, (
            f"down[{task.interval_start_ms}] could run against an empty upstream table"
        )


def test_loaded_upstream_is_not_waited_for_outside_its_pending_intervals(
    executor, late_starting_upstream_project
):
    first = executor.check_intervals(late_starting_upstream_project, "prod")
    up = next(t for t in first if t.model_fqn.endswith('"up"'))
    assert executor.execute(up, late_starting_upstream_project, "prod").status == "succeeded"

    tasks = executor.check_intervals(late_starting_upstream_project, "prod")

    assert all(not t.model_fqn.endswith('"up"') for t in tasks)
    assert all(not t.dependencies for t in tasks)


class TestBuildTaskGraph:
    def _builder(self):
        return TaskGraphBuilder(ctx=None, environment="prod")

    def test_never_loaded_upstream_gets_an_edge_only_where_intervals_do_not_line_up(self):
        raw = {
            "up": [(2 * DAY, 3 * DAY)],
            "down": [(0, DAY), (DAY, 2 * DAY), (2 * DAY, 3 * DAY)],
        }
        tasks = self._builder()._build_task_graph(raw, {"down": {"up"}}, never_loaded={"up"})
        by_start = {t.interval_start_ms: t for t in tasks if t.model_fqn == "down"}
        up_id = next(t.task_id for t in tasks if t.model_fqn == "up")

        assert all(t.dependencies == frozenset({up_id}) for t in by_start.values())

    def test_loaded_upstream_keeps_plain_containment(self):
        raw = {
            "up": [(2 * DAY, 3 * DAY)],
            "down": [(0, DAY), (DAY, 2 * DAY), (2 * DAY, 3 * DAY)],
        }
        tasks = self._builder()._build_task_graph(raw, {"down": {"up"}}, never_loaded=set())
        deps = {t.interval_start_ms: len(t.dependencies) for t in tasks if t.model_fqn == "down"}

        assert deps == {0: 0, DAY: 0, 2 * DAY: 1}

    def test_large_backfill_graph_is_built_in_reasonable_time(self):
        """Three and a half years of hourly intervals for two chained models,
        plus a daily rollup. Comparing every pair of intervals would take
        hundreds of millions of steps per model pair."""
        hours = 30_000
        hourly = [(h * HOUR, (h + 1) * HOUR) for h in range(hours)]
        daily = [(d * DAY, (d + 1) * DAY) for d in range(hours // 24)]
        raw = {"a_hourly": hourly, "b_hourly": list(hourly), "c_daily": daily}
        deps = {"b_hourly": {"a_hourly"}, "c_daily": {"b_hourly"}}

        started = time.monotonic()
        tasks = self._builder()._build_task_graph(raw, deps)
        elapsed = time.monotonic() - started

        edges = sum(len(t.dependencies) for t in tasks)
        assert len(tasks) == 2 * hours + hours // 24
        assert edges == hours + (hours // 24) * 24
        assert elapsed < 30, f"graph construction took {elapsed:.1f}s"


@pytest.fixture()
def unaligned_start_project(tmp_path):
    """A daily model whose start falls part-way through a day, three days ago."""
    from datetime import datetime, timedelta, timezone

    start = datetime.now(timezone.utc).replace(
        hour=10, minute=30, second=0, microsecond=0
    ) - timedelta(days=3)
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "config.yaml").write_text(
        "gateways:\n  local:\n    connection:\n      type: duckdb\n"
        f"      database: {project / 'db.duckdb'}\n"
        "default_gateway: local\nmodel_defaults:\n  dialect: duckdb\n"
    )
    (project / "models" / "d.sql").write_text(
        "MODEL (name t.d, kind INCREMENTAL_BY_TIME_RANGE (time_column ds), cron '@daily', "
        f"start '{start:%Y-%m-%d %H:%M:%S}');\n"
        "SELECT @start_ds::DATE AS ds, 1 AS n\n"
    )
    with sys_path(project):
        ctx = Context(paths=[str(project)])
        ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
        ctx.close()
    return str(project), int(start.timestamp() * 1000)


def test_first_interval_that_begins_before_the_model_start_is_joined_to_the_next(
    executor, unaligned_start_project
):
    """SQLMesh will not run that first, partial day by itself (what is left of
    it after the start is shorter than a day), but it does fill it together
    with the day after. Planned alone it was a worker that did nothing and
    was dispatched again every cycle; dropped, the day was never filled."""
    project, start_ms = unaligned_start_project

    tasks = sorted(executor.check_intervals(project, "prod"), key=lambda t: t.interval_start_ms)

    assert len(tasks) == 2
    joined, last = tasks
    assert joined.interval_start_ms < start_ms < joined.interval_end_ms
    assert joined.interval_end_ms - joined.interval_start_ms == 2 * DAY
    assert last.interval_start_ms == joined.interval_end_ms
    assert last.interval_end_ms - last.interval_start_ms == DAY


def test_running_everything_planned_leaves_nothing_planned(executor, unaligned_start_project):
    project, _ = unaligned_start_project

    for task in executor.check_intervals(project, "prod"):
        result = executor.execute(task, project, "prod")
        assert result.status == "succeeded", result.error_message

    assert executor.check_intervals(project, "prod") == []


# ---------------------------------------------------------------------------
# Environment that does not exist, and task versions
# ---------------------------------------------------------------------------


def _unplanned_project(tmp_path) -> str:
    project = tmp_path / "unplanned"
    (project / "models").mkdir(parents=True)
    (project / "config.yaml").write_text(
        "gateways:\n  local:\n    connection:\n      type: duckdb\n"
        f"      database: {project / 'db.duckdb'}\n"
        "default_gateway: local\nmodel_defaults:\n  dialect: duckdb\n"
    )
    (project / "models" / "m.sql").write_text(
        "MODEL (name t.m, kind FULL, cron '@daily');\nSELECT 1 AS x\n"
    )
    return str(project)


def test_project_with_no_plan_applied_reports_a_missing_environment(executor, tmp_path):
    from dagctl.executor import EnvironmentNotReadyError

    with pytest.raises(EnvironmentNotReadyError, match="'prod' does not exist"):
        executor.check_intervals(_unplanned_project(tmp_path), "prod")


def test_unknown_environment_name_reports_a_missing_environment(executor, simple_project):
    from dagctl.executor import EnvironmentNotReadyError

    with pytest.raises(EnvironmentNotReadyError, match="'staging' does not exist"):
        executor.check_intervals(simple_project, "staging")


def test_task_version_changes_when_the_model_definition_does(late_starting_upstream_project):
    project = late_starting_upstream_project

    def versions():
        executor = SQLMeshExecutor()
        try:
            tasks = executor.check_intervals(project, "prod")
        finally:
            executor.close()
        return {t.model_fqn.split(".")[-1].strip('"'): t.version for t in tasks}

    before = versions()
    assert before["up"] and before["down"]

    (Path(project) / "models" / "up.sql").write_text(
        "MODEL (name t.up, kind FULL, cron '@daily');\nSELECT 2 AS x\n"
    )
    with sys_path(Path(project)):
        ctx = Context(paths=[project])
        ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
        ctx.close()

    after = versions()
    assert after["up"] != before["up"], "a changed model must get a new version"


# ---------------------------------------------------------------------------
# One task per interval only where intervals are independent
# ---------------------------------------------------------------------------


@pytest.fixture()
def mixed_kinds_project(tmp_path):
    """Four daily models, three days due each, applied without backfill."""
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "config.yaml").write_text(
        "gateways:\n  local:\n    connection:\n      type: duckdb\n"
        f"      database: {project / 'db.duckdb'}\n"
        "default_gateway: local\nmodel_defaults:\n  dialect: duckdb\n  start: 3 days ago\n"
    )
    models = {
        "partitioned": (
            "kind INCREMENTAL_BY_TIME_RANGE (time_column ds)",
            "SELECT @start_ds::DATE AS ds, 1 AS n",
        ),
        "rebuilt": ("kind FULL", "SELECT COUNT(*) AS days FROM t.partitioned"),
        "keyed": (
            "kind INCREMENTAL_BY_UNIQUE_KEY (unique_key id)",
            "SELECT 1 AS id, @end_ds::DATE AS seen",
        ),
        "running_total": (
            "kind INCREMENTAL_BY_TIME_RANGE (time_column ds, batch_size 1), "
            "columns (ds DATE, total INT)",
            "SELECT @start_ds::DATE AS ds, "
            "(COALESCE((SELECT MAX(total) FROM t.running_total), 0) + 1)::INT AS total",
        ),
    }
    for name, (kind, query) in models.items():
        (project / "models" / f"{name}.sql").write_text(
            f"MODEL (name t.{name}, {kind}, cron '@daily');\n{query}\n"
        )
    with sys_path(project):
        ctx = Context(paths=[str(project)])
        ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
        ctx.close()
    return str(project)


def _by_model(tasks):
    grouped = {}
    for task in tasks:
        grouped.setdefault(task.model_fqn.split(".")[-1].strip('"'), []).append(task)
    return {name: sorted(ts, key=lambda t: t.interval_start_ms) for name, ts in grouped.items()}


def test_only_independent_intervals_become_separate_tasks(executor, mixed_kinds_project):
    tasks = _by_model(executor.check_intervals(mixed_kinds_project, "prod"))

    assert len(tasks["partitioned"]) == 3
    for name in ("rebuilt", "keyed", "running_total"):
        (task,) = tasks[name]
        assert task.interval_start_ms == tasks["partitioned"][0].interval_start_ms, name
        assert task.interval_end_ms == tasks["partitioned"][-1].interval_end_ms, name


def test_full_refresh_waits_for_every_interval_it_will_read(executor, mixed_kinds_project):
    tasks = _by_model(executor.check_intervals(mixed_kinds_project, "prod"))

    assert tasks["rebuilt"][0].dependencies == frozenset(
        t.task_id for t in tasks["partitioned"]
    )


def test_running_a_merged_task_fills_the_whole_stretch(executor, mixed_kinds_project):
    def run_all():
        remaining = executor.check_intervals(mixed_kinds_project, "prod")
        done: set[str] = set()
        while remaining:
            ready = [t for t in remaining if t.dependencies <= done]
            assert ready, "tasks are waiting on each other"
            for task in ready:
                result = executor.execute(task, mixed_kinds_project, "prod")
                assert result.status == "succeeded", (task.model_fqn, result.error_message)
                done.add(task.task_id)
            remaining = [t for t in remaining if t.task_id not in done]

    run_all()

    assert executor.check_intervals(mixed_kinds_project, "prod") == []
    with sys_path(Path(mixed_kinds_project)):
        ctx = Context(paths=[mixed_kinds_project])
    try:
        assert ctx.engine_adapter.fetchall("SELECT days FROM t.rebuilt") == [(3,)]
        # processed in order, one day at a time, each reading the one before
        assert ctx.engine_adapter.fetchall(
            "SELECT total FROM t.running_total ORDER BY ds"
        ) == [(1,), (2,), (3,)]
    finally:
        ctx.close()


def test_merge_keeps_separate_stretches_apart():
    from dagctl_sqlmesh.graph import _merge_contiguous

    assert _merge_contiguous([(DAY, 2 * DAY), (0, DAY), (3 * DAY, 4 * DAY)]) == [
        (0, 2 * DAY),
        (3 * DAY, 4 * DAY),
    ]


def test_scheduling_and_running_never_read_the_projects_model_files(
    executor, complex_project_with_gaps
):
    """Reading every model costs seconds to minutes and hundreds of megabytes,
    in every worker Job. Nothing here needs it: the work comes from state."""
    tasks = executor.check_intervals(complex_project_with_gaps, "prod")
    task = next(t for t in tasks if not t.dependencies)
    assert executor.execute(task, complex_project_with_gaps, "prod").status == "succeeded"
    executor.run_janitor(complex_project_with_gaps)

    assert len(executor._ctx.models) == 0
    assert len(executor.get_dag(complex_project_with_gaps, "prod").models) > 0
