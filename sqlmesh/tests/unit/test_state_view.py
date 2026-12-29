"""dagctl reads from SQLMesh state only what the job at hand needs.

SQLMesh reads and parses every snapshot of an environment whenever it runs or
inspects it. Doing that for every task, in every worker Job, costs seconds
and over a gigabyte per task at a few hundred models.
"""

import os
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import patch

from sqlmesh.core.state_sync.db.facade import EngineAdapterStateSync

from dagctl_sqlmesh import SQLMeshExecutor
from dagctl_sqlmesh.state_view import TaskScopedState, upstream_closure


def _short(name) -> str:
    return str(name).split(".")[-1].strip('"')


class _Loads:
    """Records which snapshots are read from the state store."""

    def __init__(self):
        self.requested: list[set[str]] = []
        self._original = EngineAdapterStateSync.get_snapshots

    def __enter__(self):
        loads = self

        def spy(state_sync, snapshot_ids):
            ids = list(snapshot_ids)
            loads.requested.append({_short(s.snapshot_id.name) for s in ids})
            return loads._original(state_sync, ids)

        self._patch = patch.object(EngineAdapterStateSync, "get_snapshots", spy)
        self._patch.start()
        return self

    def __exit__(self, *exc):
        self._patch.stop()

    @property
    def names(self) -> set[str]:
        return set().union(*self.requested) if self.requested else set()


def _info(name, *parents):
    return SimpleNamespace(name=name, parents=[SimpleNamespace(name=p) for p in parents])


def test_upstream_closure_is_the_model_and_everything_it_reads_transitively():
    env = SimpleNamespace(
        snapshots=[
            _info("raw"), _info("staged", "raw"), _info("mart", "staged", "dim"),
            _info("dim"), _info("unrelated", "raw"), _info("downstream", "mart"),
        ]
    )

    assert upstream_closure(env, "mart") == {"mart", "staged", "dim", "raw"}
    assert upstream_closure(env, "raw") == {"raw"}
    assert upstream_closure(env, "not in the environment") == set()


def test_task_scoped_state_trims_only_its_own_environment_and_keeps_its_plan():
    full = SimpleNamespace(
        name="prod", plan_id="plan-7", finalized_ts=123,
        snapshots=[_info("a"), _info("b"), _info("c")],
    )
    full.copy = lambda update: SimpleNamespace(**{**vars(full), "snapshots": update["snapshots_"]})
    other = SimpleNamespace(name="dev", snapshots=[_info("x")])
    state = SimpleNamespace(
        get_environment=lambda name: {"prod": full, "dev": other}.get(name)
    )

    scoped = TaskScopedState(state, "prod", {"a", "c"})

    trimmed = scoped.get_environment("prod")
    assert [s.name for s in trimmed.snapshots] == ["a", "c"]
    assert (trimmed.plan_id, trimmed.finalized_ts) == ("plan-7", 123)
    assert scoped.get_environment("dev") is other
    assert scoped.get_environment("missing") is None


def test_running_a_task_reads_only_its_model_and_what_is_upstream_of_it(
    complex_project_with_gaps,
):
    planner = SQLMeshExecutor()
    try:
        tasks = planner.check_intervals(complex_project_with_gaps, "prod")
        dag = planner.get_dag(complex_project_with_gaps, "prod")
        everything = {_short(m.fqn) for m in dag.models}
        edges = dag.edges
    finally:
        planner.close()
    task = next(t for t in tasks if not t.dependencies)

    upstream = {_short(task.model_fqn)}
    grew = True
    while grew:
        grew = False
        for parent, child in edges:
            if _short(child) in upstream and _short(parent) not in upstream:
                upstream.add(_short(parent))
                grew = True
    assert upstream < everything, "pick a task that does not read the whole project"

    worker = SQLMeshExecutor()
    try:
        with _Loads() as loads:
            result = worker.execute(task, complex_project_with_gaps, "prod")
    finally:
        worker.close()

    assert result.status == "succeeded", result.error_message
    assert loads.names, "expected the task's own snapshots to be read"
    assert loads.names <= upstream, f"read models the task does not need: {loads.names - upstream}"


def test_later_checks_reread_intervals_not_definitions(executor, complex_project_with_gaps):
    with _Loads() as first:
        before = executor.check_intervals(complex_project_with_gaps, "prod")
    assert len(first.names) > 3

    with _Loads() as later:
        again = executor.check_intervals(complex_project_with_gaps, "prod")

    assert later.requested == [], "snapshot definitions were parsed again"
    assert {t.task_id for t in again} == {t.task_id for t in before}

    # ...and what it kept is not stale: work done elsewhere is still seen.
    task = next(t for t in before if not t.dependencies)
    other = SQLMeshExecutor()
    try:
        assert other.execute(task, complex_project_with_gaps, "prod").status == "succeeded"
    finally:
        other.close()
    remaining = executor.check_intervals(complex_project_with_gaps, "prod")
    assert task.task_id not in {t.task_id for t in remaining}


def test_new_plan_is_read_afresh(executor, tmp_path):
    from pathlib import Path

    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "config.yaml").write_text(
        "gateways:\n  local:\n    connection:\n      type: duckdb\n"
        f"      database: {project / 'db.duckdb'}\n"
        "default_gateway: local\nmodel_defaults:\n  dialect: duckdb\n  start: 1 day ago\n"
    )
    (project / "models" / "a.sql").write_text(
        "MODEL (name t.a, kind FULL, cron '@daily');\nSELECT 1 AS x\n"
    )
    executor.apply(str(project), "prod", skip_backfill=True)
    first = executor.check_intervals(str(project), "prod")

    (Path(project) / "models" / "b.sql").write_text(
        "MODEL (name t.b, kind FULL, cron '@daily');\nSELECT x FROM t.a\n"
    )
    executor.apply(str(project), "prod", skip_backfill=True)
    second = executor.check_intervals(str(project), "prod")

    assert {_short(t.model_fqn) for t in first} == {"a"}
    assert {_short(t.model_fqn) for t in second} == {"a", "b"}


def test_one_loader_process_unless_told_otherwise():
    """SQLMesh would otherwise use one process per CPU core of the node,
    whatever the container's limit; that is what exceeded pods' memory."""
    code = "import os, dagctl_sqlmesh; print(os.environ['MAX_FORK_WORKERS'])"
    env = {k: v for k, v in os.environ.items() if k != "MAX_FORK_WORKERS"}

    default = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env)
    chosen = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True,
        env={**env, "MAX_FORK_WORKERS": "4"},
    )

    assert default.stdout.strip() == "1", default.stderr[-300:]
    assert chosen.stdout.strip() == "4"


def test_full_state_is_back_in_place_after_a_task_however_it_ended(
    executor, simple_project_with_gaps
):
    """The trimmed view must never outlive the run it was made for: the checks
    that follow, and the next task, need the whole environment."""
    from unittest.mock import patch

    tasks = executor.check_intervals(simple_project_with_gaps, "prod")
    task = next(t for t in tasks if not t.dependencies)

    for outcome in (RuntimeError("warehouse went away"), SystemExit(3), None):
        if outcome is None:
            executor.execute(task, simple_project_with_gaps, "prod")
        else:
            with patch.object(executor._ctx, "run", side_effect=outcome):
                executor.execute(task, simple_project_with_gaps, "prod")
        assert not isinstance(executor._ctx.state_sync, TaskScopedState), outcome
        assert not isinstance(
            getattr(executor._ctx.state_sync, "state_sync", None), TaskScopedState
        ), outcome


def test_environment_with_before_or_after_statements_is_not_trimmed(tmp_path):
    """SQLMesh runs before_all / after_all with every run and hands their
    macros the list of models it has loaded. A macro that rebuilds something
    from that list (grants, a manifest) must be given all of them."""
    from pathlib import Path

    from sqlmesh import Context
    from sqlmesh.utils import sys_path

    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "macros").mkdir()
    (project / "macros" / "__init__.py").write_text("")
    (project / "macros" / "record.py").write_text(
        "from sqlmesh import macro\n\n\n"
        "@macro()\n"
        "def record_views(evaluator):\n"
        "    names = '|'.join(sorted(str(v) for v in evaluator.views))\n"
        "    return f\"CREATE OR REPLACE TABLE meta.views AS SELECT '{names}' AS names\"\n"
    )
    (project / "config.yaml").write_text(
        "gateways:\n  local:\n    connection:\n      type: duckdb\n"
        f"      database: {project / 'db.duckdb'}\n"
        "default_gateway: local\nmodel_defaults:\n  dialect: duckdb\n  start: 1 day ago\n"
        "before_all:\n  - CREATE SCHEMA IF NOT EXISTS meta\n"
        "after_all:\n  - \"@record_views()\"\n"
    )
    for name in ("a", "b", "c"):
        (project / "models" / f"{name}.sql").write_text(
            f"MODEL (name t.{name}, kind FULL, cron '@daily');\nSELECT 1 AS x\n"
        )
    with sys_path(Path(project)):
        ctx = Context(paths=[str(project)])
        ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
        ctx.close()

    worker = SQLMeshExecutor()
    try:
        task = next(
            t for t in worker.check_intervals(str(project), "prod") if _short(t.model_fqn) == "a"
        )
        assert worker.execute(task, str(project), "prod").status == "succeeded"
    finally:
        worker.close()

    with sys_path(Path(project)):
        ctx = Context(paths=[str(project)])
    try:
        (names,) = ctx.engine_adapter.fetchall("SELECT names FROM meta.views")[0]
    finally:
        ctx.close()
    assert {_short(n) for n in names.split("|")} == {"a", "b", "c"}


def test_only_prod_snapshots_are_kept_between_checks(tmp_path):
    """Outside prod, whether a snapshot is a preview can change without that
    environment's plan changing, so nothing about it may be kept."""
    from pathlib import Path

    from sqlmesh import Context
    from sqlmesh.utils import sys_path

    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "config.yaml").write_text(
        "gateways:\n  local:\n    connection:\n      type: duckdb\n"
        f"      database: {project / 'db.duckdb'}\n"
        "default_gateway: local\nmodel_defaults:\n  dialect: duckdb\n  start: 1 day ago\n"
    )
    (project / "models" / "a.sql").write_text(
        "MODEL (name t.a, kind FULL, cron '@daily');\nSELECT 1 AS x\n"
    )
    with sys_path(Path(project)):
        ctx = Context(paths=[str(project)])
        ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
        ctx.plan(
            environment="dev", no_prompts=True, auto_apply=True, skip_backfill=True,
            include_unmodified=True,
        )
        ctx.close()

    scheduler = SQLMeshExecutor()
    try:
        scheduler.check_intervals(str(project), "dev")
        with _Loads() as later:
            scheduler.check_intervals(str(project), "dev")
    finally:
        scheduler.close()

    assert later.names == {"a"}, "dev must be read afresh on every check"


def test_scoped_view_is_removed_when_the_block_ends_normally_or_not():
    from dagctl_sqlmesh.state_view import scoped_to_task

    full = SimpleNamespace(get_environment_statements=lambda name: [])
    ctx = SimpleNamespace(state_sync=full, _state_sync=full)
    env = SimpleNamespace(name="prod", snapshots=[_info("a")])

    with scoped_to_task(ctx, env, "a"):
        assert isinstance(ctx._state_sync, TaskScopedState)
    assert ctx._state_sync is full

    for raised in (RuntimeError("boom"), SystemExit(1)):
        try:
            with scoped_to_task(ctx, env, "a"):
                raise raised
        except BaseException:
            pass
        assert ctx._state_sync is full, raised
