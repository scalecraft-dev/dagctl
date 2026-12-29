"""dagctl must end up doing what `sqlmesh run` would have done.

Each test here is a SQLMesh feature whose meaning depends on how intervals
are run together: lookback, environments other than prod, signals, and a
start date that falls inside an interval.
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from dagctl.models import IntervalTask
from sqlmesh import Context
from sqlmesh.utils import sys_path

HOUR = 3_600_000
DAY = 24 * HOUR


def _new_project(tmp_path, defaults: str = "") -> Path:
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "config.yaml").write_text(
        "gateways:\n  local:\n    connection:\n      type: duckdb\n"
        f"      database: {project / 'db.duckdb'}\n"
        f"default_gateway: local\nmodel_defaults:\n  dialect: duckdb\n{defaults}"
    )
    return project


def _context(project) -> Context:
    with sys_path(Path(project)):
        return Context(paths=[str(project)])


def _short(task) -> str:
    return task.model_fqn.split(".")[-1].strip('"')


def _drain(executor, project, environment="prod") -> list[IntervalTask]:
    """Run everything that is due, in dependency order, until nothing is."""
    ran: list[IntervalTask] = []
    for _ in range(20):
        remaining = executor.check_intervals(str(project), environment)
        if not remaining:
            return ran
        done: set[str] = set()
        while remaining:
            ready = [t for t in remaining if t.dependencies <= done]
            assert ready, "tasks are waiting on each other"
            for task in ready:
                result = executor.execute(task, str(project), environment)
                assert result.status == "succeeded", (task.model_fqn, result.error_message)
                done.add(task.task_id)
                ran.append(task)
            remaining = [t for t in remaining if t.task_id not in done]
    raise AssertionError("work kept being planned after it was run")


# ---------------------------------------------------------------------------
# Lookback
# ---------------------------------------------------------------------------


def test_lookback_window_is_reprocessed_with_the_newest_interval(tmp_path, executor):
    """A model with lookback re-reads its last few intervals whenever a new one
    is filled, to pick up rows that arrived late. That only happens when the
    window is run together with the newest interval; run one by one, the
    earlier intervals are already recorded and SQLMesh does nothing."""
    project = _new_project(tmp_path, "  start: 4 days ago\n")
    (project / "models" / "late.sql").write_text(
        "MODEL (name t.late, kind INCREMENTAL_BY_TIME_RANGE (time_column ds, lookback 2), "
        "cron '@daily');\n"
        "SELECT ds::DATE AS ds, v::INT AS v FROM src.vals WHERE ds BETWEEN @start_ds AND @end_ds\n"
    )
    today = datetime.now(timezone.utc).date()
    days = [today - timedelta(days=n) for n in (4, 3, 2, 1)]

    ctx = _context(project)
    ctx.engine_adapter.execute("CREATE SCHEMA IF NOT EXISTS src")
    ctx.engine_adapter.execute("CREATE TABLE src.vals (ds DATE, v INT)")
    for day in days:
        ctx.engine_adapter.execute(f"INSERT INTO src.vals VALUES (DATE '{day}', 1)")
    ctx.plan(environment="prod", no_prompts=True, auto_apply=True)

    # Late data arrives for every day, and the newest day becomes due again.
    ctx.engine_adapter.execute("UPDATE src.vals SET v = 2")
    snapshot = next(s for s in ctx.snapshots.values() if "late" in s.name)
    newest_end = snapshot.intervals[-1][1]
    ctx.state_sync.remove_intervals([(snapshot, (newest_end - DAY, newest_end))])
    ctx.close()

    tasks = executor.check_intervals(str(project), "prod")
    assert len(tasks) == 1, "the newest interval and its lookback window are one piece of work"
    assert tasks[0].interval_end_ms - tasks[0].interval_start_ms == 3 * DAY

    _drain(executor, project)

    ctx = _context(project)
    try:
        rows = dict(ctx.engine_adapter.fetchall("SELECT ds, v FROM t.late ORDER BY ds"))
    finally:
        ctx.close()
    assert [rows[d] for d in days] == [1, 2, 2, 2], "late rows inside the window were not picked up"


# ---------------------------------------------------------------------------
# Environments other than prod
# ---------------------------------------------------------------------------


def test_forward_only_change_in_a_dev_environment_is_planned_and_completes(tmp_path, executor):
    """SQLMesh keeps the work of forward-only previews in a separate record.
    Reading the main record instead meant such work was never planned, and
    when run was never seen as done."""
    project = _new_project(tmp_path, "  start: 3 days ago\n")
    model = project / "models" / "inc.sql"
    model.write_text(
        "MODEL (name t.inc, kind INCREMENTAL_BY_TIME_RANGE (time_column ds), cron '@daily');\n"
        "SELECT @start_ds::DATE AS ds, 1 AS n\n"
    )
    ctx = _context(project)
    ctx.plan(environment="prod", no_prompts=True, auto_apply=True)
    ctx.close()

    model.write_text(
        "MODEL (name t.inc, kind INCREMENTAL_BY_TIME_RANGE (time_column ds), cron '@daily');\n"
        "SELECT @start_ds::DATE AS ds, 1 AS n, 'new' AS label\n"
    )
    ctx = _context(project)
    ctx.plan(
        environment="dev", no_prompts=True, auto_apply=True,
        forward_only=True, skip_backfill=True,
    )
    ctx.close()

    planned = executor.check_intervals(str(project), "dev")
    assert planned, "the preview's intervals are due in dev"

    _drain(executor, project, "dev")

    assert executor.check_intervals(str(project), "dev") == []
    assert executor.check_intervals(str(project), "prod") == [], "prod must be untouched"


# ---------------------------------------------------------------------------
# Signals
# ---------------------------------------------------------------------------


def test_model_waiting_on_a_signal_is_not_planned_until_the_signal_is_ready(tmp_path, executor):
    """SQLMesh runs a model's intervals only once its signals say they are
    ready. Planning without asking the signals produced tasks that did
    nothing and were then reported as failures."""
    project = _new_project(tmp_path, "  start: 1 day ago\n")
    flag = tmp_path / "upstream-data-has-landed"
    (project / "signals").mkdir()
    (project / "signals" / "__init__.py").write_text("")
    (project / "signals" / "gate.py").write_text(
        "import os\n"
        "from sqlmesh import DatetimeRanges, signal\n\n\n"
        "@signal()\n"
        "def file_exists(batch: DatetimeRanges, path: str) -> bool:\n"
        "    return os.path.exists(path)\n"
    )
    (project / "models" / "gated.sql").write_text(
        "MODEL (name t.gated, kind FULL, cron '@daily', "
        f"signals (file_exists(path := '{flag}')));\nSELECT 1 AS x\n"
    )
    (project / "models" / "free.sql").write_text(
        "MODEL (name t.free, kind FULL, cron '@daily');\nSELECT 1 AS x\n"
    )
    ctx = _context(project)
    ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
    ctx.close()

    assert {_short(t) for t in executor.check_intervals(str(project), "prod")} == {"free"}

    flag.write_text("ready")

    assert {_short(t) for t in executor.check_intervals(str(project), "prod")} == {"free", "gated"}
    _drain(executor, project)


def test_signal_that_cannot_be_evaluated_holds_back_only_its_own_model(tmp_path, executor):
    project = _new_project(tmp_path, "  start: 1 day ago\n")
    (project / "signals").mkdir()
    (project / "signals" / "__init__.py").write_text("")
    (project / "signals" / "broken.py").write_text(
        "from sqlmesh import DatetimeRanges, signal\n\n\n"
        "@signal()\n"
        "def always_raises(batch: DatetimeRanges) -> bool:\n"
        "    raise RuntimeError('source system unreachable')\n"
    )
    (project / "models" / "gated.sql").write_text(
        "MODEL (name t.gated, kind FULL, cron '@daily', signals (always_raises()));\n"
        "SELECT 1 AS x\n"
    )
    (project / "models" / "free.sql").write_text(
        "MODEL (name t.free, kind FULL, cron '@daily');\nSELECT 1 AS x\n"
    )
    ctx = _context(project)
    ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
    ctx.close()

    assert {_short(t) for t in executor.check_intervals(str(project), "prod")} == {"free"}


# ---------------------------------------------------------------------------
# Signals hold back what is downstream too
# ---------------------------------------------------------------------------


def _gated_pair(tmp_path, signal_body: str, signal_call: str) -> Path:
    project = _new_project(tmp_path, "  start: 2 days ago\n")
    (project / "signals").mkdir()
    (project / "signals" / "__init__.py").write_text("")
    (project / "signals" / "gate.py").write_text(
        "import os\nfrom sqlmesh import DatetimeRanges, signal\n\n\n" + signal_body
    )
    (project / "models" / "up.sql").write_text(
        "MODEL (name t.up, kind INCREMENTAL_BY_TIME_RANGE (time_column ds), cron '@daily', "
        f"signals ({signal_call}));\nSELECT @start_ds::DATE AS ds, 1 AS n\n"
    )
    (project / "models" / "through.sql").write_text(
        "MODEL (name t.through, kind VIEW);\nSELECT ds, n FROM t.up\n"
    )
    (project / "models" / "down.sql").write_text(
        "MODEL (name t.down, kind INCREMENTAL_BY_TIME_RANGE (time_column ds), cron '@daily');\n"
        "SELECT ds, n FROM t.through WHERE ds BETWEEN @start_ds AND @end_ds\n"
    )
    (project / "models" / "free.sql").write_text(
        "MODEL (name t.free, kind FULL, cron '@daily');\nSELECT 1 AS x\n"
    )
    ctx = _context(project)
    ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
    ctx.close()
    return project


def test_model_downstream_of_an_unready_signal_waits_with_it(tmp_path, executor):
    """Otherwise it runs before its input has arrived, finds nothing, and is
    recorded as complete: it would not be filled when the input does land."""
    flag = tmp_path / "source-data-has-landed"
    project = _gated_pair(
        tmp_path,
        "@signal()\ndef file_exists(batch: DatetimeRanges, path: str) -> bool:\n"
        "    return os.path.exists(path)\n",
        f"file_exists(path := '{flag}')",
    )

    assert {_short(t) for t in executor.check_intervals(str(project), "prod")} == {"free"}
    _drain(executor, project)  # runs `free`; must not touch `down`

    flag.write_text("ready")
    planned = executor.check_intervals(str(project), "prod")
    assert {_short(t) for t in planned} == {"up", "down"}
    _drain(executor, project)

    ctx = _context(project)
    try:
        assert ctx.engine_adapter.fetchall("SELECT COUNT(*) FROM t.down") == [(2,)]
    finally:
        ctx.close()


def test_signal_that_cannot_be_evaluated_holds_back_its_model_and_what_reads_it(
    tmp_path, executor
):
    project = _gated_pair(
        tmp_path,
        "@signal()\ndef always_raises(batch: DatetimeRanges) -> bool:\n"
        "    raise RuntimeError('source system unreachable')\n",
        "always_raises()",
    )

    assert {_short(t) for t in executor.check_intervals(str(project), "prod")} == {"free"}


# ---------------------------------------------------------------------------
# A start date that falls inside an interval
# ---------------------------------------------------------------------------


def test_lone_first_interval_that_begins_before_the_start_is_filled(tmp_path, executor):
    """A daily model that started 25 hours ago has one day due, and that day
    began before the start. SQLMesh only runs it when asked for a full day's
    worth of time after the start."""
    start = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(hours=25)
    project = _new_project(tmp_path)
    (project / "models" / "d.sql").write_text(
        "MODEL (name t.d, kind INCREMENTAL_BY_TIME_RANGE (time_column ds), cron '@daily', "
        f"start '{start:%Y-%m-%d %H:%M:%S}');\nSELECT @start_ds::DATE AS ds, 1 AS n\n"
    )
    ctx = _context(project)
    ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
    ctx.close()

    planned = executor.check_intervals(str(project), "prod")
    assert planned, "the day the model started in is due"

    ran = _drain(executor, project)

    assert len(ran) == len(planned)
    ctx = _context(project)
    try:
        assert ctx.engine_adapter.fetchall("SELECT COUNT(*) FROM t.d")[0][0] >= 1
    finally:
        ctx.close()


def test_start_inherited_from_what_a_model_reads_is_honoured(tmp_path, executor):
    """A monthly model with no start of its own takes it from its parent, which
    starts mid-month. Its first month must be filled like the parent's, not
    planned alone and fail on every cycle."""
    today = datetime.now(timezone.utc).date()
    month = today.replace(day=1)
    for _ in range(3):
        month = (month - timedelta(days=1)).replace(day=1)
    start = month.replace(day=15)
    project = _new_project(tmp_path)
    (project / "models" / "parent.sql").write_text(
        "MODEL (name t.parent, kind INCREMENTAL_BY_TIME_RANGE (time_column ds), "
        f"cron '@monthly', start '{start}');\nSELECT @start_ds::DATE AS ds, 1 AS n\n"
    )
    (project / "models" / "child.sql").write_text(
        "MODEL (name t.child, kind INCREMENTAL_BY_TIME_RANGE (time_column ds), "
        "cron '@monthly');\n"
        "SELECT ds, n FROM t.parent WHERE ds BETWEEN @start_ds AND @end_ds\n"
    )
    ctx = _context(project)
    ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
    ctx.close()

    planned = executor.check_intervals(str(project), "prod")
    assert {_short(t) for t in planned} == {"parent", "child"}
    for name in ("parent", "child"):
        first = min((t for t in planned if _short(t) == name), key=lambda t: t.interval_start_ms)
        assert first.interval_end_ms - first.interval_start_ms > 45 * DAY, (
            f"{name}: the month it starts in was not joined to the next"
        )

    _drain(executor, project)
    assert executor.check_intervals(str(project), "prod") == []


# ---------------------------------------------------------------------------
# What is not a task
# ---------------------------------------------------------------------------


def test_standalone_audit_is_not_planned_as_a_task(tmp_path, executor):
    """It is not a model and cannot be run one at a time; planned, it failed
    with "nothing to run" on every cycle."""
    project = _new_project(tmp_path, "  start: 1 day ago\n")
    (project / "models" / "m.sql").write_text(
        "MODEL (name t.m, kind FULL, cron '@daily');\nSELECT 1 AS x\n"
    )
    (project / "audits").mkdir()
    (project / "audits" / "check.sql").write_text(
        "AUDIT (name m_has_rows, standalone true);\nSELECT 1 FROM t.m WHERE x IS NULL\n"
    )
    ctx = _context(project)
    ctx.plan(environment="prod", no_prompts=True, auto_apply=True, skip_backfill=True)
    ctx.close()

    assert {_short(t) for t in executor.check_intervals(str(project), "prod")} == {"m"}
    _drain(executor, project)
