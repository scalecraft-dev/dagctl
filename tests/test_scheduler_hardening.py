"""Daemon behaviour that keeps a long-running scheduler well-behaved:
backing off failing work, pruning old history, and waiting for an environment
that does not exist yet."""

import sqlite3
from unittest import mock

import pytest
from click.testing import CliRunner

from dagctl._state.sqlite import SQLiteBackend
from dagctl.cli import cli
from dagctl.config import ConfigError, ExecutorConfig, validate_dispatch
from dagctl.executor import EnvironmentNotReadyError
from dagctl.models import IntervalTask, TaskResult, TaskState, make_task_id
from dagctl.runner import Runner
from dagctl.scheduler import DependencyScheduler

HOUR = 3_600_000


def _task(model, start=0, deps=(), version="v1"):
    return IntervalTask(
        task_id=make_task_id(model, start, start + HOUR),
        run_id="",
        model_fqn=model,
        interval_start_ms=start,
        interval_end_ms=start + HOUR,
        state=TaskState.PENDING,
        dependencies=frozenset(deps),
        version=version,
    )


class Project:
    """An executor over a fixed set of models, some of which fail."""

    def __init__(self, tasks, failing=()):
        self.tasks = list(tasks)
        self.failing = set(failing)
        self.done: set[tuple] = set()
        self.executed: list[str] = []
        self.missing_environment = False

    def check_intervals(self, project_path, environment):
        if self.missing_environment:
            raise EnvironmentNotReadyError("Environment 'prod' does not exist in SQLMesh state.")
        return [
            t for t in self.tasks if (t.model_fqn, t.interval_start_ms) not in self.done
        ]

    def execute(self, task, project_path, environment):
        self.executed.append(task.model_fqn)
        if task.model_fqn in self.failing:
            return TaskResult(task_id=task.task_id, status="failed", error_message="boom")
        self.done.add((task.model_fqn, task.interval_start_ms))
        return TaskResult(task_id=task.task_id, status="succeeded")


class Events:
    def __init__(self):
        self.events = []

    def on_event(self, event):
        self.events.append(event)

    def of(self, event_type):
        return [e for e in self.events if e.event_type == event_type]


@pytest.fixture
def backend(tmp_path):
    db = SQLiteBackend(tmp_path / "state.db")
    yield db
    db.close()


def _runner(backend, project, *, daemon=True, events=None, **config):
    settings = dict(project_path=".", environment="prod", max_retries=0)
    settings.update(config)
    runner = Runner(
        executor=project,
        scheduler=DependencyScheduler(backend),
        event_handler=events or Events(),
        config=ExecutorConfig(**settings),
    )
    runner._daemon = daemon
    return runner


def _age_failures(backend, seconds):
    """Pretend every recorded failure happened `seconds` ago."""
    with backend._lock:
        backend._conn.execute(
            "UPDATE interval_tasks SET completed_at = datetime('now', ?) WHERE state = 'failed'",
            (f"-{seconds} seconds",),
        )
        backend._conn.commit()


# ---------------------------------------------------------------------------
# Failure backoff
# ---------------------------------------------------------------------------


class TestFailureBackoff:
    def _project(self):
        broken = _task("broken")
        return Project(
            [broken, _task("reads_broken", deps=[broken.task_id]), _task("unrelated")],
            failing={"broken"},
        )

    def test_failed_work_and_its_dependents_are_left_alone_on_the_next_cycle(self, backend):
        project, events = self._project(), Events()
        runner = _runner(backend, project, events=events)

        first = runner.run_once()
        assert first.status == "failed"
        assert project.executed.count("broken") == 1

        second = runner.run_once()

        assert second.status == "idle"
        assert project.executed.count("broken") == 1, "broken model was run again straight away"
        assert "reads_broken" not in project.executed
        (deferred,) = events.of("task.deferred")
        assert deferred.model_fqn == "broken"
        assert "next attempt after" in deferred.data.error_message

    def test_other_work_still_runs_while_something_is_backing_off(self, backend):
        project = self._project()
        runner = _runner(backend, project)
        runner.run_once()
        project.tasks.append(_task("new_work", start=HOUR))

        result = runner.run_once()

        assert result.status == "completed"
        assert project.executed.count("new_work") == 1
        assert project.executed.count("broken") == 1

    def test_work_is_tried_again_once_the_wait_has_passed(self, backend):
        project = self._project()
        runner = _runner(backend, project, failure_backoff_seconds=300)
        runner.run_once()

        _age_failures(backend, 299)
        runner.run_once()
        assert project.executed.count("broken") == 1

        _age_failures(backend, 301)
        runner.run_once()
        assert project.executed.count("broken") == 2

    def test_wait_doubles_with_each_failed_run_up_to_the_maximum(self, backend):
        project = self._project()
        runner = _runner(
            backend, project, failure_backoff_seconds=100, failure_backoff_max_seconds=350
        )

        def attempts_after(age_seconds):
            _age_failures(backend, age_seconds)
            runner.run_once()
            return project.executed.count("broken")

        runner.run_once()                    # 1 failed run  -> wait 100
        assert attempts_after(101) == 2      # 2 failed runs -> wait 200
        assert attempts_after(199) == 2
        assert attempts_after(201) == 3      # 3 failed runs -> wait 400, capped at 350
        assert attempts_after(349) == 3
        assert attempts_after(351) == 4

    def test_fixed_model_is_not_held_back_by_the_old_versions_failures(self, backend):
        project = self._project()
        runner = _runner(backend, project)
        runner.run_once()

        project.failing.clear()
        project.tasks = [
            _task("broken", version="v2"),
            _task("reads_broken", deps=[_task("broken").task_id]),
            _task("unrelated"),
        ]
        result = runner.run_once()

        assert result.status == "completed"
        assert project.executed.count("broken") == 2
        assert "reads_broken" in project.executed

    def test_one_off_run_retries_straight_away(self, backend):
        project = self._project()
        runner = _runner(backend, project, daemon=False)

        runner.run_once()
        runner.run_once()

        assert project.executed.count("broken") == 2

    def test_zero_disables_the_wait(self, backend):
        project = self._project()
        runner = _runner(backend, project, failure_backoff_seconds=0)

        runner.run_once()
        runner.run_once()

        assert project.executed.count("broken") == 2

    def test_success_ends_the_backoff(self, backend):
        project = self._project()
        runner = _runner(backend, project)
        runner.run_once()
        _age_failures(backend, 301)
        project.failing.clear()

        result = runner.run_once()

        assert result.status == "completed"
        assert runner.run_once().status == "idle"

    @pytest.mark.parametrize(
        "setting,value",
        [
            ("failure_backoff_seconds", -1),
            ("failure_backoff_seconds", "300"),
            ("failure_backoff_max_seconds", True),
            ("history_retention_days", 0),
        ],
    )
    def test_settings_are_validated(self, setting, value):
        config = ExecutorConfig(project_path=".", environment="prod", **{setting: value})

        with pytest.raises(ConfigError, match=setting):
            validate_dispatch(config)


# ---------------------------------------------------------------------------
# History pruning and schema migration
# ---------------------------------------------------------------------------


class TestHistory:
    def _store(self, backend, run_id, tasks):
        backend.store_run(
            run_id,
            [
                IntervalTask(
                    task_id=make_task_id(
                        t.model_fqn, t.interval_start_ms, t.interval_end_ms, run_id
                    ),
                    run_id=run_id,
                    model_fqn=t.model_fqn,
                    interval_start_ms=t.interval_start_ms,
                    interval_end_ms=t.interval_end_ms,
                    state=TaskState.PENDING,
                    dependencies=frozenset(),
                    version=t.version,
                )
                for t in tasks
            ],
        )

    def _age(self, backend, run_id, days):
        with backend._lock:
            backend._conn.execute(
                "UPDATE interval_tasks SET created_at = datetime('now', ?) WHERE run_id = ?",
                (f"-{days} days", run_id),
            )
            backend._conn.commit()

    def test_prune_removes_old_tasks_and_keeps_recent_and_running_ones(self, backend):
        self._store(backend, "old", [_task("a"), _task("b")])
        self._store(backend, "old-running", [_task("c")])
        self._store(backend, "recent", [_task("d")])
        running = [t.task_id for t in backend.get_task_states("old-running")]
        backend.claim_tasks("old-running", running)
        self._age(backend, "old", 31)
        self._age(backend, "old-running", 31)

        deleted = backend.prune(30 * 86400)

        assert deleted == 2
        assert backend.get_task_states("old") == []
        assert len(backend.get_task_states("old-running")) == 1
        assert len(backend.get_task_states("recent")) == 1

    def test_prune_removes_dependencies_of_deleted_tasks(self, backend):
        upstream = _task("up")
        backend.store_run(
            "old",
            [
                IntervalTask(**{**upstream.__dict__, "run_id": "old"}),
                IntervalTask(
                    **{**_task("down", deps=[upstream.task_id]).__dict__, "run_id": "old"}
                ),
            ],
        )
        self._age(backend, "old", 31)

        backend.prune(30 * 86400)

        with backend._lock:
            remaining = backend._conn.execute(
                "SELECT COUNT(*) FROM task_dependencies"
            ).fetchone()[0]
        assert remaining == 0

    def test_runner_prunes_at_most_once_an_hour_and_never_fails_on_it(self, backend):
        runner = _runner(backend, Project([]))
        with mock.patch.object(
            runner._scheduler, "prune_history", side_effect=RuntimeError("disk")
        ) as prune:
            assert runner.run_once().status == "idle"
            assert runner.run_once().status == "idle"

        assert prune.call_count == 1
        prune.assert_called_with(30 * 86400)

    def test_database_from_an_earlier_version_is_upgraded_in_place(self, tmp_path):
        path = tmp_path / "old.db"
        conn = sqlite3.connect(path)
        conn.execute(
            """
            CREATE TABLE interval_tasks (
                task_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, model_fqn TEXT NOT NULL,
                interval_start_ms INTEGER NOT NULL, interval_end_ms INTEGER NOT NULL,
                state TEXT NOT NULL DEFAULT 'pending', attempt INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3, job_name TEXT, started_at TEXT,
                completed_at TEXT, error_message TEXT, heartbeat_at TEXT
            )
            """
        )
        conn.execute(
            "INSERT INTO interval_tasks (task_id, run_id, model_fqn, interval_start_ms, "
            "interval_end_ms) VALUES ('t1', 'r1', 'm', 0, 1)"
        )
        conn.commit()
        conn.close()

        backend = SQLiteBackend(path)
        try:
            (task,) = backend.get_task_states("r1")
            assert task.version == ""
            assert backend.prune(86400) == 0, "an upgraded row must not look ancient"
            backend.store_run("r2", [IntervalTask(**{**_task("n").__dict__, "run_id": "r2"})])
            assert backend.get_task_states("r2")[0].version == "v1"
        finally:
            backend.close()

        SQLiteBackend(path).close()  # opening again is a no-op


# ---------------------------------------------------------------------------
# Environment that does not exist yet
# ---------------------------------------------------------------------------


class TestMissingEnvironment:
    def test_daemon_waits_and_says_why(self, backend):
        project, events = Project([_task("a")]), Events()
        project.missing_environment = True
        runner = _runner(backend, project, events=events)

        result = runner.run_once()

        assert result.status == "waiting"
        (waiting,) = [
            e for e in events.of("run.phase_changed")
            if e.data.phase == "waiting_for_environment"
        ]
        assert "does not exist" in waiting.data.status

        project.missing_environment = False
        assert runner.run_once().status == "completed"

    def test_daemon_waits_in_k8s_mode_too(self, backend):
        project = Project([_task("a")])
        project.missing_environment = True
        runner = _runner(backend, project, dispatch_mode="k8s")
        runner.enable()

        assert runner.run_once_k8s().status == "waiting"

    def test_one_off_run_raises(self, backend):
        project = Project([_task("a")])
        project.missing_environment = True
        runner = _runner(backend, project, daemon=False)

        with pytest.raises(EnvironmentNotReadyError):
            runner.run_once()

    @pytest.mark.parametrize("flag", ["--once", "--dry-run"])
    def test_cli_reports_it_as_an_error_with_what_to_do(self, tmp_path, flag):
        class NoEnvironment:
            def check_intervals(self, project_path, environment):
                raise EnvironmentNotReadyError(
                    "Environment 'prod' does not exist in SQLMesh state."
                )

        with mock.patch("dagctl.executor.resolve_executor", return_value=NoEnvironment):
            result = CliRunner().invoke(
                cli, ["run", "--environment", "prod", "--project-path", str(tmp_path), flag]
            )

        assert result.exit_code == 1
        assert "does not exist" in result.output
        assert "Apply a plan" in result.output
        assert "Traceback" not in result.output


# ---------------------------------------------------------------------------
# Commands find the project and state from the environment
# ---------------------------------------------------------------------------


class TestCommandEnvironmentVariables:
    def _state_with_one_run(self, path):
        backend = SQLiteBackend(path)
        backend.store_run("run-1", [IntervalTask(**{**_task("m").__dict__, "run_id": "run-1"})])
        backend.close()

    def test_status_reads_the_state_path_from_the_environment(self, tmp_path):
        db = tmp_path / "elsewhere" / "state.db"
        db.parent.mkdir()
        self._state_with_one_run(db)

        result = CliRunner().invoke(
            cli, ["status", "--output", "json"], env={"DAGCTL_STATE_DB": str(db)}
        )

        assert result.exit_code == 0, result.output
        assert '"run_id": "run-1"' in result.output

    def test_logs_reads_the_state_and_project_paths_from_the_environment(self, tmp_path):
        db = tmp_path / "state.db"
        self._state_with_one_run(db)

        result = CliRunner().invoke(
            cli, ["logs", "--latest"],
            env={"DAGCTL_STATE_DB": str(db), "DAGCTL_PROJECT_PATH": str(tmp_path)},
        )

        assert result.exit_code == 0, result.output
        assert "--- m [" in result.output

    def test_run_reads_them_too(self, tmp_path):
        seen = {}

        def capture(config, executor_cls, dispatcher, *, once):
            seen["db"], seen["project"] = str(config.db_path), config.project_path

        with (
            mock.patch("dagctl.executor.resolve_executor", return_value=object),
            mock.patch("dagctl.runtime.run_pipeline", side_effect=capture),
        ):
            result = CliRunner().invoke(
                cli, ["run", "--environment", "prod", "--once"],
                env={
                    "DAGCTL_STATE_DB": str(tmp_path / "s.db"),
                    "DAGCTL_PROJECT_PATH": str(tmp_path),
                },
            )

        assert result.exit_code == 0, result.output
        assert seen == {"db": str(tmp_path / "s.db"), "project": str(tmp_path)}


def test_failed_task_without_pod_logs_still_shows_why_it_failed(capsys):
    """A Job the cluster refused never had a pod; the stored reason is all there is."""
    from dagctl._render import render_task_logs

    task = IntervalTask(
        **{
            **_task("m").__dict__,
            "state": TaskState.FAILED,
            "job_name": "dagctl-never-created",
            "error_message": "Kubernetes rejected Job 'dagctl-never-created' (HTTP 422): bad",
        }
    )
    with mock.patch("dagctl._k8s.logs.fetch_logs_for_job", return_value=""):
        render_task_logs(task, "ns")

    out = capsys.readouterr().out
    assert "HTTP 422" in out


# ---------------------------------------------------------------------------
# A plan changes the environment while a run is in progress
# ---------------------------------------------------------------------------


class Overtaken(Project):
    """The first task executed reports that the environment changed under it."""

    def __init__(self, tasks):
        super().__init__(tasks)
        self.overtake_next = True

    def execute(self, task, project_path, environment):
        if self.overtake_next:
            self.overtake_next = False
            self.executed.append(task.model_fqn)
            return TaskResult(
                task_id=task.task_id, status="failed", superseded=True,
                error_message="Environment 'prod' was modified during execution",
            )
        return super().execute(task, project_path, environment)


class TestRunOvertakenByAPlan:
    def _tasks(self):
        return [_task("a"), _task("b"), _task("c")]

    @pytest.mark.parametrize("mode", ["in-process", "k8s"])
    def test_nothing_more_is_started_from_a_run_planned_against_the_old_environment(
        self, backend, mode
    ):
        project, events = Overtaken(self._tasks()), Events()
        runner = _runner(
            backend, project, events=events, max_retries=3, dispatch_mode=mode,
            max_concurrent_jobs=1,
        )
        runner.enable()

        result = runner.run_once_k8s() if mode == "k8s" else runner.run_once()

        assert result.status == "superseded"
        assert result.summary.get("failed") == 1
        assert result.summary.get("pending", 0) >= 1, "the rest of the stale run was started"
        assert len(project.executed) < 3
        (completed,) = events.of("run.completed")
        assert completed.data.status == "superseded"

    def test_overtaken_task_is_not_retried_inside_the_stale_run(self, backend):
        project, events = Overtaken([_task("a")]), Events()
        runner = _runner(backend, project, events=events, max_retries=3)

        runner.run_once()

        assert project.executed == ["a"]
        assert events.of("task.retrying") == []

    def test_being_overtaken_does_not_count_towards_failure_backoff(self, backend):
        project = Overtaken(self._tasks())
        runner = _runner(backend, project, failure_backoff_seconds=300)

        assert runner.run_once().status == "superseded"
        second = runner.run_once()

        assert second.status == "completed"
        assert sorted(set(project.executed)) == ["a", "b", "c"]

    def test_daemon_plans_again_straight_away_instead_of_waiting_a_poll_interval(self, backend):
        import threading
        import time as _time

        project = Overtaken(self._tasks())
        runner = _runner(backend, project, poll_interval_seconds=300)
        runner._config.health_port = 0  # any free port
        checks: list[float] = []
        original = project.check_intervals

        def check(project_path, environment):
            checks.append(_time.monotonic())
            tasks = original(project_path, environment)
            if len(checks) >= 2 and not tasks:
                runner._running.clear()
            return tasks

        project.check_intervals = check
        thread = threading.Thread(target=runner.run, daemon=True)
        with mock.patch("dagctl.runner.signal.signal"):
            thread.start()
            thread.join(30)
            runner._running.clear()
            thread.join(5)

        assert len(checks) >= 2, "the daemon did not plan again"
        assert checks[1] - checks[0] < 20, "it waited a poll interval before planning again"
        assert sorted(set(project.executed)) == ["a", "b", "c"]


def test_worker_reports_and_the_scheduler_reads_the_superseded_flag(capsys):
    from dagctl._result_parser import parse_results
    from dagctl.worker import run_worker

    class OvertakenExecutor:
        def execute(self, task, project_path, environment):
            return TaskResult(task_id=task.task_id, status="failed", superseded=True)

    tasks_json = (
        '[{"task_id": "t1", "model_fqn": "m", "interval_start_ms": 0, "interval_end_ms": 1}]'
    )
    assert run_worker(OvertakenExecutor(), tasks_json=tasks_json) == 1

    results = parse_results(capsys.readouterr().out.splitlines())
    assert results["t1"].superseded is True


def test_results_from_workers_without_the_flag_are_not_superseded():
    from dagctl._result_parser import parse_results

    results = parse_results(['DAGCTL_RESULT:{"task_id": "t1", "status": "failed"}'])

    assert results["t1"].superseded is False


def test_run_whose_last_task_was_overtaken_is_superseded_not_failed(backend):
    project = Overtaken([_task("only")])
    runner = _runner(backend, project)

    assert runner.run_once().status == "superseded"


# ---------------------------------------------------------------------------
# Work planned against an environment that has since changed
# ---------------------------------------------------------------------------


def test_the_model_version_travels_to_the_worker_and_into_the_executor(capsys):
    """The worker can only refuse out-of-date work if it is told which version
    of the model the work was planned for."""
    import json
    from unittest.mock import MagicMock, patch

    from kubernetes import client as k8s_client

    from dagctl.worker import run_worker

    config = ExecutorConfig(
        project_path="/app/project", environment="prod", dispatch_mode="k8s",
        k8s_namespace="ns", k8s_image="img:1", k8s_service_account="sa",
    )
    batch_api = MagicMock()
    with (
        patch("dagctl._k8s.jobs.k8s_config"),
        patch("dagctl._k8s.jobs.k8s_client.BatchV1Api", return_value=batch_api),
        patch("dagctl._k8s.jobs.k8s_client.CoreV1Api"),
    ):
        from dagctl._k8s.jobs import K8sDispatcher

        K8sDispatcher(config).dispatch([_task("m", version="abc123")], "r", config, job_name="j")
    job = k8s_client.ApiClient().sanitize_for_serialization(
        batch_api.create_namespaced_job.call_args.kwargs["body"]
    )
    container = job["spec"]["template"]["spec"]["containers"][0]
    env = {e["name"]: e.get("value") for e in container["env"]}
    assert json.loads(env["DAGCTL_TASKS"])[0]["version"] == "abc123"

    seen = []

    class Recorder:
        def execute(self, task, project_path, environment):
            seen.append(task.version)
            return TaskResult(task_id=task.task_id, status="succeeded")

    assert run_worker(Recorder(), tasks_json=env["DAGCTL_TASKS"]) == 0
    assert seen == ["abc123"]


def test_worker_stops_running_a_batch_once_it_is_overtaken(capsys):
    from dagctl._result_parser import parse_results
    from dagctl.worker import run_worker

    executed = []

    class OvertakenOnSecond:
        def execute(self, task, project_path, environment):
            executed.append(task.task_id)
            if task.task_id == "t2":
                return TaskResult(
                    task_id="t2", status="failed", superseded=True,
                    error_message="m has changed in environment 'prod'",
                )
            return TaskResult(task_id=task.task_id, status="succeeded")

    tasks_json = (
        "["
        + ",".join(
            f'{{"task_id": "t{i}", "model_fqn": "m", "interval_start_ms": {i}, '
            f'"interval_end_ms": {i + 1}}}'
            for i in (1, 2, 3, 4)
        )
        + "]"
    )
    assert run_worker(OvertakenOnSecond(), tasks_json=tasks_json) == 1

    results = parse_results(capsys.readouterr().out.splitlines())
    assert executed == ["t1", "t2"], "work was run after the batch was known to be out of date"
    assert results["t1"].status == "succeeded"
    for task_id in ("t2", "t3", "t4"):
        assert results[task_id].superseded, task_id
        assert "has changed" in results[task_id].error_message


def test_deferral_is_announced_when_it_starts_and_when_it_moves_not_on_every_poll(backend):
    broken = _task("broken")
    project, events = Project([broken], failing={"broken"}), Events()
    runner = _runner(backend, project, events=events, failure_backoff_seconds=100)

    runner.run_once()
    for _ in range(4):
        runner.run_once()
    assert len(events.of("task.deferred")) == 1

    _age_failures(backend, 101)      # the wait passes; it fails again; a longer wait starts
    runner.run_once()
    for _ in range(3):
        runner.run_once()
    assert len(events.of("task.deferred")) == 2
    assert project.executed.count("broken") == 2
    announced = events.of("task.deferred")[0]
    assert (announced.data.interval_start_ms, announced.data.interval_end_ms) == (
        broken.interval_start_ms, broken.interval_end_ms,
    ), "the event must carry a real interval, not a placeholder"


def test_console_output_says_when_work_is_backing_off_or_waiting(capsys):
    from datetime import datetime, timezone

    from dagctl._event_handlers import ConsoleEventHandler
    from dagctl.events import Event, RunEventData, TaskEventData

    handler = ConsoleEventHandler()
    now = datetime.now(timezone.utc)
    handler.on_event(Event(
        event_type="task.deferred", timestamp=now, run_id=None, task_id="t", model_fqn="m",
        data=TaskEventData(
            model_fqn="m", interval_start_ms=0, interval_end_ms=1,
            error_message="1 task(s) failed in 2 run(s); next attempt after 12:00:00 UTC.",
        ),
    ))
    handler.on_event(Event(
        event_type="run.phase_changed", timestamp=now, run_id=None, task_id=None, model_fqn=None,
        data=RunEventData(
            phase="waiting_for_environment", status="Environment 'prod' does not exist"
        ),
    ))

    out = capsys.readouterr().out
    assert "Backing off: m" in out and "next attempt after" in out
    assert "Waiting: Environment 'prod' does not exist" in out


def test_schema_upgrade_tolerates_another_process_having_made_it_first(tmp_path):
    """`dagctl status` can open an old database at the same moment as the
    scheduler; whichever comes second must not fail on the column existing."""
    backend = SQLiteBackend(tmp_path / "state.db")

    class StaleView:
        """A connection that reports the table as it was before the upgrade."""

        def __init__(self, real):
            self._real = real

        def execute(self, sql, *args):
            if sql.startswith("PRAGMA table_info"):
                return [{"name": "task_id"}, {"name": "run_id"}]
            return self._real.execute(sql, *args)

    real = backend._conn
    backend._conn = StaleView(real)
    try:
        backend._migrate()
    finally:
        backend._conn = real
        backend.close()


def test_apply_command_stops_on_sigterm_instead_of_ignoring_it(tmp_path):
    """As the first process in a container SIGTERM is ignored unless handled,
    which left a replaced apply Job running beside its replacement."""
    import signal as signal_module

    class Applier:
        def apply(self, project_path, environment, **kwargs):
            return "No changes."

    with (
        mock.patch("dagctl.executor.resolve_executor", return_value=Applier),
        mock.patch("signal.signal") as install,
    ):
        result = CliRunner().invoke(
            cli, ["apply", "--environment", "prod", "--project-path", str(tmp_path)]
        )

    assert result.exit_code == 0, result.output
    handlers = [c.args[1] for c in install.call_args_list if c.args[0] == signal_module.SIGTERM]
    assert handlers, "no SIGTERM handler installed"
    with pytest.raises(SystemExit) as stopped:
        handlers[0](signal_module.SIGTERM, None)
    assert stopped.value.code == 143
