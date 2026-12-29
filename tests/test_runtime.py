"""Tests for the runtime wiring layer (build_dispatcher / run_pipeline)."""

from pathlib import Path

import pytest

from dagctl import runtime
from dagctl.config import ConfigError, ExecutorConfig
from dagctl.events import NullEventHandler
from dagctl.models import IntervalTask, TaskResult, TaskState


class _OneTaskExecutor:
    """Executor stub yielding a single dependency-free task."""

    def check_intervals(self, project_path, environment):
        return [
            IntervalTask(
                task_id="",
                run_id="",
                model_fqn="db.m",
                interval_start_ms=0,
                interval_end_ms=1,
                state=TaskState.PENDING,
                dependencies=frozenset(),
            )
        ]

    def execute(self, *a):  # pragma: no cover - not used on the k8s path
        ...

    def get_dag(self, *a):  # pragma: no cover
        ...


class _ImmediateStatus:
    is_complete = True

    def __init__(self, task_ids):
        self.results = {
            tid: TaskResult(task_id=tid, status="succeeded") for tid in task_ids
        }


class _FakeK8sDispatcher:
    """Dispatcher stub that reports every dispatched batch as succeeded."""

    def __init__(self):
        self._batches = {}

    def dispatch(self, tasks, run_id, config, job_name=None):
        dispatch_id = job_name or "job-1"
        self._batches[dispatch_id] = [t.task_id for t in tasks]
        return dispatch_id

    def poll(self, dispatch_id):
        return _ImmediateStatus(self._batches.get(dispatch_id, []))

    def cancel(self, dispatch_id):
        ...

    def reconcile(self):
        return {}

    def check_job_alive(self, job_name):
        return "running"


def _k8s_config(tmp_path: Path) -> ExecutorConfig:
    return ExecutorConfig(
        project_path=".",
        environment="dev",
        dispatch_mode="k8s",
        k8s_namespace="ns",
        k8s_image="img",
        k8s_service_account="sa",
        db_path=tmp_path / "state.db",
        event_handler=NullEventHandler(),
    )


def test_run_pipeline_k8s_once_dispatches(tmp_path):
    """Regression: `--dispatch k8s --once` must actually dispatch.

    run_once_k8s()'s poll loop is gated on the daemon's _running flag; a
    one-shot call used to no-op silently (tasks stored, never dispatched,
    exit 0). run_pipeline must enable the runner for the single cycle.
    """
    result = runtime.run_pipeline(
        _k8s_config(tmp_path), _OneTaskExecutor, _FakeK8sDispatcher(), once=True
    )
    assert result.status == "completed"
    assert result.summary.get("succeeded", 0) == 1


def test_build_dispatcher_in_process_is_none():
    config = ExecutorConfig(project_path=".", environment="dev")
    assert runtime.build_dispatcher(config) is None


def test_build_config_validates_k8s(tmp_path):
    with pytest.raises(ConfigError) as exc:
        from dagctl.config import build_config

        build_config(
            project_path=".",
            environment="dev",
            db_path=tmp_path / "state.db",
            event_handler=NullEventHandler(),
            cli_flags={"dispatch_mode": "k8s"},
        )
    assert "K8s dispatch requires" in str(exc.value)
