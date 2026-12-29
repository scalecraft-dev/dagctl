"""Tests for K8sDispatcher with mocked kubernetes client."""

import json
from unittest.mock import MagicMock, patch, PropertyMock

import pytest

from dagctl.config import ExecutorConfig
from dagctl.dispatcher import DispatchStatus
from dagctl.models import IntervalTask, TaskResult, TaskState


def _make_config(**overrides):
    defaults = dict(
        project_path="/app/project",
        environment="prod",
        executor="sqlmesh",
        dispatch_mode="k8s",
        k8s_namespace="dagctl-workers",
        k8s_image="my-registry/dagctl-worker:latest",
        k8s_service_account="dagctl-worker",
    )
    defaults.update(overrides)
    return ExecutorConfig(**defaults)


def _make_task(task_id="t1", model_fqn="db.schema.model", start=0, end=3600000):
    return IntervalTask(
        task_id=task_id,
        run_id="run1",
        model_fqn=model_fqn,
        interval_start_ms=start,
        interval_end_ms=end,
        state=TaskState.RUNNING,
        dependencies=frozenset(),
    )


@pytest.fixture
def mock_k8s():
    with (
        patch("dagctl._k8s.jobs.k8s_config") as mock_config,
        patch("dagctl._k8s.jobs.k8s_client") as mock_client,
    ):
        mock_batch_api = MagicMock()
        mock_core_api = MagicMock()
        mock_client.BatchV1Api.return_value = mock_batch_api
        mock_client.CoreV1Api.return_value = mock_core_api
        mock_client.V1Container = MagicMock()
        mock_client.V1EnvVar = MagicMock()
        mock_client.V1ResourceRequirements = MagicMock()
        mock_client.V1Job = MagicMock()
        mock_client.V1ObjectMeta = MagicMock()
        mock_client.V1JobSpec = MagicMock()
        mock_client.V1PodTemplateSpec = MagicMock()
        mock_client.V1PodSpec = MagicMock()
        yield {
            "config": mock_config,
            "client": mock_client,
            "batch_api": mock_batch_api,
            "core_api": mock_core_api,
        }


class TestK8sDispatcherDispatch:
    def test_dispatch_creates_job(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task("t1"), _make_task("t2")]

        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        assert isinstance(dispatch_id, str)
        assert len(dispatch_id) == 32
        mock_k8s["batch_api"].create_namespaced_job.assert_called_once()
        call_kwargs = mock_k8s["batch_api"].create_namespaced_job.call_args
        assert call_kwargs.kwargs["namespace"] == "dagctl-workers"

    def test_dispatch_uses_caller_job_name(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task("t1")]

        dispatch_id = dispatcher.dispatch(tasks, "run1", config, job_name="dagctl-custom01")

        assert isinstance(dispatch_id, str)
        # Verify the job_name was passed through to the K8s API
        call_args = mock_k8s["client"].V1ObjectMeta.call_args_list
        # Find the call that set the job name (first V1ObjectMeta call is the Job metadata)
        job_metadata_call = call_args[0]
        assert job_metadata_call.kwargs["name"] == "dagctl-custom01"

    def test_dispatch_generates_job_name_when_not_provided(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task("t1")]

        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        # Verify a job_name was generated from the dispatch_id
        call_args = mock_k8s["client"].V1ObjectMeta.call_args_list
        job_metadata_call = call_args[0]
        generated_name = job_metadata_call.kwargs["name"]
        assert generated_name.startswith("dagctl-")
        assert generated_name == f"dagctl-{dispatch_id[:8]}"


class TestK8sDispatcherPoll:
    def test_poll_incomplete_returns_false(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task()]
        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        job_status = MagicMock()
        job_status.status.completion_time = None
        job_status.status.conditions = None
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        status = dispatcher.poll(dispatch_id)
        assert not status.is_complete

    def test_poll_complete_parses_logs(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task("t1")]
        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        job_status = MagicMock()
        job_status.status.completion_time = "2026-01-01T00:00:00Z"
        job_status.status.conditions = None
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        pod = MagicMock()
        pod.metadata.name = "dagctl-abc-xyz"
        pod.status.reason = None
        pod.status.container_statuses = None
        pod_list = MagicMock()
        pod_list.items = [pod]
        mock_k8s["core_api"].list_namespaced_pod.return_value = pod_list

        result_line = json.dumps({
            "task_id": "t1",
            "status": "succeeded",
            "duration_ms": 5000,
        })
        mock_k8s["core_api"].read_namespaced_pod_log.return_value = (
            f"Some console output\nDAGCTL_RESULT:{result_line}\n"
        )

        status = dispatcher.poll(dispatch_id)
        assert status.is_complete
        assert "t1" in status.results
        assert status.results["t1"].status == "succeeded"

    def test_missing_result_marked_failed(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task("t1"), _make_task("t2")]
        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        job_status = MagicMock()
        job_status.status.completion_time = "2026-01-01T00:00:00Z"
        job_status.status.conditions = None
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        pod = MagicMock()
        pod.metadata.name = "dagctl-abc-xyz"
        pod.status.reason = None
        pod.status.container_statuses = None
        pod_list = MagicMock()
        pod_list.items = [pod]
        mock_k8s["core_api"].list_namespaced_pod.return_value = pod_list

        result_line = json.dumps({"task_id": "t1", "status": "succeeded", "duration_ms": 5000})
        mock_k8s["core_api"].read_namespaced_pod_log.return_value = (
            f"DAGCTL_RESULT:{result_line}\n"
        )

        status = dispatcher.poll(dispatch_id)
        assert status.is_complete
        assert status.results["t1"].status == "succeeded"
        assert status.results["t2"].status == "failed"
        assert "no result received" in status.results["t2"].error_message.lower()

    def test_pod_logs_unavailable(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher, ApiException

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task("t1")]
        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        job_status = MagicMock()
        job_status.status.completion_time = "2026-01-01T00:00:00Z"
        job_status.status.conditions = None
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        pod_list = MagicMock()
        pod_list.items = []
        mock_k8s["core_api"].list_namespaced_pod.return_value = pod_list

        status = dispatcher.poll(dispatch_id)
        assert status.is_complete
        assert status.results["t1"].status == "failed"


class TestK8sDispatcherCancel:
    def test_cancel_deletes_job(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task()]
        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        dispatcher.cancel(dispatch_id)
        mock_k8s["batch_api"].delete_namespaced_job.assert_called_once()


class TestFailureReasonExtraction:
    def test_oomkilled(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task("t1")]
        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        job_status = MagicMock()
        job_status.status.completion_time = None
        failed_cond = MagicMock()
        failed_cond.type = "Failed"
        failed_cond.status = "True"
        failed_cond.reason = "BackoffLimitExceeded"
        job_status.status.conditions = [failed_cond]
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        cs = MagicMock()
        cs.state.terminated.reason = "OOMKilled"
        cs.state.waiting = None
        cs.last_state.terminated = None
        pod = MagicMock()
        pod.metadata.name = "dagctl-abc-xyz"
        pod.status.reason = None
        pod.status.container_statuses = [cs]
        pod_list = MagicMock()
        pod_list.items = [pod]
        mock_k8s["core_api"].list_namespaced_pod.return_value = pod_list
        mock_k8s["core_api"].read_namespaced_pod_log.return_value = ""

        status = dispatcher.poll(dispatch_id)
        assert status.is_complete
        assert "OOMKilled" in status.results["t1"].error_message

    def test_image_pull_backoff(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task("t1")]
        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        job_status = MagicMock()
        job_status.status.completion_time = None
        failed_cond = MagicMock()
        failed_cond.type = "Failed"
        failed_cond.status = "True"
        failed_cond.reason = "BackoffLimitExceeded"
        job_status.status.conditions = [failed_cond]
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        cs = MagicMock()
        cs.state.terminated = None
        cs.state.waiting.reason = "ImagePullBackOff"
        cs.last_state.terminated = None
        pod = MagicMock()
        pod.metadata.name = "dagctl-abc-xyz"
        pod.status.reason = None
        pod.status.container_statuses = [cs]
        pod_list = MagicMock()
        pod_list.items = [pod]
        mock_k8s["core_api"].list_namespaced_pod.return_value = pod_list
        mock_k8s["core_api"].read_namespaced_pod_log.return_value = ""

        status = dispatcher.poll(dispatch_id)
        assert status.is_complete
        assert "cannot pull image" in status.results["t1"].error_message.lower()

    def test_deadline_exceeded(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task("t1")]
        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        job_status = MagicMock()
        job_status.status.completion_time = None
        failed_cond = MagicMock()
        failed_cond.type = "Failed"
        failed_cond.status = "True"
        failed_cond.reason = "DeadlineExceeded"
        job_status.status.conditions = [failed_cond]
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        pod_list = MagicMock()
        pod_list.items = []
        mock_k8s["core_api"].list_namespaced_pod.return_value = pod_list
        mock_k8s["core_api"].read_namespaced_pod_log.return_value = ""

        status = dispatcher.poll(dispatch_id)
        assert status.is_complete
        assert "deadline" in status.results["t1"].error_message.lower()

    def test_eviction(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)
        tasks = [_make_task("t1")]
        dispatch_id = dispatcher.dispatch(tasks, "run1", config)

        job_status = MagicMock()
        job_status.status.completion_time = None
        failed_cond = MagicMock()
        failed_cond.type = "Failed"
        failed_cond.status = "True"
        failed_cond.reason = "BackoffLimitExceeded"
        job_status.status.conditions = [failed_cond]
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        pod = MagicMock()
        pod.metadata.name = "dagctl-abc-xyz"
        pod.status.reason = "Evicted"
        pod.status.container_statuses = None
        pod_list = MagicMock()
        pod_list.items = [pod]
        mock_k8s["core_api"].list_namespaced_pod.return_value = pod_list
        mock_k8s["core_api"].read_namespaced_pod_log.return_value = ""

        status = dispatcher.poll(dispatch_id)
        assert status.is_complete
        assert "evict" in status.results["t1"].error_message.lower()


class TestCheckJobAlive:
    def test_running_job(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        job_status = MagicMock()
        job_status.status.completion_time = None
        job_status.status.conditions = None
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        assert dispatcher.check_job_alive("dagctl-abc12345") == "running"

    def test_completed_job(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        job_status = MagicMock()
        job_status.status.completion_time = "2026-01-01T00:00:00Z"
        job_status.status.conditions = None
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        assert dispatcher.check_job_alive("dagctl-abc12345") == "completed"

    def test_failed_job(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        job_status = MagicMock()
        job_status.status.completion_time = None
        failed_cond = MagicMock()
        failed_cond.type = "Failed"
        failed_cond.status = "True"
        job_status.status.conditions = [failed_cond]
        mock_k8s["batch_api"].read_namespaced_job.return_value = job_status

        assert dispatcher.check_job_alive("dagctl-abc12345") == "completed"

    def test_not_found(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher, ApiException

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        mock_k8s["batch_api"].read_namespaced_job.side_effect = ApiException(status=404)

        assert dispatcher.check_job_alive("dagctl-gone") == "not_found"

    def test_api_error_propagates(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher, ApiException

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        mock_k8s["batch_api"].read_namespaced_job.side_effect = ApiException(status=500)

        with pytest.raises(ApiException):
            dispatcher.check_job_alive("dagctl-abc12345")


class TestReconcile:
    def _make_k8s_job(self, name, task_ids, is_complete=False):
        job = MagicMock()
        job.metadata.name = name
        job.metadata.annotations = {"dagctl.io/task-ids": ",".join(task_ids)}
        job.status.completion_time = "2026-01-01T00:00:00Z" if is_complete else None
        job.status.conditions = None
        return job

    def test_discovers_running_jobs(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        job_list = MagicMock()
        job_list.items = [self._make_k8s_job("dagctl-aaa", ["t1", "t2"])]
        mock_k8s["batch_api"].list_namespaced_job.return_value = job_list

        discovered = dispatcher.reconcile()

        assert len(discovered) == 1
        dispatch_id = list(discovered.keys())[0]
        job_name, task_ids, is_complete = discovered[dispatch_id]
        assert job_name == "dagctl-aaa"
        assert task_ids == ["t1", "t2"]
        assert is_complete is False

    def test_discovers_completed_jobs(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        job_list = MagicMock()
        job_list.items = [self._make_k8s_job("dagctl-bbb", ["t3"], is_complete=True)]
        mock_k8s["batch_api"].list_namespaced_job.return_value = job_list

        discovered = dispatcher.reconcile()

        assert len(discovered) == 1
        _, _, is_complete = list(discovered.values())[0]
        assert is_complete is True

    def test_skips_already_tracked_jobs(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        # Dispatch a job first so it's tracked
        tasks = [_make_task("t1")]
        dispatcher.dispatch(tasks, "run1", config, job_name="dagctl-tracked")

        # Reconcile finds the same job plus a new one
        job_list = MagicMock()
        job_list.items = [
            self._make_k8s_job("dagctl-tracked", ["t1"]),
            self._make_k8s_job("dagctl-new", ["t2"]),
        ]
        mock_k8s["batch_api"].list_namespaced_job.return_value = job_list

        discovered = dispatcher.reconcile()

        assert len(discovered) == 1
        _, task_ids, _ = list(discovered.values())[0]
        assert task_ids == ["t2"]

    def test_skips_jobs_without_task_ids_annotation(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        job = MagicMock()
        job.metadata.name = "dagctl-orphan"
        job.metadata.annotations = {}
        job.status.completion_time = None
        job.status.conditions = None

        job_list = MagicMock()
        job_list.items = [job]
        mock_k8s["batch_api"].list_namespaced_job.return_value = job_list

        discovered = dispatcher.reconcile()
        assert len(discovered) == 0

    def test_registers_in_dispatches_for_poll(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        job_list = MagicMock()
        job_list.items = [self._make_k8s_job("dagctl-ccc", ["t1"])]
        mock_k8s["batch_api"].list_namespaced_job.return_value = job_list

        discovered = dispatcher.reconcile()
        dispatch_id = list(discovered.keys())[0]

        # poll() should now recognize this dispatch_id
        assert dispatch_id in dispatcher._dispatches
        job_name, task_ids = dispatcher._dispatches[dispatch_id]
        assert job_name == "dagctl-ccc"
        assert task_ids == ["t1"]

    def test_api_failure_is_not_reported_as_no_jobs(self, mock_k8s):
        """A failed list must not look like an empty namespace: the scheduler
        would plan over Jobs that are still running."""
        from dagctl._k8s.jobs import K8sDispatcher, ApiException

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        mock_k8s["batch_api"].list_namespaced_job.side_effect = ApiException(status=500)

        with pytest.raises(ApiException):
            dispatcher.reconcile()

    def test_mixed_running_and_completed(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        job_list = MagicMock()
        job_list.items = [
            self._make_k8s_job("dagctl-run1", ["t1", "t2"]),
            self._make_k8s_job("dagctl-done1", ["t3"], is_complete=True),
            self._make_k8s_job("dagctl-run2", ["t4"]),
        ]
        mock_k8s["batch_api"].list_namespaced_job.return_value = job_list

        discovered = dispatcher.reconcile()

        assert len(discovered) == 3
        completions = {v[0]: v[2] for v in discovered.values()}
        assert completions["dagctl-run1"] is False
        assert completions["dagctl-done1"] is True
        assert completions["dagctl-run2"] is False

    def test_failed_condition_counts_as_complete(self, mock_k8s):
        from dagctl._k8s.jobs import K8sDispatcher

        config = _make_config()
        dispatcher = K8sDispatcher(config)

        job = MagicMock()
        job.metadata.name = "dagctl-fail"
        job.metadata.annotations = {"dagctl.io/task-ids": "t1"}
        job.status.completion_time = None
        failed_cond = MagicMock()
        failed_cond.type = "Failed"
        failed_cond.status = "True"
        job.status.conditions = [failed_cond]

        job_list = MagicMock()
        job_list.items = [job]
        mock_k8s["batch_api"].list_namespaced_job.return_value = job_list

        discovered = dispatcher.reconcile()

        assert len(discovered) == 1
        _, _, is_complete = list(discovered.values())[0]
        assert is_complete is True
