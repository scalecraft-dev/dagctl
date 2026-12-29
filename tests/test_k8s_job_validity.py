"""Jobs built for real model names are acceptable to Kubernetes."""

import json
import re
from unittest.mock import MagicMock, patch

import pytest
from kubernetes import client as k8s_client
from kubernetes.client.exceptions import ApiException

from dagctl._k8s.jobs import K8sDispatcher, _label_value
from dagctl.config import ExecutorConfig
from dagctl.dispatcher import DispatchRejectedError
from dagctl.models import IntervalTask, TaskState

# https://kubernetes.io/docs/concepts/overview/working-with-objects/labels/#syntax-and-character-set
LABEL_VALUE = re.compile(r"^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$")

MODEL_NAMES = [
    '"memory"."s"."a"',
    '"my-project"."analytics"."orders"',
    '"warehouse-prod"."staging_ops"."daily_freshness"',
    "db.schema.model",
    '"p"."' + "s" * 40 + '"."' + "m" * 40 + '"',
    '"p"."s"."' + "x" * 61 + '"',          # truncation lands on a separator
    '"p"."s"."orders v2 (legacy)"',
    '"..."',
    "",
]


def _task(model_fqn):
    return IntervalTask(
        task_id="t1", run_id="run1", model_fqn=model_fqn,
        interval_start_ms=0, interval_end_ms=3600000,
        state=TaskState.RUNNING, dependencies=frozenset(),
    )


def _dispatcher(batch_api):
    config = ExecutorConfig(
        project_path="/app/project", environment="prod", dispatch_mode="k8s",
        k8s_namespace="ns", k8s_image="img:1", k8s_service_account="sa",
    )
    with (
        patch("dagctl._k8s.jobs.k8s_config"),
        patch("dagctl._k8s.jobs.k8s_client.BatchV1Api", return_value=batch_api),
        patch("dagctl._k8s.jobs.k8s_client.CoreV1Api"),
    ):
        return K8sDispatcher(config), config


@pytest.mark.parametrize("name", MODEL_NAMES)
def test_label_value_is_always_valid(name):
    value = _label_value(name)

    assert len(value) <= 63
    assert LABEL_VALUE.match(value), value


@pytest.mark.parametrize("name", MODEL_NAMES)
def test_every_label_on_the_job_and_pod_is_valid_and_the_exact_name_is_kept(name):
    batch_api = MagicMock()
    dispatcher, config = _dispatcher(batch_api)

    dispatcher.dispatch([_task(name)], "run1", config, job_name="dagctl-test")

    job = k8s_client.ApiClient().sanitize_for_serialization(
        batch_api.create_namespaced_job.call_args.kwargs["body"]
    )
    for labels in (job["metadata"]["labels"], job["spec"]["template"]["metadata"]["labels"]):
        for key, value in labels.items():
            assert LABEL_VALUE.match(value), (key, value)
    assert job["metadata"]["annotations"]["dagctl.io/model-fqn"] == name


def test_readable_part_of_the_model_name_survives_in_the_label():
    assert _label_value('"my-project"."analytics"."orders"') == "my-project_._analytics_._orders"


def _api_error(status, message="spec is invalid"):
    error = ApiException(status=status, reason="Reason")
    error.body = json.dumps({"kind": "Status", "message": message})
    return error


@pytest.mark.parametrize("status", [400, 403, 404, 422])
def test_job_kubernetes_will_never_accept_is_reported_as_rejected(status):
    batch_api = MagicMock()
    batch_api.create_namespaced_job.side_effect = _api_error(status, "metadata.labels: Invalid")
    dispatcher, config = _dispatcher(batch_api)

    with pytest.raises(DispatchRejectedError, match="metadata.labels: Invalid") as raised:
        dispatcher.dispatch([_task("db.s.m")], "run1", config, job_name="dagctl-test")

    assert f"HTTP {status}" in str(raised.value)
    assert dispatcher._dispatches == {}


@pytest.mark.parametrize("status", [409, 429, 500, 503])
def test_transient_create_errors_are_not_treated_as_rejection(status):
    batch_api = MagicMock()
    batch_api.create_namespaced_job.side_effect = _api_error(status)
    dispatcher, config = _dispatcher(batch_api)

    with pytest.raises(ApiException) as raised:
        dispatcher.dispatch([_task("db.s.m")], "run1", config, job_name="dagctl-test")

    assert not isinstance(raised.value, DispatchRejectedError)


def test_job_state_is_read_without_the_status_subresource():
    """`get jobs` is all the scheduler's Role needs; jobs/status is a separate grant."""
    batch_api = MagicMock()
    batch_api.read_namespaced_job.return_value.status.completion_time = None
    batch_api.read_namespaced_job.return_value.status.conditions = None
    dispatcher, config = _dispatcher(batch_api)
    dispatch_id = dispatcher.dispatch([_task("db.s.m")], "run1", config, job_name="j")

    assert dispatcher.poll(dispatch_id).is_complete is False
    assert dispatcher.check_job_alive("j") == "running"
    batch_api.read_namespaced_job_status.assert_not_called()


def _config(**overrides):
    base = dict(
        project_path="/app/project", environment="prod", dispatch_mode="k8s",
        k8s_namespace="ns", k8s_image="img:1", k8s_service_account="sa",
    )
    return ExecutorConfig(**{**base, **overrides})


def _dispatcher_for(config, batch_api):
    with (
        patch("dagctl._k8s.jobs.k8s_config"),
        patch("dagctl._k8s.jobs.k8s_client.BatchV1Api", return_value=batch_api),
        patch("dagctl._k8s.jobs.k8s_client.CoreV1Api"),
    ):
        return K8sDispatcher(config)


def _scheduler_label_on_job(config):
    batch_api = MagicMock()
    _dispatcher_for(config, batch_api).dispatch([_task("db.s.m")], "r", config, job_name="j")
    job = k8s_client.ApiClient().sanitize_for_serialization(
        batch_api.create_namespaced_job.call_args.kwargs["body"]
    )
    return job["metadata"]["labels"]["dagctl.io/scheduler"]


def test_jobs_are_labelled_with_their_scheduler_and_reconcile_lists_only_those():
    config = _config(scheduler_id="orders-prod")
    batch_api = MagicMock()
    batch_api.list_namespaced_job.return_value.items = []
    dispatcher = _dispatcher_for(config, batch_api)

    dispatcher.reconcile()

    assert _scheduler_label_on_job(config) == "orders-prod"
    selector = batch_api.list_namespaced_job.call_args.kwargs["label_selector"]
    assert "dagctl.io/scheduler=orders-prod" in selector.split(",")
    assert "app.kubernetes.io/managed-by=dagctl" in selector.split(",")


def test_default_scheduler_identity_separates_environments_and_projects():
    labels = {
        _scheduler_label_on_job(_config()),
        _scheduler_label_on_job(_config(environment="dev")),
        _scheduler_label_on_job(_config(project_path="/app/other")),
    }

    assert len(labels) == 3
    assert all(LABEL_VALUE.match(v) for v in labels)
    assert _scheduler_label_on_job(_config()) == _scheduler_label_on_job(_config())


def test_scheduler_id_that_is_not_a_valid_label_is_made_valid():
    assert LABEL_VALUE.match(_scheduler_label_on_job(_config(scheduler_id="team a/orders:prod")))


def test_failed_listing_is_raised_not_reported_as_empty():
    batch_api = MagicMock()
    batch_api.list_namespaced_job.side_effect = _api_error(503)

    with pytest.raises(ApiException):
        _dispatcher_for(_config(), batch_api).reconcile()


def test_quota_refusal_is_retried_not_treated_as_a_bad_job():
    batch_api = MagicMock()
    batch_api.create_namespaced_job.side_effect = _api_error(
        403, 'jobs.batch "j" is forbidden: exceeded quota: jobs, requested: count/jobs.batch=1'
    )
    dispatcher, config = _dispatcher(batch_api)

    with pytest.raises(ApiException) as raised:
        dispatcher.dispatch([_task("db.s.m")], "run1", config, job_name="j")

    assert not isinstance(raised.value, DispatchRejectedError)


@pytest.mark.parametrize("value", ["900", 0, -5, True, None])
def test_liveness_timeout_must_be_a_positive_number(value):
    from dagctl.config import ConfigError, validate_dispatch

    with pytest.raises(ConfigError, match="liveness_timeout_seconds"):
        validate_dispatch(_config(health_liveness_timeout_seconds=value))


def _pod_with_init_status(*, terminated=None, waiting=None):
    init = MagicMock()
    init.name = "git-sync"
    init.state.terminated = terminated
    init.state.waiting = waiting
    pod = MagicMock()
    pod.metadata.name = "dagctl-abc-xyz"
    pod.status.reason = None
    pod.status.init_container_statuses = [init]
    pod.status.container_statuses = None
    return pod


def _failure_reason(pod) -> str:
    batch_api = MagicMock()
    batch_api.read_namespaced_job.return_value.status.conditions = None
    core_api = MagicMock()
    core_api.list_namespaced_pod.return_value.items = [pod]
    with (
        patch("dagctl._k8s.jobs.k8s_config"),
        patch("dagctl._k8s.jobs.k8s_client.BatchV1Api", return_value=batch_api),
        patch("dagctl._k8s.jobs.k8s_client.CoreV1Api", return_value=core_api),
    ):
        return K8sDispatcher(_config())._extract_failure_reason("dagctl-abc")


def test_failed_init_container_is_named_as_the_reason_the_task_did_not_start():
    terminated = MagicMock(exit_code=128, reason="Error", message="could not read Username")

    reason = _failure_reason(_pod_with_init_status(terminated=terminated))

    assert "init container 'git-sync' failed" in reason
    assert "exit code 128" in reason
    assert "could not read Username" in reason
    assert "kubectl logs dagctl-abc-xyz -c git-sync" in reason


def test_init_container_stuck_pulling_its_image_is_reported():
    waiting = MagicMock(reason="ImagePullBackOff")

    reason = _failure_reason(_pod_with_init_status(waiting=waiting))

    assert "init container 'git-sync' is stuck (ImagePullBackOff)" in reason


def test_successful_init_container_is_not_blamed():
    terminated = MagicMock(exit_code=0, reason="Completed", message=None)

    reason = _failure_reason(_pod_with_init_status(terminated=terminated))

    assert "init container" not in reason
