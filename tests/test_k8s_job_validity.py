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
