"""The worker pod template options reach the Job manifest sent to Kubernetes."""

from unittest.mock import MagicMock, patch

import pytest
from kubernetes import client as real_k8s_client

from dagctl._config_file import apply_config_to_kwargs
from dagctl.config import ConfigError, ExecutorConfig
from dagctl.models import IntervalTask, TaskState

POD_TEMPLATE_YAML = {
    "worker_env_from": [{"secretRef": {"name": "warehouse-credentials"}}],
    "pod_labels": {"team": "data-platform"},
    "pod_annotations": {"example.com/scrape": "true"},
    "node_selector": {"workload": "batch"},
    "tolerations": [{"key": "batch", "operator": "Exists", "effect": "NoSchedule"}],
    "affinity": {
        "nodeAffinity": {
            "requiredDuringSchedulingIgnoredDuringExecution": {
                "nodeSelectorTerms": [
                    {"matchExpressions": [{"key": "zone", "operator": "In", "values": ["a"]}]}
                ]
            }
        }
    },
    "volumes": [
        {"name": "project", "emptyDir": {}},
        {
            "name": "gcp-token",
            "projected": {
                "sources": [
                    {"serviceAccountToken": {"path": "token", "audience": "example"}}
                ]
            },
        },
    ],
    "volume_mounts": [{"name": "project", "mountPath": "/app/project"}],
    "init_containers": [
        {
            "name": "git-sync",
            "image": "registry.k8s.io/git-sync/git-sync:v4.2.3",
            "args": ["--one-time"],
            "volumeMounts": [{"name": "project", "mountPath": "/git"}],
        }
    ],
    "image_pull_secrets": ["registry-credentials"],
    "image_pull_policy": "IfNotPresent",
    "pod_security_context": {"runAsNonRoot": True, "fsGroup": 1000},
    "container_security_context": {"allowPrivilegeEscalation": False},
}


def _task():
    return IntervalTask(
        task_id="t1",
        run_id="run1",
        model_fqn="db.schema.model",
        interval_start_ms=0,
        interval_end_ms=3600000,
        state=TaskState.RUNNING,
        dependencies=frozenset(),
    )


def _dispatched_manifest(**config_overrides) -> dict:
    """Dispatch one task and return the Job as the JSON Kubernetes would receive.

    Only the API calls are stubbed; the Job is built from the real client models
    and serialized by the real client, so a field the client would drop or
    reject shows up here.
    """
    config = ExecutorConfig(
        project_path="/app/project",
        environment="prod",
        dispatch_mode="k8s",
        k8s_namespace="dagctl-workers",
        k8s_image="registry.example/worker:1",
        k8s_service_account="dagctl-worker",
        **config_overrides,
    )
    batch_api = MagicMock()
    with (
        patch("dagctl._k8s.jobs.k8s_config"),
        patch("dagctl._k8s.jobs.k8s_client.BatchV1Api", return_value=batch_api),
        patch("dagctl._k8s.jobs.k8s_client.CoreV1Api"),
    ):
        from dagctl._k8s.jobs import K8sDispatcher

        K8sDispatcher(config).dispatch([_task()], "run1", config, job_name="dagctl-test")

    job = batch_api.create_namespaced_job.call_args.kwargs["body"]
    return real_k8s_client.ApiClient().sanitize_for_serialization(job)


def test_defaults_add_nothing_to_the_pod():
    pod = _dispatched_manifest()["spec"]["template"]
    spec, container = pod["spec"], pod["spec"]["containers"][0]

    assert set(spec) == {"containers", "restartPolicy", "serviceAccountName"}
    assert set(container) == {"name", "image", "env", "resources"}
    assert "annotations" not in pod["metadata"]


def test_pod_template_from_yaml_reaches_the_manifest():
    kwargs = apply_config_to_kwargs({"k8s": POD_TEMPLATE_YAML}, {})
    pod = _dispatched_manifest(**kwargs)["spec"]["template"]
    spec, container = pod["spec"], pod["spec"]["containers"][0]

    assert spec["nodeSelector"] == POD_TEMPLATE_YAML["node_selector"]
    assert spec["tolerations"] == POD_TEMPLATE_YAML["tolerations"]
    assert spec["affinity"] == POD_TEMPLATE_YAML["affinity"]
    assert spec["volumes"] == POD_TEMPLATE_YAML["volumes"]
    assert spec["initContainers"] == POD_TEMPLATE_YAML["init_containers"]
    assert spec["imagePullSecrets"] == [{"name": "registry-credentials"}]
    assert spec["securityContext"] == POD_TEMPLATE_YAML["pod_security_context"]
    assert container["envFrom"] == POD_TEMPLATE_YAML["worker_env_from"]
    assert container["volumeMounts"] == POD_TEMPLATE_YAML["volume_mounts"]
    assert container["imagePullPolicy"] == "IfNotPresent"
    assert container["securityContext"] == POD_TEMPLATE_YAML["container_security_context"]
    assert pod["metadata"]["annotations"] == POD_TEMPLATE_YAML["pod_annotations"]
    assert pod["metadata"]["labels"]["team"] == "data-platform"


def test_user_labels_cannot_replace_dagctl_labels():
    pod = _dispatched_manifest(
        k8s_pod_labels={
            "app.kubernetes.io/managed-by": "someone-else",
            "dagctl.io/run-id": "spoofed",
            "team": "data-platform",
        }
    )["spec"]["template"]

    labels = pod["metadata"]["labels"]
    assert labels["app.kubernetes.io/managed-by"] == "dagctl"
    assert labels["dagctl.io/run-id"] == "run1"
    assert labels["team"] == "data-platform"


def test_job_labels_are_not_changed_by_pod_labels():
    manifest = _dispatched_manifest(k8s_pod_labels={"team": "data-platform"})

    assert "team" not in manifest["metadata"]["labels"]


@pytest.mark.parametrize(
    "key,value",
    [
        ("node_selector", ["workload=batch"]),
        ("node_selector", {"spot": True}),
        ("pod_labels", {"count": 3}),
        ("tolerations", {"key": "batch"}),
        ("tolerations", ["batch"]),
        ("volumes", "project"),
        ("volume_mounts", [["project", "/app"]]),
        ("init_containers", {"name": "git-sync"}),
        ("worker_env_from", "warehouse-credentials"),
        ("affinity", []),
        ("image_pull_secrets", [{"name": "registry-credentials"}]),
        ("image_pull_secrets", "registry-credentials"),
        ("image_pull_policy", True),
        ("pod_security_context", "restricted"),
    ],
)
def test_wrong_shape_is_a_config_error_naming_the_key(key, value):
    with pytest.raises(ConfigError, match=f"k8s.{key}"):
        apply_config_to_kwargs({"k8s": {key: value}}, {})


def test_null_and_absent_keys_leave_defaults():
    assert apply_config_to_kwargs({"k8s": {"node_selector": None}}, {}) == {}


def test_pod_template_keys_are_not_reported_as_unknown(caplog):
    apply_config_to_kwargs({"k8s": POD_TEMPLATE_YAML}, {})

    assert "unrecognized" not in caplog.text
