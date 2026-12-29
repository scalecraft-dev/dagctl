"""The Helm chart renders what the dagctl CLI and config loader accept.

These render the chart with `helm template` and push the output through the
real code paths, so a renamed flag or config key breaks a test here rather
than a deployment.
"""

import shutil
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml
from kubernetes import client as k8s_client

from dagctl._cmd_janitor import janitor
from dagctl._cmd_run import run
from dagctl._config_file import apply_config_to_kwargs
from dagctl.config import ExecutorConfig, validate_dispatch
from dagctl.models import IntervalTask, TaskState

CHART = Path(__file__).parent.parent / "charts" / "dagctl"
REQUIRED = {
    "image.repository": "registry.example/project",
    "image.tag": "abc123",
    "project.environment": "prod",
}

pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="helm not installed")


def _render(values: dict | None = None, sets: dict | None = None, tmp_path=None) -> list[dict]:
    cmd = ["helm", "template", "ape", str(CHART), "--namespace", "pipelines"]
    for key, value in {**REQUIRED, **(sets or {})}.items():
        cmd += ["--set-string", f"{key}={value}"]
    if values is not None:
        values_file = tmp_path / "values.yaml"
        values_file.write_text(yaml.safe_dump(values))
        cmd += ["-f", str(values_file)]
    out = subprocess.run(cmd, check=True, capture_output=True, text=True).stdout
    return [doc for doc in yaml.safe_load_all(out) if doc]


def _one(docs, kind, name=None):
    found = [d for d in docs if d["kind"] == kind and name in (None, d["metadata"]["name"])]
    assert len(found) == 1, [(d["kind"], d["metadata"]["name"]) for d in docs]
    return found[0]


def _executor_config(docs) -> ExecutorConfig:
    raw = yaml.safe_load(_one(docs, "ConfigMap")["data"]["dagctl.yaml"])
    kwargs = apply_config_to_kwargs(raw, {})
    config = ExecutorConfig(project_path="/app/project", environment="prod", **kwargs)
    validate_dispatch(config)
    return config


def _worker_job(config: ExecutorConfig) -> dict:
    batch_api = MagicMock()
    task = IntervalTask(
        task_id="t1", run_id="run1", model_fqn="db.schema.model",
        interval_start_ms=0, interval_end_ms=3600000,
        state=TaskState.RUNNING, dependencies=frozenset(),
    )
    with (
        patch("dagctl._k8s.jobs.k8s_config"),
        patch("dagctl._k8s.jobs.k8s_client.BatchV1Api", return_value=batch_api),
        patch("dagctl._k8s.jobs.k8s_client.CoreV1Api"),
    ):
        from dagctl._k8s.jobs import K8sDispatcher

        K8sDispatcher(config).dispatch([task], "run1", config, job_name="dagctl-test")
    job = batch_api.create_namespaced_job.call_args.kwargs["body"]
    return k8s_client.ApiClient().sanitize_for_serialization(job)


FULL_VALUES = {
    "env": [
        {"name": "WAREHOUSE", "value": "bq"},
        {"name": "TOKEN", "valueFrom": {"secretKeyRef": {"name": "s", "key": "token"}}},
    ],
    "envFrom": [{"secretRef": {"name": "warehouse"}}],
    "volumes": [{"name": "project", "emptyDir": {}}],
    "volumeMounts": [{"name": "project", "mountPath": "/app/project"}],
    "initContainers": [{"name": "git-sync", "image": "git-sync:v4", "args": ["--one-time"]}],
    "nodeSelector": {"pool": "batch"},
    "tolerations": [{"key": "batch", "operator": "Exists"}],
    "imagePullSecrets": ["registry"],
    "worker": {
        "podLabels": {"team": "data"},
        "podAnnotations": {"example.com/a": "true"},
        "serviceAccount": {"annotations": {"iam.gke.io/gcp-service-account": "w@p.iam"}},
    },
}


def test_required_values_are_enforced():
    for missing in REQUIRED:
        cmd = ["helm", "template", "ape", str(CHART)]
        for key, value in REQUIRED.items():
            if key != missing:
                cmd += ["--set-string", f"{key}={value}"]
        result = subprocess.run(cmd, capture_output=True, text=True)
        assert result.returncode != 0
        assert f"{missing} is required" in result.stderr


def test_default_render_produces_a_valid_dagctl_config_with_no_unknown_keys(caplog):
    config = _executor_config(_render())

    assert "unrecognized" not in caplog.text
    assert config.dispatch_mode == "k8s"
    assert config.k8s_namespace == "pipelines"
    assert config.k8s_image == "registry.example/project:abc123"
    assert config.k8s_service_account == "ape-dagctl-worker"


def test_scheduler_and_janitor_arguments_are_accepted_by_the_cli(tmp_path):
    docs = _render(sets={"project.path": str(tmp_path)})
    scheduler = _one(docs, "Deployment")["spec"]["template"]["spec"]["containers"][0]
    cron = _one(docs, "CronJob")["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    janitor_container = cron["containers"][0]

    assert scheduler["command"] == ["dagctl", "run"]
    params = run.make_context("run", list(scheduler["args"])).params
    assert params["environment"] == "prod"
    assert params["project_path"] == str(tmp_path)
    assert params["state_db"] == "/var/lib/dagctl/state.db"
    assert params["once"] is False

    assert janitor_container["command"] == ["dagctl", "janitor"]
    assert janitor.make_context("janitor", list(janitor_container["args"])).params[
        "project_path"
    ] == str(tmp_path)


def test_config_file_is_mounted_where_dagctl_reads_it():
    docs = _render()
    pod = _one(docs, "Deployment")["spec"]["template"]["spec"]
    mounts = {m["mountPath"]: m for m in pod["containers"][0]["volumeMounts"]}

    assert mounts["/app/project/dagctl.yaml"]["subPath"] == "dagctl.yaml"
    assert "/var/lib/dagctl" in mounts


def test_single_scheduler_replaced_not_rolled_with_persistent_state():
    docs = _render()
    deployment = _one(docs, "Deployment")

    assert deployment["spec"]["replicas"] == 1
    assert deployment["spec"]["strategy"] == {"type": "Recreate"}
    claim = _one(docs, "PersistentVolumeClaim")
    volumes = {v["name"]: v for v in deployment["spec"]["template"]["spec"]["volumes"]}
    assert volumes["state"]["persistentVolumeClaim"]["claimName"] == claim["metadata"]["name"]


def test_only_the_scheduler_is_bound_to_the_job_role():
    docs = _render()
    binding = _one(docs, "RoleBinding")
    role = _one(docs, "Role")
    deployment = _one(docs, "Deployment")

    assert binding["roleRef"]["name"] == role["metadata"]["name"]
    assert [s["name"] for s in binding["subjects"]] == ["ape-dagctl"]
    assert deployment["spec"]["template"]["spec"]["serviceAccountName"] == "ape-dagctl"
    granted = {(r, v) for rule in role["rules"] for r in rule["resources"] for v in rule["verbs"]}
    assert ("jobs", "create") in granted and ("pods/log", "get") in granted
    assert not any(r in ("secrets", "configmaps") for r, _ in granted)


def test_shared_pod_settings_reach_scheduler_janitor_and_worker_jobs(tmp_path):
    docs = _render(values=FULL_VALUES, tmp_path=tmp_path)
    scheduler = _one(docs, "Deployment")["spec"]["template"]["spec"]
    janitor_pod = _one(docs, "CronJob")["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    worker_template = _worker_job(_executor_config(docs))["spec"]["template"]
    worker = worker_template["spec"]

    for pod in (scheduler, janitor_pod, worker):
        container = pod["containers"][0]
        assert pod["nodeSelector"] == {"pool": "batch"}
        assert pod["tolerations"] == FULL_VALUES["tolerations"]
        assert pod["initContainers"] == FULL_VALUES["initContainers"]
        assert pod["imagePullSecrets"] == [{"name": "registry"}]
        assert {"name": "project", "emptyDir": {}} in pod["volumes"]
        assert FULL_VALUES["volumeMounts"][0] in container["volumeMounts"]
        assert container["envFrom"] == FULL_VALUES["envFrom"]
        for entry in FULL_VALUES["env"]:
            assert entry in container["env"]
        assert pod["securityContext"]["runAsNonRoot"] is True
        assert container["securityContext"]["allowPrivilegeEscalation"] is False
        assert container["image"] == "registry.example/project:abc123"

    assert worker["serviceAccountName"] == janitor_pod["serviceAccountName"] == "ape-dagctl-worker"
    assert worker_template["metadata"]["labels"]["team"] == "data"
    assert worker_template["metadata"]["annotations"] == {"example.com/a": "true"}
    worker_sa = _one(docs, "ServiceAccount", "ape-dagctl-worker")
    assert worker_sa["metadata"]["annotations"] == {"iam.gke.io/gcp-service-account": "w@p.iam"}


def test_existing_service_accounts_and_claim_are_used_not_created(tmp_path):
    docs = _render(
        values={
            "scheduler": {"serviceAccount": {"create": False, "name": "sched"}},
            "worker": {"serviceAccount": {"create": False, "name": "work"}},
            "persistence": {"existingClaim": "my-claim"},
            "janitor": {"enabled": False},
        },
        tmp_path=tmp_path,
    )

    kinds = [d["kind"] for d in docs]
    assert "ServiceAccount" not in kinds
    assert "PersistentVolumeClaim" not in kinds
    assert "CronJob" not in kinds
    pod = _one(docs, "Deployment")["spec"]["template"]["spec"]
    assert pod["serviceAccountName"] == "sched"
    assert _one(docs, "RoleBinding")["subjects"][0]["name"] == "sched"
    assert _executor_config(docs).k8s_service_account == "work"
    volumes = {v["name"]: v for v in pod["volumes"]}
    assert volumes["state"]["persistentVolumeClaim"]["claimName"] == "my-claim"
