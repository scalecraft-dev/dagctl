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

from dagctl._cmd_apply import apply as apply_command
from dagctl._cmd_janitor import janitor
from dagctl._cmd_run import run
from dagctl._config_file import apply_config_to_kwargs
from dagctl.config import ConfigError, ExecutorConfig, validate_dispatch
from dagctl.models import IntervalTask, TaskState

CHART = Path(__file__).parent.parent / "charts" / "dagctl"
REQUIRED = {
    "image.repository": "registry.example/project",
    "image.tag": "abc123",
    "project.environment": "prod",
}

pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="helm not installed")


def _render(values: dict | None = None, sets: dict | None = None, tmp_path=None) -> list[dict]:
    cmd = ["helm", "template", "demo", str(CHART), "--namespace", "pipelines"]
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
        cmd = ["helm", "template", "demo", str(CHART)]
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
    assert config.k8s_service_account == "demo-dagctl-worker"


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
    assert [s["name"] for s in binding["subjects"]] == ["demo-dagctl"]
    assert deployment["spec"]["template"]["spec"]["serviceAccountName"] == "demo-dagctl"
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

    assert worker["serviceAccountName"] == janitor_pod["serviceAccountName"] == "demo-dagctl-worker"
    assert worker_template["metadata"]["labels"]["team"] == "data"
    assert worker_template["metadata"]["annotations"] == {"example.com/a": "true"}
    worker_sa = _one(docs, "ServiceAccount", "demo-dagctl-worker")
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


def _pods(docs):
    return {
        "scheduler": _one(docs, "Deployment")["spec"]["template"]["spec"],
        "janitor": _one(docs, "CronJob")["spec"]["jobTemplate"]["spec"]["template"]["spec"],
        "worker": _worker_job(_executor_config(docs))["spec"]["template"]["spec"],
    }


def test_every_pod_gets_a_writable_cache_under_the_project_path():
    for name, pod in _pods(_render()).items():
        mounts = {m["mountPath"]: m["name"] for m in pod["containers"][0]["volumeMounts"]}
        volumes = {v["name"]: v for v in pod["volumes"]}
        assert mounts.get("/app/project/.cache") == "project-cache", name
        assert volumes["project-cache"] == {"name": "project-cache", "emptyDir": {}}, name


def test_cache_volume_can_be_turned_off(tmp_path):
    docs = _render(values={"project": {"cacheVolume": {"enabled": False}}}, tmp_path=tmp_path)

    for name, pod in _pods(docs).items():
        mounts = [m["mountPath"] for m in pod["containers"][0].get("volumeMounts", [])]
        assert "/app/project/.cache" not in mounts, name


def test_liveness_timeout_reaches_the_scheduler_config(tmp_path):
    docs = _render(values={"scheduler": {"livenessTimeoutSeconds": 1800}}, tmp_path=tmp_path)

    assert _executor_config(docs).health_liveness_timeout_seconds == 1800


def test_unquoted_numeric_image_tag_is_refused_not_mangled(tmp_path):
    values_file = tmp_path / "values.yaml"
    values_file.write_text(
        "image:\n  repository: r\n  tag: 20261229\nproject:\n  environment: prod\n"
    )
    result = subprocess.run(
        ["helm", "template", "demo", str(CHART), "-f", str(values_file)],
        capture_output=True, text=True,
    )

    assert result.returncode != 0
    assert "image.tag must be a string" in result.stderr


def test_long_and_numeric_release_names_render_valid_object_names():
    for release in ("r" * 53, "12345"):
        cmd = ["helm", "template", release, str(CHART)]
        for key, value in REQUIRED.items():
            cmd += ["--set-string", f"{key}={value}"]
        out = subprocess.run(cmd, check=True, capture_output=True, text=True).stdout
        docs = [d for d in yaml.safe_load_all(out) if d]

        assert len(_one(docs, "CronJob")["metadata"]["name"]) <= 52
        for doc in docs:
            assert len(doc["metadata"]["name"]) <= 63
            instance = doc["metadata"]["labels"]["app.kubernetes.io/instance"]
            assert isinstance(instance, str)


def test_scheduler_pod_labels_cannot_break_the_deployment_selector(tmp_path):
    docs = _render(
        values={"scheduler": {"podLabels": {"app.kubernetes.io/component": "x", "team": "data"}}},
        tmp_path=tmp_path,
    )
    deployment = _one(docs, "Deployment")
    labels = deployment["spec"]["template"]["metadata"]["labels"]

    assert labels["team"] == "data"
    for key, value in deployment["spec"]["selector"]["matchLabels"].items():
        assert labels[key] == value


def test_scheduler_placement_can_differ_from_the_workers(tmp_path):
    docs = _render(
        values={
            "nodeSelector": {"pool": "spot"},
            "scheduler": {"nodeSelector": {"pool": "stable"}},
        },
        tmp_path=tmp_path,
    )
    pods = _pods(docs)

    assert pods["scheduler"]["nodeSelector"] == {"pool": "stable"}
    assert pods["worker"]["nodeSelector"] == {"pool": "spot"}
    assert pods["janitor"]["nodeSelector"] == {"pool": "spot"}


def test_removing_a_worker_resource_setting_is_a_clear_error(tmp_path):
    values_file = tmp_path / "values.yaml"
    values_file.write_text(yaml.safe_dump({"worker": {"resources": {"limits": {"cpu": None}}}}))
    cmd = ["helm", "template", "demo", str(CHART), "-f", str(values_file)]
    for key, value in REQUIRED.items():
        cmd += ["--set-string", f"{key}={value}"]
    result = subprocess.run(cmd, capture_output=True, text=True)

    assert result.returncode != 0
    assert "worker.resources.limits.cpu is required" in result.stderr


def test_worker_service_account_has_no_api_token_and_scheduler_does():
    docs = _render()

    worker = _one(docs, "ServiceAccount", "demo-dagctl-worker")
    assert worker["automountServiceAccountToken"] is False
    assert "automountServiceAccountToken" not in _one(docs, "ServiceAccount", "demo-dagctl")


def test_scheduler_role_covers_exactly_the_api_calls_the_dispatcher_makes():
    """Every BatchV1/CoreV1 method the dispatcher calls must be granted, and
    none may need a subresource the Role lacks (jobs/status was one)."""
    import inspect

    from dagctl._k8s import jobs, logs

    source = inspect.getsource(jobs) + inspect.getsource(logs)
    needed = {
        "create_namespaced_job": ("jobs", "create"),
        "read_namespaced_job": ("jobs", "get"),
        "list_namespaced_job": ("jobs", "list"),
        "delete_namespaced_job": ("jobs", "delete"),
        "list_namespaced_pod": ("pods", "list"),
        "read_namespaced_pod_log": ("pods/log", "get"),
    }
    import re

    api_call = r"\.((?:create|read|list|delete|patch|replace)_namespaced_\w+)\("
    called = set(re.findall(api_call, source))
    assert called <= set(needed), f"unmapped Kubernetes API calls: {called - set(needed)}"

    role = _one(_render(), "Role")
    granted = {(r, v) for rule in role["rules"] for r in rule["resources"] for v in rule["verbs"]}
    for method in called:
        assert needed[method] in granted, method


def test_each_release_gets_its_own_scheduler_identity():
    assert _executor_config(_render()).scheduler_id == "demo-dagctl"


def test_reserved_cache_volume_name_is_refused(tmp_path):
    values_file = tmp_path / "values.yaml"
    values_file.write_text(yaml.safe_dump({"volumes": [{"name": "project-cache", "emptyDir": {}}]}))
    cmd = ["helm", "template", "demo", str(CHART), "-f", str(values_file)]
    for key, value in REQUIRED.items():
        cmd += ["--set-string", f"{key}={value}"]
    result = subprocess.run(cmd, capture_output=True, text=True)

    assert result.returncode != 0
    assert "project-cache is used by the chart" in result.stderr


def test_unparseable_liveness_timeout_is_rejected_by_dagctl_not_silently_zero(tmp_path):
    docs = _render(values={"scheduler": {"livenessTimeoutSeconds": "15m"}}, tmp_path=tmp_path)

    with pytest.raises(ConfigError, match="liveness_timeout_seconds"):
        _executor_config(docs)


def test_backoff_and_retention_settings_reach_the_scheduler_config(tmp_path):
    docs = _render(
        values={
            "scheduler": {
                "failureBackoffSeconds": 60,
                "failureBackoffMaxSeconds": 600,
                "historyRetentionDays": 7,
            }
        },
        tmp_path=tmp_path,
    )
    config = _executor_config(docs)

    assert config.failure_backoff_seconds == 60
    assert config.failure_backoff_max_seconds == 600
    assert config.history_retention_days == 7


def test_commands_run_inside_the_scheduler_pod_find_the_project_and_state():
    container = _one(_render(), "Deployment")["spec"]["template"]["spec"]["containers"][0]
    env = {e["name"]: e.get("value") for e in container["env"]}
    state_arg = next(a for a in container["args"] if a.startswith("--state-db="))

    assert env["DAGCTL_PROJECT_PATH"] == "/app/project"
    assert env["DAGCTL_STATE_DB"] == state_arg.split("=", 1)[1]


# ---------------------------------------------------------------------------
# The optional apply Job
# ---------------------------------------------------------------------------


def _apply_job(docs):
    jobs = [d for d in docs if d["kind"] == "Job"]
    assert len(jobs) == 1, [d["metadata"]["name"] for d in jobs]
    return jobs[0]


def _apply_job_name(tmp_path, values=None, sets=None) -> str:
    merged = {"apply": {"enabled": True}}
    for key, value in (values or {}).items():
        merged[key] = {**merged.get(key, {}), **value} if isinstance(value, dict) else value
    return _apply_job(_render(values=merged, sets=sets, tmp_path=tmp_path))["metadata"]["name"]


def test_apply_job_is_off_unless_asked_for():
    assert [d for d in _render() if d["kind"] == "Job"] == []


def test_apply_job_runs_the_apply_command_as_the_worker_with_the_shared_pod_settings(tmp_path):
    values = {**FULL_VALUES, "apply": {"enabled": True}, "project": {"path": str(tmp_path)}}
    docs = _render(values=values, tmp_path=tmp_path)
    job = _apply_job(docs)
    pod = job["spec"]["template"]["spec"]
    container = pod["containers"][0]

    assert container["command"] == ["dagctl", "apply"]
    params = apply_command.make_context("apply", list(container["args"])).params
    assert params["environment"] == "prod"
    assert params["project_path"] == str(tmp_path)
    assert params["skip_backfill"] is False and params["skip_tests"] is False

    assert pod["serviceAccountName"] == "demo-dagctl-worker"
    assert pod["restartPolicy"] == "Never"
    assert job["spec"]["backoffLimit"] == 0
    assert "ttlSecondsAfterFinished" not in job["spec"], (
        "a finished apply Job must stay, or the next sync would run it again"
    )
    assert container["image"] == "registry.example/project:abc123"
    assert container["envFrom"] == FULL_VALUES["envFrom"]
    for entry in FULL_VALUES["env"]:
        assert entry in container["env"]
    assert pod["nodeSelector"] == {"pool": "batch"}
    assert pod["initContainers"] == FULL_VALUES["initContainers"]
    assert f"{tmp_path}/.cache" in [m["mountPath"] for m in container["volumeMounts"]]


def test_apply_job_flags_follow_the_values(tmp_path):
    docs = _render(
        values={"apply": {"enabled": True, "skipBackfill": True, "skipTests": True}},
        sets={"project.path": str(tmp_path)},
        tmp_path=tmp_path,
    )
    args = _apply_job(docs)["spec"]["template"]["spec"]["containers"][0]["args"]
    params = apply_command.make_context("apply", list(args)).params

    assert params["skip_backfill"] is True and params["skip_tests"] is True


def test_apply_job_gets_a_new_name_only_when_something_about_it_changes(tmp_path):
    base = _apply_job_name(tmp_path)

    assert base.startswith("demo-dagctl-apply-") and len(base) == len("demo-dagctl-apply-") + 10
    assert _apply_job_name(tmp_path) == base
    assert _apply_job_name(tmp_path, values={"scheduler": {"pollIntervalSeconds": 5}}) == base
    assert _apply_job_name(tmp_path, values={"worker": {"maxConcurrentJobs": 9}}) == base

    assert _apply_job_name(tmp_path, sets={"image.tag": "def456"}) != base
    assert _apply_job_name(tmp_path, values={"apply": {"skipBackfill": True}}) != base
    assert _apply_job_name(tmp_path, values={"apply": {"activeDeadlineSeconds": 60}}) != base
    assert _apply_job_name(tmp_path, values={"env": [{"name": "A", "value": "b"}]}) != base


def test_apply_job_name_fits_for_the_longest_release_name():
    cmd = ["helm", "template", "r" * 53, str(CHART), "--set", "apply.enabled=true"]
    for key, value in REQUIRED.items():
        cmd += ["--set-string", f"{key}={value}"]
    out = subprocess.run(cmd, check=True, capture_output=True, text=True).stdout
    job = _apply_job([d for d in yaml.safe_load_all(out) if d])

    assert len(job["metadata"]["name"]) <= 63


def test_apply_job_limits_how_many_processes_read_the_project(tmp_path):
    def fork_workers(values):
        job = _apply_job(_render(values={"apply": {"enabled": True, **values}}, tmp_path=tmp_path))
        env = job["spec"]["template"]["spec"]["containers"][0]["env"]
        return [e["value"] for e in env if e["name"] == "MAX_FORK_WORKERS"]

    assert fork_workers({}) == ["1"]
    assert fork_workers({"loadProcesses": 4}) == ["4"]
