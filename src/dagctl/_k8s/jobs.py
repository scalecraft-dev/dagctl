"""K8sDispatcher — dispatches task batches as K8s Jobs."""

import hashlib
import json
import logging
import re
from uuid import uuid4

try:
    from kubernetes import client as k8s_client
    from kubernetes import config as k8s_config
    from kubernetes.client.exceptions import ApiException
except ImportError as _e:
    raise ImportError(
        "K8s dispatch requires the kubernetes package. "
        "Install with: pip install 'dagctl[k8s]'"
    ) from _e

from .._result_parser import parse_results
from ..config import ExecutorConfig
from ..dispatcher import DispatchRejectedError, DispatchStatus
from ..models import IntervalTask, TaskResult

logger = logging.getLogger(__name__)

_LABEL_MAX_LENGTH = 63


def _load_k8s_config() -> None:
    try:
        k8s_config.load_incluster_config()
    except k8s_config.ConfigException:
        k8s_config.load_kube_config()


_LABEL_INVALID_CHARS = re.compile(r"[^A-Za-z0-9._-]+")
_LABEL_EDGE_CHARS = "._-"

# Job creation errors that are worth submitting again unchanged: a name
# collision, throttling, and server-side faults. Anything else in the 4xx range
# means Kubernetes will keep refusing this exact Job.
_RETRYABLE_CREATE_STATUSES = {408, 409, 429}


def _label_value(value: str) -> str:
    """Make an arbitrary string a valid Kubernetes label value.

    Label values allow only alphanumerics, '-', '_' and '.', at most 63
    characters, starting and ending with an alphanumeric. Model names are
    typically quoted ('"db"."schema"."model"'), so they never qualify as-is.
    The result is for selecting and reading, not for identity: the exact value
    is kept in an annotation.
    """
    cleaned = _LABEL_INVALID_CHARS.sub("_", value).strip(_LABEL_EDGE_CHARS)
    if len(cleaned) > _LABEL_MAX_LENGTH:
        cleaned = cleaned[-_LABEL_MAX_LENGTH:].strip(_LABEL_EDGE_CHARS)
    return cleaned


def _scheduler_label(config: ExecutorConfig) -> str:
    """Label value that marks a Job as belonging to this scheduler."""
    if config.scheduler_id:
        return _label_value(str(config.scheduler_id)) or "default"
    identity = f"{config.environment}\n{config.project_path}"
    return "auto-" + hashlib.sha256(identity.encode()).hexdigest()[:16]


def _api_error_message(exc: ApiException) -> str:
    """The API server's own explanation, which says which field or rule failed."""
    try:
        message = json.loads(exc.body or "").get("message")
    except (TypeError, ValueError, AttributeError):
        message = None
    return message or exc.reason or "no details returned"


class K8sDispatcher:
    def __init__(self, config: ExecutorConfig) -> None:
        _load_k8s_config()
        self._batch_api = k8s_client.BatchV1Api()
        self._core_api = k8s_client.CoreV1Api()
        self._namespace = config.k8s_namespace or "default"
        self._image = config.k8s_image or ""
        self._service_account = config.k8s_service_account or "default"
        self._config = config
        self._scheduler_label = _scheduler_label(config)
        self._dispatches: dict[str, tuple[str, list[str]]] = {}

    def dispatch(
        self, tasks: list[IntervalTask], run_id: str, config: ExecutorConfig,
        *, job_name: str | None = None,
    ) -> str:
        dispatch_id = uuid4().hex
        job_name = job_name or f"dagctl-{dispatch_id[:8]}"
        task_ids = [t.task_id for t in tasks]

        tasks_payload = [
            {
                "task_id": t.task_id,
                "model_fqn": t.model_fqn,
                "interval_start_ms": t.interval_start_ms,
                "interval_end_ms": t.interval_end_ms,
                # Lets the worker tell that the model has changed since this
                # work was planned, and refuse to run it.
                "version": t.version,
            }
            for t in tasks
        ]
        tasks_json = json.dumps(tasks_payload)

        model_fqn = tasks[0].model_fqn if tasks else ""

        labels = {
            "app.kubernetes.io/name": "dagctl-worker",
            "app.kubernetes.io/managed-by": "dagctl",
            "dagctl.io/scheduler": self._scheduler_label,
            "dagctl.io/run-id": _label_value(run_id),
            "dagctl.io/batch-id": _label_value(dispatch_id),
            "dagctl.io/model-fqn": _label_value(model_fqn),
        }
        annotations = {
            "dagctl.io/model-fqn": model_fqn,
            "dagctl.io/task-ids": ",".join(task_ids),
            "dagctl.io/environment": self._config.environment,
            "dagctl.io/project-path": self._config.project_path,
        }

        cfg = self._config
        # dagctl's own labels win: restart reconciliation finds Jobs by them.
        pod_labels = {**cfg.k8s_pod_labels, **labels}

        container = k8s_client.V1Container(
            name="worker",
            image=self._image,
            image_pull_policy=cfg.k8s_image_pull_policy,
            env_from=cfg.k8s_worker_env_from or None,
            volume_mounts=cfg.k8s_volume_mounts or None,
            security_context=cfg.k8s_container_security_context,
            env=[
                k8s_client.V1EnvVar(name="DAGCTL_TASKS", value=tasks_json),
                k8s_client.V1EnvVar(
                    name="DAGCTL_PROJECT_PATH", value=self._config.project_path
                ),
                k8s_client.V1EnvVar(
                    name="DAGCTL_ENVIRONMENT", value=self._config.environment
                ),
                k8s_client.V1EnvVar(
                    name="DAGCTL_EXECUTOR", value=self._config.executor
                ),
            ] + self._build_extra_env(),
            resources=k8s_client.V1ResourceRequirements(
                requests={
                    "cpu": self._config.k8s_cpu_request,
                    "memory": self._config.k8s_memory_request,
                },
                limits={
                    "cpu": self._config.k8s_cpu_limit,
                    "memory": self._config.k8s_memory_limit,
                },
            ),
        )

        job = k8s_client.V1Job(
            api_version="batch/v1",
            kind="Job",
            metadata=k8s_client.V1ObjectMeta(
                name=job_name,
                namespace=self._namespace,
                labels=labels,
                annotations=annotations,
            ),
            spec=k8s_client.V1JobSpec(
                backoff_limit=0,
                active_deadline_seconds=self._config.k8s_active_deadline_seconds,
                ttl_seconds_after_finished=self._config.k8s_ttl_seconds_after_finished,
                template=k8s_client.V1PodTemplateSpec(
                    metadata=k8s_client.V1ObjectMeta(
                        labels=pod_labels,
                        annotations=cfg.k8s_pod_annotations or None,
                    ),
                    spec=k8s_client.V1PodSpec(
                        service_account_name=self._service_account,
                        restart_policy="Never",
                        containers=[container],
                        init_containers=cfg.k8s_init_containers or None,
                        volumes=cfg.k8s_volumes or None,
                        node_selector=cfg.k8s_node_selector or None,
                        tolerations=cfg.k8s_tolerations or None,
                        affinity=cfg.k8s_affinity,
                        security_context=cfg.k8s_pod_security_context,
                        image_pull_secrets=[
                            {"name": name} for name in cfg.k8s_image_pull_secrets
                        ] or None,
                    ),
                ),
            ),
        )

        try:
            self._batch_api.create_namespaced_job(
                namespace=self._namespace, body=job
            )
        except ApiException as e:
            status = e.status or 0
            message = _api_error_message(e)
            # A quota refusal is a 403 that clears by itself as Jobs finish.
            over_quota = status == 403 and "exceeded quota" in message
            if (
                400 <= status < 500
                and status not in _RETRYABLE_CREATE_STATUSES
                and not over_quota
            ):
                raise DispatchRejectedError(
                    f"Kubernetes rejected Job '{job_name}' (HTTP {status}): "
                    f"{message}"
                ) from e
            raise
        self._dispatches[dispatch_id] = (job_name, task_ids)
        logger.info("Created K8s Job %s with %d tasks", job_name, len(tasks))
        return dispatch_id

    def poll(self, dispatch_id: str) -> DispatchStatus:
        if dispatch_id not in self._dispatches:
            return DispatchStatus(dispatch_id=dispatch_id, is_complete=False)

        job_name, task_ids = self._dispatches[dispatch_id]

        try:
            job = self._batch_api.read_namespaced_job(
                name=job_name, namespace=self._namespace
            )
        except ApiException as e:
            if e.status == 404:
                logger.warning("Job %s not found, marking dispatch failed", job_name)
                results = {
                    tid: TaskResult(
                        task_id=tid,
                        status="failed",
                        error_message="K8s Job not found — may have been deleted.",
                    )
                    for tid in task_ids
                }
                del self._dispatches[dispatch_id]
                return DispatchStatus(
                    dispatch_id=dispatch_id, is_complete=True, results=results
                )
            raise

        is_complete = False
        if job.status.completion_time is not None:
            is_complete = True
        elif job.status.conditions:
            for cond in job.status.conditions:
                if cond.type == "Failed" and cond.status == "True":
                    is_complete = True
                    break

        if not is_complete:
            return DispatchStatus(dispatch_id=dispatch_id, is_complete=False)

        results = self._collect_results(job_name, task_ids)
        del self._dispatches[dispatch_id]
        return DispatchStatus(
            dispatch_id=dispatch_id, is_complete=True, results=results
        )

    def cancel(self, dispatch_id: str) -> None:
        if dispatch_id not in self._dispatches:
            return
        job_name, _ = self._dispatches[dispatch_id]
        try:
            self._batch_api.delete_namespaced_job(
                name=job_name,
                namespace=self._namespace,
                propagation_policy="Background",
            )
        except ApiException:
            logger.warning("Failed to cancel Job %s", job_name, exc_info=True)
        del self._dispatches[dispatch_id]

    def check_job_alive(self, job_name: str) -> str:
        """Check single Job status. Returns 'running', 'completed', or 'not_found'."""
        try:
            job = self._batch_api.read_namespaced_job(
                name=job_name, namespace=self._namespace
            )
        except ApiException as e:
            if e.status == 404:
                return "not_found"
            raise
        if job.status.completion_time is not None:
            return "completed"
        if job.status.conditions:
            for cond in job.status.conditions:
                if cond.type == "Failed" and cond.status == "True":
                    return "completed"
        return "running"

    def reconcile(self) -> dict[str, tuple[str, list[str], bool]]:
        """Discover this scheduler's Jobs in the namespace.

        Returns {new_dispatch_id: (job_name, task_ids, is_complete)}.
        Also re-populates self._dispatches for each discovered Job so poll() works.

        Raises if the Jobs cannot be listed. "Could not look" must never be
        read as "nothing is running": the caller plans new work on the answer,
        and planning over live Jobs runs the same intervals twice.
        """
        jobs = self._batch_api.list_namespaced_job(
            namespace=self._namespace,
            label_selector=(
                "app.kubernetes.io/managed-by=dagctl,"
                f"dagctl.io/scheduler={self._scheduler_label}"
            ),
        )

        already_tracked = {jn for jn, _ in self._dispatches.values()}
        discovered: dict[str, tuple[str, list[str], bool]] = {}

        for job in jobs.items:
            job_name = job.metadata.name
            if job_name in already_tracked:
                continue

            annotations = job.metadata.annotations or {}
            task_ids_str = annotations.get("dagctl.io/task-ids", "")
            task_ids = [t.strip() for t in task_ids_str.split(",") if t.strip()]
            if not task_ids:
                logger.warning("K8s Job %s has no task-ids annotation, skipping", job_name)
                continue

            is_complete = job.status.completion_time is not None
            if not is_complete and job.status.conditions:
                for cond in job.status.conditions:
                    if cond.type == "Failed" and cond.status == "True":
                        is_complete = True
                        break

            new_dispatch_id = uuid4().hex
            self._dispatches[new_dispatch_id] = (job_name, task_ids)
            discovered[new_dispatch_id] = (job_name, task_ids, is_complete)

        return discovered

    def _build_extra_env(self) -> list:
        extra = []
        for entry in self._config.k8s_worker_env:
            if "name" in entry and "value" in entry:
                extra.append(
                    k8s_client.V1EnvVar(name=entry["name"], value=entry["value"])
                )
            elif "name" in entry and "valueFrom" in entry:
                vf = entry["valueFrom"]
                value_from = None
                if "secretKeyRef" in vf:
                    ref = vf["secretKeyRef"]
                    value_from = k8s_client.V1EnvVarSource(
                        secret_key_ref=k8s_client.V1SecretKeySelector(
                            name=ref["name"], key=ref["key"],
                        )
                    )
                elif "configMapKeyRef" in vf:
                    ref = vf["configMapKeyRef"]
                    value_from = k8s_client.V1EnvVarSource(
                        config_map_key_ref=k8s_client.V1ConfigMapKeySelector(
                            name=ref["name"], key=ref["key"],
                        )
                    )
                if value_from:
                    extra.append(
                        k8s_client.V1EnvVar(
                            name=entry["name"], value_from=value_from,
                        )
                    )
        return extra

    def _collect_results(
        self, job_name: str, task_ids: list[str]
    ) -> dict[str, TaskResult]:
        log_lines = self._fetch_pod_logs(job_name)
        results = parse_results(log_lines)

        failure_reason = self._extract_failure_reason(job_name)
        for tid in task_ids:
            if tid not in results:
                results[tid] = TaskResult(
                    task_id=tid,
                    status="failed",
                    error_message=failure_reason,
                )
        return results

    def _fetch_pod_logs(self, job_name: str) -> list[str]:
        try:
            pods = self._core_api.list_namespaced_pod(
                namespace=self._namespace,
                label_selector=f"job-name={job_name}",
            )
        except ApiException:
            logger.warning("Failed to list pods for Job %s", job_name, exc_info=True)
            return []

        if not pods.items:
            return []

        pod_name = pods.items[0].metadata.name
        try:
            log_text = self._core_api.read_namespaced_pod_log(
                name=pod_name, namespace=self._namespace
            )
        except ApiException as e:
            if e.status == 404:
                logger.warning("Pod %s logs unavailable — pod was deleted", pod_name)
            else:
                logger.warning("Failed to read logs for pod %s", pod_name, exc_info=True)
            return []

        return log_text.splitlines() if log_text else []

    def _extract_failure_reason(self, job_name: str) -> str:
        try:
            job = self._batch_api.read_namespaced_job(
                name=job_name, namespace=self._namespace
            )
        except ApiException:
            return (
                f"Task failed: no result received. "
                f"Run `dagctl logs` or `kubectl describe job {job_name}`."
            )

        if job.status.conditions:
            for cond in job.status.conditions:
                if (
                    cond.type == "Failed"
                    and cond.status == "True"
                    and cond.reason == "DeadlineExceeded"
                ):
                    deadline = self._config.k8s_active_deadline_seconds
                    return (
                        f"Task exceeded execution deadline ({deadline}s). "
                        f"Increase k8s.active_deadline_seconds in dagctl.yaml."
                    )

        try:
            pods = self._core_api.list_namespaced_pod(
                namespace=self._namespace,
                label_selector=f"job-name={job_name}",
            )
        except ApiException:
            return (
                f"Task failed: no result received. "
                f"Run `dagctl logs` or `kubectl describe job {job_name}`."
            )

        if not pods.items:
            return "Pod logs unavailable — pod was deleted before logs could be retrieved."

        pod = pods.items[0]

        if pod.status.reason == "Evicted":
            return (
                "Task evicted due to node resource pressure. "
                "This is transient — dagctl will retry."
            )

        # An init container that fails (a git-sync that cannot clone, say) means
        # the worker never started, so there is no result and no worker log.
        for ics in pod.status.init_container_statuses or []:
            state = ics.state
            terminated = state.terminated if state else None
            if terminated and terminated.exit_code not in (0, None):
                detail = terminated.reason or "Error"
                if terminated.message:
                    detail = f"{detail}: {terminated.message}"
                return (
                    f"Task did not start: init container '{ics.name}' failed "
                    f"(exit code {terminated.exit_code}, {detail}). "
                    f"See `kubectl logs {pod.metadata.name} -c {ics.name}`."
                )
            waiting = state.waiting if state else None
            if waiting and waiting.reason in (
                "ImagePullBackOff", "ErrImagePull", "CrashLoopBackOff",
                "CreateContainerConfigError", "CreateContainerError",
            ):
                return (
                    f"Task did not start: init container '{ics.name}' is stuck "
                    f"({waiting.reason}). See `kubectl describe pod {pod.metadata.name}`."
                )

        if pod.status.container_statuses:
            for cs in pod.status.container_statuses:
                terminated = cs.state.terminated if cs.state else None
                if terminated and terminated.reason == "OOMKilled":
                    return (
                        "Task killed: container exceeded memory limit (OOMKilled). "
                        "Increase k8s.memory_limit in dagctl.yaml."
                    )

                waiting = cs.state.waiting if cs.state else None
                if waiting and waiting.reason in ("ImagePullBackOff", "ErrImagePull"):
                    return (
                        f"Task failed to start: cannot pull image '{self._image}'. "
                        f"Verify k8s.image in dagctl.yaml."
                    )

                last_terminated = cs.last_state.terminated if cs.last_state else None
                if last_terminated and last_terminated.reason == "OOMKilled":
                    return (
                        "Task killed: container exceeded memory limit (OOMKilled). "
                        "Increase k8s.memory_limit in dagctl.yaml."
                    )

        return (
            f"Task failed: no result received. "
            f"Run `dagctl logs` or `kubectl describe job {job_name}`."
        )
