"""Retrieve pod logs for K8s-dispatched tasks."""

import logging

try:
    from kubernetes import client as k8s_client
    from kubernetes import config as k8s_config
    from kubernetes.client.exceptions import ApiException
except ImportError as _e:
    raise ImportError(
        "K8s log retrieval requires the kubernetes package. "
        "Install with: pip install 'dagctl[k8s]'"
    ) from _e

logger = logging.getLogger(__name__)


def _load_k8s_config() -> None:
    try:
        k8s_config.load_incluster_config()
    except k8s_config.ConfigException:
        k8s_config.load_kube_config()


def fetch_logs_for_job(job_name: str, namespace: str) -> str | None:
    """Fetch pod logs for a K8s Job by job_name. Returns log text or None."""
    _load_k8s_config()
    core_api = k8s_client.CoreV1Api()

    try:
        pods = core_api.list_namespaced_pod(
            namespace=namespace,
            label_selector=f"job-name={job_name}",
        )
    except ApiException:
        logger.warning("Failed to list pods for Job %s", job_name, exc_info=True)
        return None

    if not pods.items:
        return None

    pod_name = pods.items[0].metadata.name
    try:
        return core_api.read_namespaced_pod_log(
            name=pod_name, namespace=namespace
        )
    except ApiException as e:
        if e.status == 404:
            logger.warning("Pod %s logs unavailable — pod was deleted", pod_name)
        else:
            logger.warning("Failed to read logs for pod %s", pod_name, exc_info=True)
        return None
