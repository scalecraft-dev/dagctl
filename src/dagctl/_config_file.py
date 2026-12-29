"""Load project-level dagctl.yaml configuration."""

import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


def load_config(project_path: str) -> dict[str, Any]:
    """Load dagctl.yaml from project root. Returns empty dict if not found."""
    config_path = Path(project_path) / "dagctl.yaml"
    if not config_path.exists():
        return {}

    try:
        import yaml
    except ImportError:
        logger.warning(
            "dagctl.yaml found but pyyaml is not installed. "
            "Install with: pip install 'dagctl[k8s]'"
        )
        return {}

    with open(config_path) as f:
        raw = yaml.safe_load(f)

    if not isinstance(raw, dict):
        return {}

    return raw


def default_k8s_namespace(project_path: str) -> str:
    """Read the K8s namespace from dagctl.yaml, defaulting to 'default'."""
    k8s_section = load_config(project_path).get("k8s", {})
    if isinstance(k8s_section, dict):
        return k8s_section.get("namespace", "default")
    return "default"


def apply_config_to_kwargs(
    raw: dict[str, Any], cli_overrides: dict[str, Any]
) -> dict[str, Any]:
    """Merge dagctl.yaml config into ExecutorConfig kwargs.

    CLI flags take precedence over dagctl.yaml values.
    Returns kwargs dict suitable for ExecutorConfig(**kwargs).
    """
    result: dict[str, Any] = {}

    top_level_map = {
        "dispatch": "dispatch_mode",
        "scheduler_id": "scheduler_id",
    }
    for yaml_key, config_key in top_level_map.items():
        if yaml_key in raw:
            result[config_key] = raw[yaml_key]

    k8s_section = raw.get("k8s", {})
    if isinstance(k8s_section, dict):
        k8s_map = {
            "namespace": "k8s_namespace",
            "image": "k8s_image",
            "service_account": "k8s_service_account",
            "cpu_request": "k8s_cpu_request",
            "memory_request": "k8s_memory_request",
            "cpu_limit": "k8s_cpu_limit",
            "memory_limit": "k8s_memory_limit",
            "active_deadline_seconds": "k8s_active_deadline_seconds",
            "ttl_seconds_after_finished": "k8s_ttl_seconds_after_finished",
            "max_concurrent_jobs": "max_concurrent_jobs",
            "batch_size_limit": "batch_size_limit",
        }
        for yaml_key, config_key in k8s_map.items():
            if yaml_key in k8s_section:
                result[config_key] = k8s_section[yaml_key]

    execution_section = raw.get("execution", {})
    if isinstance(execution_section, dict):
        execution_map = {
            "max_retries": "max_retries",
            "poll_interval": "poll_interval_seconds",
            "poll_interval_seconds": "poll_interval_seconds",
            "heartbeat_interval": "heartbeat_interval_seconds",
            "heartbeat_interval_seconds": "heartbeat_interval_seconds",
        }
        for yaml_key, config_key in execution_map.items():
            if yaml_key in execution_section:
                result[config_key] = execution_section[yaml_key]

    leader_section = raw.get("leader_election", {})
    if isinstance(leader_section, dict):
        leader_map = {
            "enabled": "leader_election_enabled",
            "lease_name": "leader_lease_name",
            "lease_duration": "leader_lease_duration_seconds",
            "renew_deadline": "leader_lease_renew_seconds",
            "retry_period": "leader_retry_period_seconds",
        }
        for yaml_key, config_key in leader_map.items():
            if yaml_key in leader_section:
                result[config_key] = leader_section[yaml_key]

    health_section = raw.get("health", {})
    if isinstance(health_section, dict):
        if "port" in health_section:
            result["health_port"] = health_section["port"]
        if "liveness_timeout_seconds" in health_section:
            result["health_liveness_timeout_seconds"] = health_section[
                "liveness_timeout_seconds"
            ]

    k8s_for_env = raw.get("k8s", {})
    if isinstance(k8s_for_env, dict) and "worker_env" in k8s_for_env:
        worker_env = k8s_for_env["worker_env"]
        if isinstance(worker_env, list):
            result["k8s_worker_env"] = worker_env

    _warn_unknown_keys(raw)

    for key, value in cli_overrides.items():
        if value is not None:
            result[key] = value

    return result


_KNOWN_TOP_LEVEL_KEYS = {
    "dispatch", "environment", "project_path", "executor", "scheduler_id",
    "k8s", "execution", "leader_election", "health",
}

_KNOWN_K8S_KEYS = {
    "namespace", "image", "service_account",
    "cpu_request", "memory_request", "cpu_limit", "memory_limit",
    "active_deadline_seconds", "ttl_seconds_after_finished",
    "max_concurrent_jobs", "batch_size_limit", "worker_env",
}

_KNOWN_EXECUTION_KEYS = {
    "max_retries", "poll_interval_seconds", "poll_interval",
    "heartbeat_interval_seconds", "heartbeat_interval",
}

_KNOWN_LEADER_KEYS = {
    "enabled", "lease_name", "lease_duration", "renew_deadline", "retry_period",
}

_KNOWN_HEALTH_KEYS = {"port", "liveness_timeout_seconds"}


def _warn_unknown_keys(raw: dict[str, Any]) -> None:
    """Log warnings for unrecognized dagctl.yaml keys."""
    for key in raw:
        if key not in _KNOWN_TOP_LEVEL_KEYS:
            logger.warning("dagctl.yaml: unrecognized top-level key '%s'", key)

    section_checks = {
        "k8s": _KNOWN_K8S_KEYS,
        "execution": _KNOWN_EXECUTION_KEYS,
        "leader_election": _KNOWN_LEADER_KEYS,
        "health": _KNOWN_HEALTH_KEYS,
    }
    for section_name, known_keys in section_checks.items():
        section = raw.get(section_name, {})
        if isinstance(section, dict):
            for key in section:
                if key not in known_keys:
                    logger.warning(
                        "dagctl.yaml: unrecognized key '%s' in '%s' section",
                        key, section_name,
                    )
