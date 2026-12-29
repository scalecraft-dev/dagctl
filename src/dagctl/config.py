from dataclasses import dataclass, field
from pathlib import Path

from ._event_handlers import JSONEventHandler
from .events import EventHandler


@dataclass
class ExecutorConfig:
    # Phase 1 fields (unchanged)
    project_path: str = "."
    environment: str = ""
    executor: str = "sqlmesh"
    poll_interval_seconds: int = 60
    max_retries: int = 3
    # Daemon only. After a task has used up its retries in one run, wait this
    # long before planning the same work again, doubling after each further
    # failed run up to the maximum. 0 disables the wait.
    failure_backoff_seconds: int = 300
    failure_backoff_max_seconds: int = 3600
    # Task history older than this is deleted from the state database.
    history_retention_days: int = 30
    event_handler: EventHandler = field(default_factory=JSONEventHandler)
    db_path: Path | None = None

    # Identifies this scheduler's Jobs among others in the same namespace, so
    # that after a restart it waits for its own surviving Jobs and nobody
    # else's. Defaults to a value derived from the environment and project path.
    scheduler_id: str | None = None

    # Phase 2 fields
    dispatch_mode: str = "in-process"
    max_concurrent_jobs: int = 4
    batch_size_limit: int = 24
    heartbeat_interval_seconds: int = 30

    # K8s fields (required when dispatch_mode == "k8s")
    k8s_namespace: str | None = None
    k8s_image: str | None = None
    k8s_service_account: str | None = None
    k8s_cpu_request: str = "500m"
    k8s_memory_request: str = "1Gi"
    k8s_cpu_limit: str = "2"
    k8s_memory_limit: str = "4Gi"
    k8s_active_deadline_seconds: int = 14400
    k8s_ttl_seconds_after_finished: int = 86400
    k8s_worker_env: list[dict] = field(default_factory=list)

    # Worker pod template. These are passed to the Job's pod spec as written,
    # in Kubernetes' own (camelCase) schema.
    k8s_worker_env_from: list[dict] = field(default_factory=list)
    k8s_pod_labels: dict[str, str] = field(default_factory=dict)
    k8s_pod_annotations: dict[str, str] = field(default_factory=dict)
    k8s_node_selector: dict[str, str] = field(default_factory=dict)
    k8s_tolerations: list[dict] = field(default_factory=list)
    k8s_affinity: dict | None = None
    k8s_volumes: list[dict] = field(default_factory=list)
    k8s_volume_mounts: list[dict] = field(default_factory=list)
    k8s_init_containers: list[dict] = field(default_factory=list)
    k8s_image_pull_secrets: list[str] = field(default_factory=list)
    k8s_image_pull_policy: str | None = None
    k8s_pod_security_context: dict | None = None
    k8s_container_security_context: dict | None = None

    # Phase 3 fields — leader election
    leader_election_enabled: bool = False
    leader_lease_name: str = "dagctl-daemon-leader"
    leader_lease_duration_seconds: int = 30
    leader_lease_renew_seconds: int = 20
    leader_retry_period_seconds: int = 5

    # Phase 3 fields — health
    health_port: int = 8080
    # /healthz reports failure after this long without progress from the main
    # loop. Must exceed the time to load the project and check its intervals.
    health_liveness_timeout_seconds: int = 900


class ConfigError(Exception):
    """Raised when run configuration is invalid (e.g. incomplete k8s dispatch)."""


def build_config(
    *,
    project_path: str,
    environment: str,
    db_path: Path,
    event_handler: EventHandler,
    cli_flags: dict,
) -> "ExecutorConfig":
    """Merge dagctl.yaml with CLI flag overrides into a validated ExecutorConfig."""
    from ._config_file import apply_config_to_kwargs, load_config

    merged = apply_config_to_kwargs(load_config(project_path), cli_flags)
    config = ExecutorConfig(
        project_path=project_path,
        environment=environment,
        db_path=db_path,
        event_handler=event_handler,
        **merged,
    )
    validate_dispatch(config)
    return config


def validate_dispatch(config: "ExecutorConfig") -> None:
    """Validate that k8s dispatch has its required settings. Raises ConfigError.

    Kept as an explicit call (not __post_init__) so partial configs can still be
    constructed directly — e.g. in tests — and validated only when a run starts.
    """
    for name, minimum in (
        ("failure_backoff_seconds", 0),
        ("failure_backoff_max_seconds", 0),
        ("history_retention_days", 1),
    ):
        value = getattr(config, name)
        if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
            raise ConfigError(
                f"execution.{name} must be a whole number of at least {minimum} "
                f"(got {value!r})."
            )
    timeout = config.health_liveness_timeout_seconds
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
        raise ConfigError(
            "health.liveness_timeout_seconds must be a positive number of seconds "
            f"(got {timeout!r})."
        )
    if config.dispatch_mode != "k8s":
        return
    missing = [
        name
        for name, value in (
            ("namespace", config.k8s_namespace),
            ("image", config.k8s_image),
            ("service_account", config.k8s_service_account),
        )
        if not value
    ]
    if not missing:
        return
    raise ConfigError(
        f"K8s dispatch requires {', '.join(missing)}.\n\n"
        "Set them under `k8s:` in dagctl.yaml:\n"
        "  k8s:\n"
        "    namespace: dagctl-workers\n"
        "    image: my-registry/dagctl-worker:latest\n"
        "    service_account: dagctl-worker"
    )
