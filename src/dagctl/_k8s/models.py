"""Data types for K8s Job dispatch."""

from dataclasses import dataclass, field

from ..models import IntervalTask


@dataclass(frozen=True)
class TaskBatch:
    batch_id: str
    model_fqn: str
    tasks: tuple[IntervalTask, ...]
    job_name: str


@dataclass(frozen=True)
class JobSpec:
    job_name: str
    namespace: str
    image: str
    service_account: str
    tasks_json: str
    project_path: str
    environment: str
    executor: str
    labels: dict[str, str] = field(default_factory=dict)
    annotations: dict[str, str] = field(default_factory=dict)
    cpu_request: str = "500m"
    memory_request: str = "1Gi"
    cpu_limit: str = "2"
    memory_limit: str = "4Gi"
    active_deadline_seconds: int = 14400
    ttl_seconds_after_finished: int = 86400
    backoff_limit: int = 0
    restart_policy: str = "Never"
