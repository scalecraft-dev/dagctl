import enum
import hashlib
from dataclasses import dataclass
from typing import Literal


class TaskState(str, enum.Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


@dataclass(frozen=True)
class Interval:
    start_ms: int
    end_ms: int


@dataclass(frozen=True)
class IntervalTask:
    task_id: str
    run_id: str
    model_fqn: str
    interval_start_ms: int
    interval_end_ms: int
    state: TaskState
    dependencies: frozenset[str]
    attempt: int = 0
    max_retries: int = 3
    job_name: str | None = None
    started_at: str | None = None
    completed_at: str | None = None
    heartbeat_at: str | None = None
    error_message: str | None = None
    # Opaque identifier of the model definition this task runs (for SQLMesh,
    # the snapshot identifier). A changed model gets a new one, so its failure
    # history does not carry over to the fixed version.
    version: str = ""


@dataclass(frozen=True)
class TaskResult:
    task_id: str
    status: Literal["succeeded", "failed"]
    error_message: str | None = None
    duration_ms: int | None = None
    rows_processed: int | None = None
    bytes_processed: int | None = None
    # Failed only because the environment changed underneath the task (a plan
    # was applied). It says nothing about the task itself: it is not retried
    # within the run, whose plan is now out of date, and it does not count
    # towards failure backoff.
    superseded: bool = False


@dataclass(frozen=True)
class ModelInfo:
    fqn: str
    model_type: str
    description: str | None = None
    owner: str | None = None
    tags: tuple[str, ...] | None = None
    columns: tuple[str, ...] | None = None


@dataclass(frozen=True)
class DAGInfo:
    models: tuple[ModelInfo, ...]
    edges: tuple[tuple[str, str], ...]


def make_task_id(
    model_fqn: str, interval_start_ms: int, interval_end_ms: int, run_id: str = ""
) -> str:
    key = f"{model_fqn}:{interval_start_ms}:{interval_end_ms}:{run_id}"
    return hashlib.sha256(key.encode()).hexdigest()[:16]


@dataclass(frozen=True)
class RunResult:
    run_id: str
    status: Literal[
        "idle", "completed", "failed", "deadlocked", "interrupted", "waiting", "superseded"
    ]
    summary: dict[str, int]
    duration_ms: int
