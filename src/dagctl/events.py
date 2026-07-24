from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, runtime_checkable


@dataclass(frozen=True)
class ControllerEventData:
    leader_status: bool | None = None
    lease_info: str | None = None
    error_message: str | None = None


@dataclass(frozen=True)
class RunEventData:
    total_tasks: int | None = None
    models: tuple[str, ...] | None = None
    phase: str | None = None
    status: str | None = None
    summary: dict[str, int] | None = None
    duration_ms: int | None = None


@dataclass(frozen=True)
class TaskEventData:
    model_fqn: str
    interval_start_ms: int
    interval_end_ms: int
    from_state: str | None = None
    to_state: str | None = None
    attempt_number: int | None = None
    max_retries: int | None = None
    will_retry: bool | None = None
    error_message: str | None = None
    duration_ms: int | None = None
    rows_processed: int | None = None
    bytes_processed: int | None = None


@dataclass(frozen=True)
class LogEventData:
    log_line: str
    stream: str
    sequence: int
    model_fqn: str | None = None


@dataclass(frozen=True)
class StaleEventData:
    task_id: str
    model_fqn: str
    last_heartbeat: datetime | None = None


EventData = (
    ControllerEventData
    | RunEventData
    | TaskEventData
    | LogEventData
    | StaleEventData
)


@dataclass(frozen=True)
class Event:
    event_type: str
    timestamp: datetime
    run_id: str | None = None
    plan_id: str | None = None
    task_id: str | None = None
    model_fqn: str | None = None
    data: EventData | None = None


@runtime_checkable
class EventHandler(Protocol):
    def on_event(self, event: Event) -> None: ...


class NullEventHandler:
    def on_event(self, event: Event) -> None:
        pass
