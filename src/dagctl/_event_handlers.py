"""Event handlers — render the Event schema from events.py to stdout.

Kept separate from the (dependency-light) event data model in events.py: these
are presentation, carrying mutable progress state and formatting logic.
"""

import json
from dataclasses import asdict
from datetime import datetime, timezone

from .events import Event, RunEventData, StaleEventData, TaskEventData


class JSONEventHandler:
    def on_event(self, event: Event) -> None:
        d = asdict(event)
        d["timestamp"] = event.timestamp.isoformat()
        if event.data and isinstance(event.data, StaleEventData) and event.data.last_heartbeat:
            d["data"]["last_heartbeat"] = event.data.last_heartbeat.isoformat()
        print(json.dumps(d, default=str), flush=True)


def _format_duration(ms: int) -> str:
    seconds = ms / 1000.0
    if seconds < 1:
        return f"{seconds:.1f}s"
    if seconds < 60:
        return f"{int(seconds)}s"
    if seconds < 3600:
        minutes = int(seconds // 60)
        secs = int(seconds % 60)
        return f"{minutes}m {secs}s"
    hours = int(seconds // 3600)
    minutes = int((seconds % 3600) // 60)
    return f"{hours}h {minutes}m"


def _format_interval_ts(epoch_ms: int) -> str:
    dt = datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M")


class ConsoleEventHandler:
    def __init__(self) -> None:
        self._total_tasks: int = 0
        self._completed_tasks: int = 0
        self._started_tasks: int = 0

    def on_event(self, event: Event) -> None:
        prefix = f"[{event.timestamp.strftime('%H:%M:%S')}]"
        data = event.data

        if event.event_type == "run.phase_changed":
            if not isinstance(data, RunEventData):
                return
            if data.phase == "checking":
                print(f"{prefix} Checking for missing intervals...")
            elif data.phase == "executing":
                print(f"{prefix} Executing...")
            elif data.phase == "waiting_for_environment":
                print(f"{prefix} Waiting: {data.status}")
            elif data.phase == "draining":
                jobs = (data.summary or {}).get("jobs_running", "?")
                print(f"{prefix} Waiting for {jobs} Job(s) from before the restart...")

        elif event.event_type == "run.started":
            if not isinstance(data, RunEventData):
                return
            total = data.total_tasks or 0
            model_count = len(data.models) if data.models else 0
            self._total_tasks = total
            self._completed_tasks = 0
            self._started_tasks = 0
            print(f"{prefix} Found {total} tasks across {model_count} models")

        elif event.event_type == "task.started":
            if not isinstance(data, TaskEventData):
                return
            self._started_tasks += 1
            start = _format_interval_ts(data.interval_start_ms)
            end = _format_interval_ts(data.interval_end_ms)
            progress = f"{self._started_tasks}/{self._total_tasks}"
            print(f"{prefix} Running: {event.model_fqn} [{start} - {end}) ({progress})")

        elif event.event_type == "task.completed":
            if not isinstance(data, TaskEventData):
                return
            self._completed_tasks += 1
            duration = _format_duration(data.duration_ms) if data.duration_ms is not None else "?s"
            if data.rows_processed is not None:
                rows = f"{data.rows_processed:,}"
                print(f"{prefix} Completed: {event.model_fqn} ({duration}, {rows} rows)")
            else:
                print(f"{prefix} Completed: {event.model_fqn} ({duration})")

        elif event.event_type == "task.retrying":
            if not isinstance(data, TaskEventData):
                return
            print(
                f"{prefix} Retrying: {event.model_fqn} — {data.error_message} "
                f"(attempt {data.attempt_number}/{data.max_retries})"
            )

        elif event.event_type == "task.failed":
            if not isinstance(data, TaskEventData):
                return
            self._completed_tasks += 1
            print(f"{prefix} Failed: {event.model_fqn} — {data.error_message}")

        elif event.event_type == "task.deferred":
            if isinstance(data, TaskEventData):
                print(f"{prefix} Backing off: {event.model_fqn} — {data.error_message}")

        elif event.event_type == "run.completed":
            if not isinstance(data, RunEventData):
                return
            summary = data.summary or {}
            succeeded = summary.get("succeeded", 0)
            failed = summary.get("failed", 0)
            duration = _format_duration(data.duration_ms) if data.duration_ms is not None else "?s"
            print(f"{prefix} Run complete: {succeeded} succeeded, {failed} failed ({duration})")

        elif event.event_type == "stale.recovered":
            print(f"{prefix} Recovered stale task: {event.model_fqn}")

        elif event.event_type == "stale.skipped":
            if isinstance(data, StaleEventData):
                print(f"{prefix} Stale task still running on K8s: {data.model_fqn}")

        elif event.event_type == "daemon.reconciled":
            if isinstance(data, RunEventData) and data.summary:
                running = data.summary.get("jobs_running", 0)
                processed = data.summary.get("jobs_completed_processed", 0)
                print(
                    f"{prefix} Reconciliation: {running} running Jobs resumed, "
                    f"{processed} completed Jobs processed"
                )
