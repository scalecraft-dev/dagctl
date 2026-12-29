"""Worker entrypoint for K8s Job pods."""

import json
import logging
import signal
import sys

from .executor import Executor
from .models import IntervalTask, TaskResult, TaskState

logger = logging.getLogger(__name__)

_RESULT_PREFIX = "DAGCTL_RESULT:"


def run_worker(
    executor: Executor,
    project_path: str = ".",
    environment: str = "",
    tasks_json: str | None = None,
) -> int:
    """Execute tasks from DAGCTL_TASKS env var (or tasks_json), emit DAGCTL_RESULT: lines.

    Returns exit code: 0 on success, 1 on any failure.
    """
    if tasks_json is None:
        import os
        tasks_json = os.environ.get("DAGCTL_TASKS")

    if tasks_json is None:
        print(
            "Error: DAGCTL_TASKS environment variable is not set.\n"
            "Set it to a JSON array of task descriptors.",
            file=sys.stderr,
        )
        return 1

    try:
        task_dicts = json.loads(tasks_json)
    except json.JSONDecodeError as e:
        print(
            f"Error: DAGCTL_TASKS contains invalid JSON: {tasks_json[:200]}\n"
            f"Parse error: {e}",
            file=sys.stderr,
        )
        return 1

    if not isinstance(task_dicts, list):
        print(
            "Error: DAGCTL_TASKS must be a JSON array of task descriptors.",
            file=sys.stderr,
        )
        return 1

    if not task_dicts:
        return 0

    try:
        sys.stdout.reconfigure(line_buffering=True)
    except (AttributeError, OSError):
        pass

    shutdown_requested = False

    def handle_sigterm(signum, frame):
        nonlocal shutdown_requested
        shutdown_requested = True
        sys.stdout.flush()

    signal.signal(signal.SIGTERM, handle_sigterm)

    tasks: list[IntervalTask] = []
    for d in task_dicts:
        tasks.append(
            IntervalTask(
                task_id=d["task_id"],
                run_id=d.get("run_id", ""),
                model_fqn=d["model_fqn"],
                interval_start_ms=d["interval_start_ms"],
                interval_end_ms=d["interval_end_ms"],
                state=TaskState.RUNNING,
                dependencies=frozenset(),
                version=d.get("version", ""),
            )
        )

    any_failed = False
    overtaken: TaskResult | None = None

    for task in tasks:
        if shutdown_requested:
            logger.info("SIGTERM received, stopping after current task")
            break

        if overtaken is not None:
            # The batch is one model, planned against an environment that has
            # since changed. The rest of it is just as out of date: report it
            # the same way instead of running it.
            result = TaskResult(
                task_id=task.task_id,
                status="failed",
                error_message=overtaken.error_message,
                superseded=True,
            )
        else:
            try:
                result = executor.execute(task, project_path, environment)
            except Exception as e:
                result = TaskResult(
                    task_id=task.task_id,
                    status="failed",
                    error_message=str(e),
                )
            if result.superseded:
                overtaken = result

        if result.status != "succeeded":
            any_failed = True

        result_dict = {
            "task_id": result.task_id,
            "status": result.status,
            "error_message": result.error_message,
            "duration_ms": result.duration_ms,
            "rows_processed": result.rows_processed,
            "bytes_processed": result.bytes_processed,
            "superseded": result.superseded,
        }
        print(f"{_RESULT_PREFIX}{json.dumps(result_dict)}")
        sys.stdout.flush()

    return 1 if any_failed else 0
