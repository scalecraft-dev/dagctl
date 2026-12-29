"""Parse DAGCTL_RESULT: prefixed JSON lines from pod log output."""

import json
import logging

from .models import TaskResult

logger = logging.getLogger(__name__)

_PREFIX = "DAGCTL_RESULT:"
_MAX_ERROR_LENGTH = 4096


def parse_results(log_lines: list[str]) -> dict[str, TaskResult]:
    """Parse DAGCTL_RESULT: lines from pod log output.

    Returns dict mapping task_id -> TaskResult.
    Lines without the prefix are silently ignored (they're executor console output).
    Duplicate task_ids: last one wins.
    """
    results: dict[str, TaskResult] = {}

    for line in log_lines:
        stripped = line.rstrip("\n\r")
        if not stripped.startswith(_PREFIX):
            continue

        payload = stripped[len(_PREFIX):]
        try:
            data = json.loads(payload)
        except json.JSONDecodeError:
            logger.warning("Skipping truncated DAGCTL_RESULT line: %s", stripped[:200])
            continue

        task_id = data.get("task_id")
        if not task_id:
            logger.warning("DAGCTL_RESULT line missing task_id: %s", stripped[:200])
            continue

        error_message: str | None = data.get("error_message")
        if error_message and len(error_message) > _MAX_ERROR_LENGTH:
            error_message = error_message[:_MAX_ERROR_LENGTH]

        results[task_id] = TaskResult(
            task_id=task_id,
            status=data.get("status", "failed"),
            error_message=error_message,
            duration_ms=data.get("duration_ms"),
            rows_processed=data.get("rows_processed"),
            bytes_processed=data.get("bytes_processed"),
            superseded=bool(data.get("superseded", False)),
        )

    return results
