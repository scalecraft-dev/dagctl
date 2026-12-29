"""Dispatcher protocol, InProcessDispatcher, and batch_tasks utility."""

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable
from uuid import uuid4

from .config import ExecutorConfig
from .executor import Executor
from .models import IntervalTask, TaskResult


class DispatchRejectedError(Exception):
    """The execution backend refused this batch and retrying it cannot help.

    For example Kubernetes rejecting the Job as invalid or forbidden. The
    runner records the batch's tasks as failed, with this message, instead of
    resubmitting the same request indefinitely.
    """


@dataclass(frozen=True)
class DispatchStatus:
    dispatch_id: str
    is_complete: bool
    results: dict[str, TaskResult] = field(default_factory=dict)


@runtime_checkable
class Dispatcher(Protocol):
    def dispatch(
        self, tasks: list[IntervalTask], run_id: str, config: ExecutorConfig
    ) -> str:
        """Submit a batch of tasks for execution. Returns a dispatch_id."""
        ...

    def poll(self, dispatch_id: str) -> DispatchStatus:
        """Check dispatch status."""
        ...

    def cancel(self, dispatch_id: str) -> None:
        """Cancel a dispatched batch (best-effort)."""
        ...


class InProcessDispatcher:
    """Executes tasks synchronously in the current process.

    Used for testing the Dispatcher contract and as fallback when no
    K8s cluster is available.
    """

    def __init__(self, executor: Executor) -> None:
        self._executor = executor
        self._completed: dict[str, DispatchStatus] = {}

    def dispatch(
        self, tasks: list[IntervalTask], run_id: str, config: ExecutorConfig,
        **kwargs,
    ) -> str:
        dispatch_id = uuid4().hex
        results: dict[str, TaskResult] = {}

        for task in tasks:
            result = self._executor.execute(
                task, config.project_path, config.environment
            )
            results[task.task_id] = result

        self._completed[dispatch_id] = DispatchStatus(
            dispatch_id=dispatch_id,
            is_complete=True,
            results=results,
        )
        return dispatch_id

    def poll(self, dispatch_id: str) -> DispatchStatus:
        if dispatch_id in self._completed:
            return self._completed[dispatch_id]
        return DispatchStatus(dispatch_id=dispatch_id, is_complete=False)

    def cancel(self, dispatch_id: str) -> None:
        pass


def batch_tasks(
    tasks: list[IntervalTask],
    batch_size_limit: int = 24,
) -> list[list[IntervalTask]]:
    """Group tasks into batches for dispatch.

    Groups by model_fqn. Within each model, merges consecutive intervals
    (where task N's interval_end_ms == task N+1's interval_start_ms).
    Caps at batch_size_limit per batch.
    """
    if not tasks:
        return []

    by_model: dict[str, list[IntervalTask]] = defaultdict(list)
    for task in tasks:
        by_model[task.model_fqn].append(task)

    batches: list[list[IntervalTask]] = []

    for _model_fqn, model_tasks in by_model.items():
        sorted_tasks = sorted(model_tasks, key=lambda t: t.interval_start_ms)

        current_batch: list[IntervalTask] = [sorted_tasks[0]]

        for task in sorted_tasks[1:]:
            prev = current_batch[-1]
            if (
                task.interval_start_ms == prev.interval_end_ms
                and len(current_batch) < batch_size_limit
            ):
                current_batch.append(task)
            else:
                batches.append(current_batch)
                current_batch = [task]

        batches.append(current_batch)

    return batches
