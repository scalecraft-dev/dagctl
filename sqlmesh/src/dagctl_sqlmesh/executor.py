"""SQLMesh executor plugin for dagctl."""

import logging
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

from sqlmesh import Context
from sqlmesh.utils import sys_path

from dagctl.executor import EnvironmentNotReadyError
from dagctl.models import DAGInfo, IntervalTask, ModelInfo, TaskResult

from .console import StatsCapturingConsole
from .graph import TaskGraphBuilder
from .sqlmesh_compat import (
    environment_snapshots,
    get_environment_state,
    interval_is_recorded,
    is_execution_failure,
    reset_state_sync,
)

logger = logging.getLogger(__name__)

_context_creation_lock = threading.Lock()


class SQLMeshExecutor:
    def __init__(self) -> None:
        self._ctx: Context | None = None
        self._console: StatsCapturingConsole | None = None

    def _get_or_create_context(self, project_path: str) -> tuple[Context, StatsCapturingConsole]:
        with _context_creation_lock:
            if self._ctx is not None:
                reset_state_sync(self._ctx)
                self._console.clear_stats()
                return self._ctx, self._console

        max_attempts = 4
        delays = [0, 2, 4, 8]
        last_exc = None
        for attempt, delay in enumerate(delays, start=1):
            if delay:
                time.sleep(delay)
            try:
                with _context_creation_lock:
                    if self._ctx is not None:
                        reset_state_sync(self._ctx)
                        self._console.clear_stats()
                        return self._ctx, self._console
                    with sys_path(Path(project_path)):
                        console = StatsCapturingConsole()
                        # The project's models are deliberately not loaded.
                        # What to run, and in what order, comes from the
                        # environment's snapshots in state; only the project's
                        # configuration (connections, notifications) is needed
                        # here. Parsing every model costs seconds to minutes
                        # and hundreds of megabytes per process, in every
                        # worker Job, and would add nothing.
                        ctx = Context(paths=[project_path], load=False)
                        ctx.console = console
                    self._ctx = ctx
                    self._console = console
                    return ctx, console
            except Exception as exc:
                last_exc = exc
                if _is_ssl_transient(exc) and attempt < max_attempts:
                    logger.warning(
                        f"Transient SSL error (attempt {attempt}/{max_attempts}), "
                        f"retrying in {delays[attempt]}s: {exc}"
                    )
                else:
                    raise
        raise last_exc

    def check_intervals(
        self, project_path: str, environment: str
    ) -> list[IntervalTask]:
        ctx, _ = self._get_or_create_context(project_path)
        builder = TaskGraphBuilder(ctx, environment)
        return builder.check_intervals()

    def execute(
        self, task: IntervalTask, project_path: str, environment: str
    ) -> TaskResult:
        """Run one model interval and report whether it is now filled.

        "Succeeded" means the interval is recorded for the environment's
        current version of the model. It does not just mean SQLMesh returned
        without an error: SQLMesh also returns cleanly when it decides there is
        nothing to run, or when a plan replaces the environment part-way, and
        in neither case may the scheduler treat the interval as done.
        """
        ctx, console = self._get_or_create_context(project_path)
        console.clear_stats()

        start_time = time.monotonic()

        def elapsed_ms() -> int:
            return int((time.monotonic() - start_time) * 1000)

        def failed(message: str, *, superseded: bool = False) -> TaskResult:
            return TaskResult(
                task_id=task.task_id,
                status="failed",
                error_message=message,
                duration_ms=elapsed_ms(),
                superseded=superseded,
            )

        try:
            env_state = get_environment_state(ctx, environment)
            if not env_state or not env_state.finalized_ts:
                logger.warning(
                    f"Environment '{environment}' is being modified. "
                    f"Skipping {task.model_fqn}, will retry next cycle."
                )
                return failed(
                    f"Environment '{environment}' is being modified (not finalized)",
                    superseded=True,
                )

            end_dt = datetime.fromtimestamp(
                task.interval_end_ms / 1000, tz=timezone.utc
            )
            start_dt = datetime.fromtimestamp(
                task.interval_start_ms / 1000, tz=timezone.utc
            )

            run_kwargs = dict(
                environment=environment,
                select_models=[task.model_fqn],
                start=start_dt,
                end=end_dt,
                no_auto_upstream=True,
                skip_janitor=True,
                exit_on_env_update=1,
            )

            environment_changed = False
            try:
                result = ctx.run(**run_kwargs)
            except SystemExit:
                # exit_on_env_update: a plan changed the environment mid-run.
                environment_changed = True
            except UnboundLocalError as e:
                # Raised by some SQLMesh versions on the same condition.
                if "completion_status" not in str(e):
                    raise
                environment_changed = True
            else:
                if is_execution_failure(result):
                    error_msg = console.get_error(task.model_fqn)
                    if not error_msg:
                        error_msg = "Model execution failed — no error details captured"
                    return failed(error_msg)

            if interval_is_recorded(
                ctx,
                environment,
                task.model_fqn,
                task.interval_start_ms,
                task.interval_end_ms,
            ):
                rows_processed = None
                bytes_processed = None
                stats = console.get_stats(task.model_fqn)
                if stats:
                    rows_processed = stats.total_rows_processed
                    bytes_processed = stats.total_bytes_processed
                return TaskResult(
                    task_id=task.task_id,
                    status="succeeded",
                    duration_ms=elapsed_ms(),
                    rows_processed=rows_processed,
                    bytes_processed=bytes_processed,
                )

            if environment_changed:
                logger.warning(
                    f"Environment '{environment}' modified during {task.model_fqn}."
                )
                return failed(
                    f"Environment '{environment}' was modified during execution; "
                    f"the interval was not completed and will be planned again.",
                    superseded=True,
                )

            return failed(
                "SQLMesh had nothing to run for this interval, but the interval is "
                f"still missing in environment '{environment}'. The scheduler and "
                "SQLMesh disagree about whether it is due."
            )

        except UnboundLocalError:
            raise

        except Exception as e:
            logger.error(f"Execution failed for {task.model_fqn}: {e}")
            logger.error(traceback.format_exc())
            return failed(str(e))

    def apply(
        self,
        project_path: str,
        environment: str,
        *,
        skip_backfill: bool = False,
        skip_tests: bool = False,
    ) -> str:
        """Apply the project's plan to the environment, if there is anything to apply.

        Uses a context of its own with SQLMesh's normal console, so the plan
        and its progress appear in the output as they would from `sqlmesh plan`.
        """
        with sys_path(Path(project_path)):
            ctx = Context(paths=[project_path])
        try:
            plan = ctx.plan_builder(
                environment, skip_backfill=skip_backfill, skip_tests=skip_tests
            ).build()
            if not plan.has_changes:
                # Due intervals are not a change: filling them is the scheduler's job.
                return f"No changes: environment '{environment}' already matches the project."

            diff = plan.context_diff
            ctx.apply(plan)
            return (
                f"Applied to '{environment}': {len(diff.added)} added, "
                f"{len(diff.modified_snapshots)} modified, "
                f"{len(diff.removed_snapshots)} removed."
            )
        finally:
            ctx.close()

    def run_janitor(self, project_path: str) -> None:
        """Drop expired environments and snapshots (execute() always skips this)."""
        ctx, _ = self._get_or_create_context(project_path)
        if not ctx.run_janitor(ignore_ttl=False):
            raise RuntimeError("SQLMesh janitor did not complete")

    def get_dag(self, project_path: str, environment: str) -> DAGInfo:
        """The models of the environment and the edges between them, from state."""
        ctx, _ = self._get_or_create_context(project_path)
        snapshots = environment_snapshots(ctx, environment)
        if snapshots is None:
            raise EnvironmentNotReadyError(
                f"Environment '{environment}' does not exist in SQLMesh state."
            )

        models = []
        edges = []
        for name, snapshot in snapshots.items():
            if not snapshot.is_model:
                continue
            model = snapshot.model
            models.append(
                ModelInfo(
                    fqn=name,
                    model_type=model.kind.name,
                    description=model.description,
                    owner=model.owner,
                )
            )
            for parent in snapshot.parents:
                edges.append((str(parent.name), name))

        return DAGInfo(models=tuple(models), edges=tuple(edges))

    def close(self) -> None:
        if self._ctx:
            try:
                self._ctx.close()
            except Exception:
                pass
            self._ctx = None
            self._console = None


def _is_ssl_transient(exc: Exception) -> bool:
    msg = str(exc).lower()
    return "ssl" in msg and ("eof" in msg or "reset" in msg or "broken pipe" in msg)
