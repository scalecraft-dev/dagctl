"""SQLMesh executor plugin for dagctl."""

import logging
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

from dagctl.executor import EnvironmentNotReadyError
from dagctl.models import DAGInfo, IntervalTask, ModelInfo, TaskResult
from sqlmesh import Context
from sqlmesh.utils import sys_path

from .console import StatsCapturingConsole
from .graph import TaskGraphBuilder
from .sqlmesh_compat import (
    allows_partial_intervals,
    environment_member,
    environment_snapshots,
    get_environment,
    interval_is_recorded,
    interval_unit_ms,
    is_execution_failure,
    model_start_ms,
    reset_state_sync,
    snapshot_version,
)
from .state_view import EnvironmentSnapshots, scoped_to_task, upstream_closure

logger = logging.getLogger(__name__)

_context_creation_lock = threading.Lock()


def _utc(epoch_ms: int) -> datetime:
    return datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc)


class SQLMeshExecutor:
    def __init__(self) -> None:
        self._ctx: Context | None = None
        self._console: StatsCapturingConsole | None = None
        self._snapshots = EnvironmentSnapshots()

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
        builder = TaskGraphBuilder(ctx, environment, snapshot_cache=self._snapshots)
        return builder.check_intervals()

    def execute(
        self, task: IntervalTask, project_path: str, environment: str
    ) -> TaskResult:
        """Run one piece of planned work and report whether it is now done.

        "Succeeded" means the task's time range is recorded for the version
        of the model the task was planned for. It does not just mean SQLMesh
        returned without an error: SQLMesh also returns cleanly when it
        decides there is nothing to run.

        "Superseded" means the environment no longer holds what the task was
        planned against: the model changed or was removed, or a plan is
        changing the environment right now. The work is not attempted (or its
        outcome is not trusted), and the scheduler plans again.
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

        def overtaken(env) -> str | None:
            """Why the task no longer matches the environment, or None if it does."""
            if env is None or not env.finalized_ts:
                return f"Environment '{environment}' is being modified (not finalized)"
            member = environment_member(env, task.model_fqn)
            if member is None:
                return f"{task.model_fqn} is no longer part of environment '{environment}'"
            if task.version and snapshot_version(member) != task.version:
                return (
                    f"{task.model_fqn} has changed in environment '{environment}' "
                    f"since this work was planned"
                )
            return None

        try:
            env = get_environment(ctx, environment)
            reason = overtaken(env)
            if reason:
                logger.warning(f"{reason}. Not running; the scheduler will plan again.")
                return failed(reason, superseded=True)
            plan_id = env.plan_id

            run_kwargs = dict(
                environment=environment,
                select_models=[task.model_fqn],
                start=_utc(task.interval_start_ms),
                end=_utc(self._run_end_ms(ctx, env, task)),
                no_auto_upstream=True,
                skip_janitor=True,
                exit_on_env_update=1,
            )

            interrupted = False
            try:
                # SQLMesh would otherwise read and parse every snapshot of the
                # environment to run this one model.
                with scoped_to_task(ctx, env, task.model_fqn):
                    result = ctx.run(**run_kwargs)
            except SystemExit as exit_request:
                # exit_on_env_update makes SQLMesh exit when a plan changes the
                # environment mid-run. Anything else that exits is the model's
                # own doing and is judged below like any other outcome.
                interrupted = True
                exit_code = exit_request.code
                run_failed = False
            except UnboundLocalError as e:
                # Raised by some SQLMesh versions on the same condition.
                if "completion_status" not in str(e):
                    raise
                interrupted = True
                exit_code = None
                run_failed = False
            else:
                run_failed = is_execution_failure(result)

            # Whatever happened, first see whether the environment still holds
            # what this task was planned for. If not, its outcome (a failure
            # included) says nothing about the task.
            reset_state_sync(ctx)
            env_after = get_environment(ctx, environment)
            reason = overtaken(env_after)
            if reason:
                return failed(reason, superseded=True)

            if run_failed:
                error_msg = console.get_error(task.model_fqn)
                if not error_msg:
                    error_msg = "Model execution failed — no error details captured"
                return failed(error_msg)

            if interval_is_recorded(
                ctx, env_after, task.model_fqn, task.interval_start_ms, task.interval_end_ms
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

            if interrupted and env_after.plan_id != plan_id:
                logger.warning(
                    f"Environment '{environment}' modified during {task.model_fqn}."
                )
                return failed(
                    f"Environment '{environment}' was modified during execution; "
                    f"the work was not completed and will be planned again.",
                    superseded=True,
                )
            if interrupted:
                return failed(
                    f"The run of {task.model_fqn} exited early (exit code {exit_code}) "
                    "without completing its work."
                )

            return failed(
                "SQLMesh had nothing to run for this work, but it is still missing "
                f"in environment '{environment}'. The scheduler and SQLMesh disagree "
                "about whether it is due."
            )

        except UnboundLocalError:
            raise

        except Exception as e:
            logger.error(f"Execution failed for {task.model_fqn}: {e}")
            logger.error(traceback.format_exc())
            try:
                reset_state_sync(ctx)
                reason = overtaken(get_environment(ctx, environment))
            except Exception:
                reason = None
            if reason:
                return failed(reason, superseded=True)
            return failed(str(e))

    def _run_end_ms(self, ctx: Context, env, task: IntervalTask) -> int:
        """The end to give SQLMesh for a task.

        Normally the task's own end. The exception is a first interval that
        begins before the model's start (its own, or the one it inherits from
        what it reads) and stands alone: SQLMesh only runs it when asked for
        at least one full interval's worth of time from the start, so the end
        is moved that far out (which still selects only that interval).
        """
        closure = upstream_closure(env, task.model_fqn)
        loaded = ctx.state_sync.get_snapshots(
            [info for info in env.snapshots if str(info.name) in closure]
        )
        snapshot = next(
            (s for s in loaded.values() if str(s.name) == task.model_fqn), None
        )
        if snapshot is None or allows_partial_intervals(snapshot):
            return task.interval_end_ms
        start_ms = model_start_ms(snapshot, loaded, relative_to_ms=task.interval_end_ms)
        if start_ms <= task.interval_start_ms:
            return task.interval_end_ms
        return max(task.interval_end_ms, start_ms + interval_unit_ms(snapshot))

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
            if not ctx.models:
                # An empty project is far more likely a wrong path or an empty
                # volume than a wish to drop everything.
                raise RuntimeError(
                    f"The project at '{project_path}' contains no models. Applying it "
                    f"would remove every model from '{environment}'; refusing."
                )

            plan = ctx.plan_builder(
                environment, skip_backfill=skip_backfill, skip_tests=skip_tests
            ).build()
            if not plan.has_changes:
                # Due intervals are not a change: filling them is the scheduler's job.
                return f"No changes: environment '{environment}' already matches the project."

            diff = plan.context_diff
            added = {str(s.name) for s in diff.added}
            modified = {str(name) for name in diff.modified_snapshots}
            removed = len(diff.removed_snapshots)
            # Only models have data to fill; a standalone audit does not.
            fillable = {
                str(snapshot.name)
                for snapshot in diff.snapshots.values()
                if snapshot.is_model and str(snapshot.name) in (added | modified)
            }

            if not skip_backfill:
                # Left to itself the plan would also fill whatever else happens
                # to be due, which is the scheduler's work and may be running
                # in its Jobs right now. Fill only what this change adds or
                # modifies (SQLMesh includes what those read from); a change
                # with no model in it (removals, audits) has nothing to fill.
                plan = ctx.plan_builder(
                    environment,
                    skip_tests=True,  # they ran for the first build
                    **(
                        {"backfill_models": sorted(fillable)}
                        if fillable
                        else {"skip_backfill": True}
                    ),
                ).build()

            ctx.apply(plan)
            return (
                f"Applied to '{environment}': {len(added)} added, "
                f"{len(modified)} modified, {removed} removed."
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
        env = get_environment(ctx, environment)
        if env is None:
            raise EnvironmentNotReadyError(
                f"Environment '{environment}' does not exist in SQLMesh state."
            )
        snapshots = environment_snapshots(ctx, env)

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
