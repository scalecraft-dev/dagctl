"""Runner — orchestrates check_intervals → store_run → execute loop."""

import logging
import signal
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from uuid import uuid4

from .config import ExecutorConfig
from .dispatcher import Dispatcher, DispatchRejectedError, InProcessDispatcher, batch_tasks
from .events import Event, EventData, EventHandler, RunEventData, StaleEventData, TaskEventData
from .executor import EnvironmentNotReadyError, Executor
from .models import IntervalTask, RunResult, TaskResult, TaskState, make_task_id
from .scheduler import DependencyScheduler

logger = logging.getLogger(__name__)


def _rebuild_tasks_with_run_id(
    tasks: list[IntervalTask], run_id: str, max_retries: int
) -> list[IntervalTask]:
    """Re-key tasks under a fresh run_id, remapping dependency ids to match.

    The executor returns tasks with run_id="" and provisional ids; this assigns
    the real run_id and rewrites each task's dependency ids accordingly.
    """
    old_to_new = {
        t.task_id: make_task_id(t.model_fqn, t.interval_start_ms, t.interval_end_ms, run_id)
        for t in tasks
    }
    return [
        IntervalTask(
            task_id=old_to_new[t.task_id],
            run_id=run_id,
            model_fqn=t.model_fqn,
            interval_start_ms=t.interval_start_ms,
            interval_end_ms=t.interval_end_ms,
            state=TaskState.PENDING,
            dependencies=frozenset(old_to_new.get(dep, dep) for dep in t.dependencies),
            max_retries=max_retries,
            version=t.version,
        )
        for t in tasks
    ]


class Runner:
    def __init__(
        self,
        executor: Executor,
        scheduler: DependencyScheduler,
        event_handler: EventHandler,
        config: ExecutorConfig,
        dispatcher: Dispatcher | None = None,
    ) -> None:
        self._executor = executor
        self._scheduler = scheduler
        self._event_handler = event_handler
        self._config = config
        self._dispatcher = dispatcher or InProcessDispatcher(executor)
        self._running = threading.Event()
        self._cycle_active = threading.Event()
        self._current_task_id: str | None = None
        self._in_flight: dict[str, list[IntervalTask]] = {}
        self._in_flight_lock = threading.Lock()
        self._health_state = None
        # Set by the signal handler; acted on by the main loop, which is the
        # only place that may take _in_flight_lock or call the dispatcher.
        self._cancel_in_flight_on_stop = False
        # True while run() drives the loop. A one-off cycle retries failed
        # work straight away and reports a missing environment as an error;
        # the daemon backs off and waits.
        self._daemon = False
        self._last_pruned_at: float | None = None
        # Set when a task reports that the environment changed underneath it.
        # The rest of the run was planned against the old environment, so
        # nothing more is started from it.
        self._run_superseded = False
        # (model, version) -> next attempt already announced, so that a deferral
        # is reported when it starts or moves and not again on every poll.
        self._announced_deferrals: dict[tuple[str, str], float] = {}

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def run_once(self) -> RunResult:
        start_time = time.monotonic()

        # 1. Recover stale tasks from previous crashed runs
        recovered = self._scheduler.recover_stale()
        if recovered:
            logger.info("Recovered %d stale tasks", len(recovered))
            for task_id in recovered:
                self._emit(
                    event_type="stale.recovered",
                    task_id=task_id,
                )

        # 2. Check for missing intervals
        self._emit(
            event_type="run.phase_changed",
            data=RunEventData(phase="checking"),
        )

        tasks = self._plan(start_time)
        if isinstance(tasks, RunResult):
            return tasks

        # 3. Assign run_id and reconstruct tasks with it
        run_id = uuid4().hex
        rebuilt_tasks = _rebuild_tasks_with_run_id(
            tasks, run_id, self._config.max_retries
        )

        # 4. Store the run
        self._scheduler.store_run(run_id, rebuilt_tasks)

        # 5. Emit run.started
        model_fqns = tuple(sorted(set(t.model_fqn for t in rebuilt_tasks)))
        self._emit(
            event_type="run.started",
            run_id=run_id,
            data=RunEventData(total_tasks=len(rebuilt_tasks), models=model_fqns),
        )

        # 6. Execute
        self._emit(
            event_type="run.phase_changed",
            run_id=run_id,
            data=RunEventData(phase="executing"),
        )

        while True:
            runnable = self._scheduler.get_runnable_tasks(run_id, limit=1)

            for task in runnable:
                self._current_task_id = task.task_id
                self._touch_liveness()

                # Emit task.started
                self._emit(
                    event_type="task.started",
                    run_id=run_id,
                    task_id=task.task_id,
                    model_fqn=task.model_fqn,
                    data=TaskEventData(
                        model_fqn=task.model_fqn,
                        interval_start_ms=task.interval_start_ms,
                        interval_end_ms=task.interval_end_ms,
                        from_state=TaskState.PENDING.value,
                        to_state=TaskState.RUNNING.value,
                    ),
                )

                # Heartbeat before execute to prevent stale recovery during long tasks
                self._scheduler.heartbeat([task.task_id])

                # Execute
                result = self._executor.execute(
                    task, self._config.project_path, self._config.environment
                )
                self._current_task_id = None

                if result.status == "succeeded":
                    self._scheduler.mark_succeeded(run_id, task.task_id, result)
                    self._emit(
                        event_type="task.completed",
                        run_id=run_id,
                        task_id=task.task_id,
                        model_fqn=task.model_fqn,
                        data=TaskEventData(
                            model_fqn=task.model_fqn,
                            interval_start_ms=task.interval_start_ms,
                            interval_end_ms=task.interval_end_ms,
                            from_state=TaskState.RUNNING.value,
                            to_state=TaskState.SUCCEEDED.value,
                            duration_ms=result.duration_ms,
                            rows_processed=result.rows_processed,
                            bytes_processed=result.bytes_processed,
                        ),
                    )
                else:
                    if result.superseded:
                        self._run_superseded = True
                    retried = self._scheduler.mark_failed(run_id, task.task_id, result)
                    if retried:
                        self._emit(
                            event_type="task.retrying",
                            run_id=run_id,
                            task_id=task.task_id,
                            model_fqn=task.model_fqn,
                            data=TaskEventData(
                                model_fqn=task.model_fqn,
                                interval_start_ms=task.interval_start_ms,
                                interval_end_ms=task.interval_end_ms,
                                attempt_number=task.attempt + 1,
                                max_retries=task.max_retries,
                                will_retry=True,
                                error_message=result.error_message,
                            ),
                        )
                    else:
                        self._emit(
                            event_type="task.failed",
                            run_id=run_id,
                            task_id=task.task_id,
                            model_fqn=task.model_fqn,
                            data=TaskEventData(
                                model_fqn=task.model_fqn,
                                interval_start_ms=task.interval_start_ms,
                                interval_end_ms=task.interval_end_ms,
                                from_state=TaskState.RUNNING.value,
                                to_state=TaskState.FAILED.value,
                                attempt_number=task.attempt,
                                max_retries=task.max_retries,
                                will_retry=False,
                                error_message=result.error_message,
                            ),
                        )

            # Check completion — no PENDING or RUNNING left
            if self._scheduler.is_run_complete(run_id):
                break

            if self._run_superseded:
                return self._finish_blocked_run(run_id, start_time)

            # Only check for deadlock when no tasks were dispatched this iteration.
            # If we dispatched tasks, loop back immediately — more may have unlocked.
            # Deadlock is: nothing running AND something pending AND nothing runnable
            # (the empty runnable list is the signal that nothing can progress).
            if not runnable and self._scheduler.is_deadlocked(run_id):
                return self._finish_blocked_run(run_id, start_time)

        # 7. Run complete
        duration_ms = int((time.monotonic() - start_time) * 1000)
        summary = self._scheduler.get_run_summary(run_id)
        summary_dict = {k.value: v for k, v in summary.items()}
        if self._run_superseded:
            status = "superseded"
        elif self._scheduler.has_failures(run_id):
            status = "failed"
        else:
            status = "completed"

        self._emit(
            event_type="run.completed",
            run_id=run_id,
            data=RunEventData(
                status=status,
                summary=summary_dict,
                duration_ms=duration_ms,
            ),
        )

        return RunResult(
            run_id=run_id,
            status=status,
            summary=summary_dict,
            duration_ms=duration_ms,
        )

    def enable(self) -> None:
        """Mark the runner active so a standalone run_once_k8s() poll loop runs.

        run() sets this for daemon mode; a caller driving a single k8s cycle
        directly (e.g. `--dispatch k8s --once`) must call this first, otherwise
        the poll loop — gated on _running so SIGINT can break it — never runs.
        """
        self._running.set()

    def run_once_k8s(self) -> RunResult:
        """K8s dispatch path — concurrent Jobs with poll loop.

        The poll loop is gated on _running so the daemon (run()) and SIGINT can
        break it. A standalone single cycle must therefore set _running before
        calling this — run_pipeline() does so for `--dispatch k8s --once`.
        """
        start_time = time.monotonic()
        self._touch_liveness()

        self._reconcile_k8s_jobs()
        if not self._drain_reconciled_jobs():
            # Asked to stop while Jobs from before the restart were still
            # running. They are left running for the next scheduler.
            return RunResult(
                run_id="", status="idle", summary={},
                duration_ms=int((time.monotonic() - start_time) * 1000),
            )

        recovered = self._recover_stale_k8s()
        if recovered:
            logger.info("Recovered %d stale tasks (K8s-aware)", len(recovered))

        self._emit(
            event_type="run.phase_changed",
            data=RunEventData(phase="checking"),
        )

        tasks = self._plan(start_time)
        if isinstance(tasks, RunResult):
            return tasks

        # Asked to stop while checking: do not record a run that will not execute.
        if not self._running.is_set():
            duration_ms = int((time.monotonic() - start_time) * 1000)
            return RunResult(
                run_id="", status="idle", summary={}, duration_ms=duration_ms
            )

        run_id = uuid4().hex
        rebuilt_tasks = _rebuild_tasks_with_run_id(
            tasks, run_id, self._config.max_retries
        )

        self._scheduler.store_run(run_id, rebuilt_tasks)

        model_fqns = tuple(sorted(set(t.model_fqn for t in rebuilt_tasks)))
        self._emit(
            event_type="run.started",
            run_id=run_id,
            data=RunEventData(total_tasks=len(rebuilt_tasks), models=model_fqns),
        )

        self._emit(
            event_type="run.phase_changed",
            run_id=run_id,
            data=RunEventData(phase="executing"),
        )

        self._cycle_active.set()
        heartbeat_thread = self._start_heartbeat()

        try:
            while self._running.is_set():
                with self._in_flight_lock:
                    active_ids = list(self._in_flight)
                for dispatch_id in active_ids:
                    status = self._dispatcher.poll(dispatch_id)
                    if status.is_complete:
                        with self._in_flight_lock:
                            tasks = self._in_flight.pop(dispatch_id, [])
                        if tasks:
                            self._process_results(
                                run_id, tasks, status.results
                            )

                if self._scheduler.is_run_complete(run_id):
                    break

                with self._in_flight_lock:
                    nothing_in_flight = not self._in_flight
                if nothing_in_flight and self._run_superseded:
                    return self._finish_blocked_run(run_id, start_time)
                if nothing_in_flight:
                    peek = self._scheduler.find_runnable_tasks(run_id, limit=1)
                    if not peek and self._scheduler.is_deadlocked(run_id):
                        return self._finish_blocked_run(run_id, start_time)

                with self._in_flight_lock:
                    available_slots = self._config.max_concurrent_jobs - len(self._in_flight)
                if self._run_superseded:
                    available_slots = 0  # let what is running finish; start nothing new
                if available_slots > 0:
                    candidates = self._scheduler.find_runnable_tasks(
                        run_id,
                        limit=available_slots * self._config.batch_size_limit,
                    )
                    if candidates:
                        batches = batch_tasks(
                            candidates, self._config.batch_size_limit
                        )
                        for batch in batches:
                            with self._in_flight_lock:
                                at_capacity = (
                                    len(self._in_flight) >= self._config.max_concurrent_jobs
                                )
                            if at_capacity:
                                break
                            job_name = f"dagctl-{uuid4().hex[:8]}"
                            claimed = self._scheduler.claim_tasks(
                                run_id, [t.task_id for t in batch], job_name
                            )
                            if claimed:
                                try:
                                    dispatch_id = self._dispatcher.dispatch(
                                        claimed, run_id, self._config,
                                        job_name=job_name,
                                    )
                                except DispatchRejectedError as rejected:
                                    logger.error(
                                        "Dispatch rejected, failing %d tasks: %s",
                                        len(claimed), rejected,
                                    )
                                    self._process_results(
                                        run_id,
                                        claimed,
                                        {
                                            t.task_id: TaskResult(
                                                task_id=t.task_id,
                                                status="failed",
                                                error_message=str(rejected),
                                            )
                                            for t in claimed
                                        },
                                    )
                                    continue
                                except Exception:
                                    logger.error(
                                        "Dispatch failed, reverting %d tasks to PENDING",
                                        len(claimed),
                                        exc_info=True,
                                    )
                                    self._scheduler.revert_to_pending(
                                        [t.task_id for t in claimed]
                                    )
                                    continue
                                for task in claimed:
                                    self._emit(
                                        event_type="task.started",
                                        run_id=run_id,
                                        task_id=task.task_id,
                                        model_fqn=task.model_fqn,
                                        data=TaskEventData(
                                            model_fqn=task.model_fqn,
                                            interval_start_ms=task.interval_start_ms,
                                            interval_end_ms=task.interval_end_ms,
                                            from_state=TaskState.PENDING.value,
                                            to_state=TaskState.RUNNING.value,
                                        ),
                                    )
                                with self._in_flight_lock:
                                    self._in_flight[dispatch_id] = claimed

                if self._health_state is not None:
                    self._health_state.update_heartbeat()
                self._interruptible_sleep(2)
        finally:
            self._cycle_active.clear()
            heartbeat_thread.join(timeout=5)
            self._release_in_flight()

        duration_ms = int((time.monotonic() - start_time) * 1000)
        summary = self._scheduler.get_run_summary(run_id)
        summary_dict = {k.value: v for k, v in summary.items()}
        if self._run_superseded:
            status = "superseded"
        elif not self._scheduler.is_run_complete(run_id):
            # Stopped part-way: tasks are still pending or running.
            status = "interrupted"
        elif self._scheduler.has_failures(run_id):
            status = "failed"
        else:
            status = "completed"

        self._emit(
            event_type="run.completed",
            run_id=run_id,
            data=RunEventData(
                status=status,
                summary=summary_dict,
                duration_ms=duration_ms,
            ),
        )

        return RunResult(
            run_id=run_id,
            status=status,
            summary=summary_dict,
            duration_ms=duration_ms,
        )

    def run(self) -> None:
        self._running.set()
        self._daemon = True

        elector = None
        if self._config.leader_election_enabled:
            from ._leader import LeaderElector
            elector = LeaderElector(
                namespace=self._config.k8s_namespace or "default",
                lease_name=self._config.leader_lease_name,
                lease_duration=self._config.leader_lease_duration_seconds,
                renew_deadline=self._config.leader_lease_renew_seconds,
                retry_period=self._config.leader_retry_period_seconds,
            )
            elector.on_stopped_leading(self._running.clear)
            elector.start()
            while self._running.is_set() and not elector.is_leader:
                time.sleep(elector._retry_period)

        from ._health import HealthServer, HealthState
        health_state = HealthState(
            poll_interval_seconds=self._config.poll_interval_seconds,
            startup_grace_seconds=5 * self._config.leader_lease_duration_seconds,
            liveness_timeout_seconds=self._config.health_liveness_timeout_seconds,
        )
        self._health_state = health_state
        health_server = HealthServer(self._config.health_port, health_state)
        health_server.start()

        original_sigint = signal.getsignal(signal.SIGINT)
        original_sigterm = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGINT, self._handle_sigint)
        signal.signal(signal.SIGTERM, self._handle_sigint)

        try:
            while self._running.is_set():
                if elector and not elector.is_leader:
                    break

                health_state.set_leader(elector.is_leader if elector else True)

                if self._config.dispatch_mode == "k8s":
                    result = self.run_once_k8s()
                else:
                    result = self.run_once()

                health_state.update_heartbeat()

                if not self._running.is_set():
                    break
                if result.status == "superseded":
                    # Plan again straight away, against the new environment.
                    logger.info("Environment changed during the run; planning again")
                    self._interruptible_sleep(2)
                    continue
                logger.info(
                    "Run result: %s. Sleeping %ds",
                    result.status,
                    self._config.poll_interval_seconds,
                )
                self._interruptible_sleep(self._config.poll_interval_seconds)
        finally:
            signal.signal(signal.SIGINT, original_sigint)
            signal.signal(signal.SIGTERM, original_sigterm)
            health_server.stop(timeout=5.0)
            if elector:
                elector.stop()

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _process_results(
        self,
        run_id: str,
        dispatched_tasks: list[IntervalTask],
        results: dict[str, TaskResult],
    ) -> None:
        for task in dispatched_tasks:
            result = results.get(task.task_id)
            if result is None:
                result = TaskResult(
                    task_id=task.task_id,
                    status="failed",
                    error_message="No result received from worker pod",
                )

            if result.status == "succeeded":
                applied = self._scheduler.mark_succeeded(run_id, task.task_id, result)
                if applied:
                    self._emit(
                        event_type="task.completed",
                        run_id=run_id,
                        task_id=task.task_id,
                        model_fqn=task.model_fqn,
                        data=TaskEventData(
                            model_fqn=task.model_fqn,
                            interval_start_ms=task.interval_start_ms,
                            interval_end_ms=task.interval_end_ms,
                            from_state=TaskState.RUNNING.value,
                            to_state=TaskState.SUCCEEDED.value,
                            duration_ms=result.duration_ms,
                            rows_processed=result.rows_processed,
                            bytes_processed=result.bytes_processed,
                        ),
                    )
            else:
                if result.superseded:
                    self._run_superseded = True
                retried = self._scheduler.mark_failed(run_id, task.task_id, result)
                if retried is True:
                    self._emit(
                        event_type="task.retrying",
                        run_id=run_id,
                        task_id=task.task_id,
                        model_fqn=task.model_fqn,
                        data=TaskEventData(
                            model_fqn=task.model_fqn,
                            interval_start_ms=task.interval_start_ms,
                            interval_end_ms=task.interval_end_ms,
                            attempt_number=task.attempt + 1,
                            max_retries=task.max_retries,
                            will_retry=True,
                            error_message=result.error_message,
                        ),
                    )
                elif retried is False:
                    self._emit(
                        event_type="task.failed",
                        run_id=run_id,
                        task_id=task.task_id,
                        model_fqn=task.model_fqn,
                        data=TaskEventData(
                            model_fqn=task.model_fqn,
                            interval_start_ms=task.interval_start_ms,
                            interval_end_ms=task.interval_end_ms,
                            from_state=TaskState.RUNNING.value,
                            to_state=TaskState.FAILED.value,
                            attempt_number=task.attempt,
                            max_retries=task.max_retries,
                            will_retry=False,
                            error_message=result.error_message,
                        ),
                    )

    def _reconcile_k8s_jobs(self) -> None:
        """Discover in-flight K8s Jobs and resume tracking.

        Called once at the start of run_once_k8s(), BEFORE stale recovery.
        """
        if not hasattr(self._dispatcher, "reconcile"):
            return

        discovered = self._dispatcher.reconcile()
        if not discovered:
            return

        running_count = 0
        completed_count = 0
        completed_processed = 0

        for dispatch_id, (job_name, task_ids, is_complete) in discovered.items():
            tasks = self._scheduler.get_tasks_by_ids(task_ids)
            # Only tasks this Job is the current attempt for. A finished Job
            # from an earlier attempt lingers until its TTL and names the same
            # task ids as the retry that is running now; its old outcome must
            # not be applied to the retry.
            running_tasks = [
                t for t in tasks
                if t.state == TaskState.RUNNING and t.job_name == job_name
            ]

            if not running_tasks:
                if not is_complete:
                    # A live Job of ours that the state database cannot
                    # account for (lost or fresh database, superseded
                    # attempt). It is still writing to the warehouse, so wait
                    # for it; there is nothing to record when it finishes.
                    logger.warning(
                        "Job %s is running but not tracked in state; "
                        "waiting for it before planning", job_name,
                    )
                    with self._in_flight_lock:
                        self._in_flight[dispatch_id] = []
                    running_count += 1
                continue

            if not is_complete:
                with self._in_flight_lock:
                    self._in_flight[dispatch_id] = running_tasks
                running_count += 1
            else:
                status = self._dispatcher.poll(dispatch_id)
                if status.is_complete:
                    run_id = running_tasks[0].run_id
                    self._process_results(run_id, running_tasks, status.results)
                    completed_processed += 1
                completed_count += 1

        if running_count or completed_count:
            self._emit(
                event_type="daemon.reconciled",
                data=RunEventData(
                    phase="reconciliation",
                    status="completed",
                    summary={
                        "jobs_running": running_count,
                        "jobs_completed": completed_count,
                        "jobs_completed_processed": completed_processed,
                    },
                ),
            )
            logger.info(
                "Reconciliation: %d running Jobs resumed, %d completed Jobs processed",
                running_count, completed_processed,
            )

    def _plan(self, start_time: float) -> "list[IntervalTask] | RunResult":
        """Ask the executor what is due and decide what this cycle will run.

        Returns the tasks to run, or the RunResult for a cycle that runs
        nothing (nothing due, everything due is backing off, or the
        environment does not exist yet).
        """
        def nothing(status: str) -> RunResult:
            return RunResult(
                run_id="", status=status, summary={},
                duration_ms=int((time.monotonic() - start_time) * 1000),
            )

        self._run_superseded = False
        self._prune_history()
        self._touch_liveness()
        try:
            tasks = self._executor.check_intervals(
                self._config.project_path, self._config.environment
            )
        except EnvironmentNotReadyError as exc:
            if not self._daemon:
                raise
            logger.warning("%s Waiting for a plan to be applied.", exc)
            self._emit(
                event_type="run.phase_changed",
                data=RunEventData(phase="waiting_for_environment", status=str(exc)),
            )
            return nothing("waiting")
        finally:
            self._touch_liveness()

        if not tasks:
            return nothing("idle")

        tasks = self._defer_failing(tasks)
        if not tasks:
            return nothing("idle")
        return tasks

    def _defer_failing(self, tasks: list[IntervalTask]) -> list[IntervalTask]:
        """Leave out work that failed recently, and everything that depends on it.

        Without this the daemon plans a broken model again on every cycle:
        a few Jobs and warehouse queries per poll interval, indefinitely.
        The wait doubles with each consecutive failed run, up to a maximum.
        A changed model (new version) and a one-off run are not held back.
        """
        base = self._config.failure_backoff_seconds
        if not self._daemon or base <= 0:
            return tasks
        cap = max(self._config.failure_backoff_max_seconds, base)

        streaks = self._scheduler.get_failure_streaks(window_seconds=cap * 8)
        if not streaks:
            return tasks

        now = time.time()
        held: set[str] = set()
        # model -> (latest next attempt, failed runs, tasks held, earliest held task)
        by_model: dict[str, tuple[float, int, int, IntervalTask]] = {}
        for task in tasks:
            streak = streaks.get(
                (task.model_fqn, task.version, task.interval_start_ms, task.interval_end_ms)
            )
            if streak is None:
                continue
            failures, last_failed_at = streak
            wait = min(base * 2 ** min(failures - 1, 20), cap)
            retry_at = last_failed_at + wait
            if now >= retry_at:
                continue
            held.add(task.task_id)
            latest, most, count, earliest = by_model.get(task.model_fqn, (0.0, 0, 0, task))
            if task.interval_start_ms < earliest.interval_start_ms:
                earliest = task
            by_model[task.model_fqn] = (
                max(latest, retry_at), max(most, failures), count + 1, earliest
            )

        announced: dict[tuple[str, str], float] = {}
        for model_fqn, (retry_at, failures, count, earliest) in by_model.items():
            key = (model_fqn, earliest.version)
            announced[key] = retry_at
            if self._announced_deferrals.get(key) == retry_at:
                continue
            next_attempt = datetime.fromtimestamp(retry_at, tz=timezone.utc)
            self._emit(
                event_type="task.deferred",
                model_fqn=model_fqn,
                task_id=earliest.task_id,
                data=TaskEventData(
                    model_fqn=model_fqn,
                    # of the earliest task held back for this model
                    interval_start_ms=earliest.interval_start_ms,
                    interval_end_ms=earliest.interval_end_ms,
                    attempt_number=failures,
                    will_retry=True,
                    error_message=(
                        f"{count} task(s) failed in {failures} run(s); next attempt after "
                        f"{next_attempt:%Y-%m-%d %H:%M:%S} UTC."
                    ),
                ),
            )
        self._announced_deferrals = announced
        if not held:
            return tasks

        # Whatever reads from held-back work waits with it.
        dependents: dict[str, list[str]] = defaultdict(list)
        for task in tasks:
            for dep in task.dependencies:
                dependents[dep].append(task.task_id)
        blocked = set(held)
        pending = list(held)
        while pending:
            for child in dependents.get(pending.pop(), ()):
                if child not in blocked:
                    blocked.add(child)
                    pending.append(child)

        logger.info(
            "Backing off %d failing task(s); %d dependent task(s) wait with them",
            len(held), len(blocked) - len(held),
        )
        return [task for task in tasks if task.task_id not in blocked]

    def _prune_history(self) -> None:
        """Delete old task history, at most once an hour."""
        now = time.monotonic()
        if self._last_pruned_at is not None and now - self._last_pruned_at < 3600:
            return
        self._last_pruned_at = now
        try:
            deleted = self._scheduler.prune_history(
                self._config.history_retention_days * 86400
            )
        except Exception:
            # Housekeeping must never stop scheduling.
            logger.warning("Could not prune task history", exc_info=True)
            return
        if deleted:
            logger.info("Pruned %d task(s) older than %d days",
                        deleted, self._config.history_retention_days)

    def _finish_blocked_run(self, run_id: str, start_time: float) -> RunResult:
        """End a run in which nothing more can or should start.

        That is nearly always because a task failed and the rest depend on
        it: report it as failed. "superseded" means a plan replaced the
        environment the run was planned against. "deadlocked" is kept for the
        case with neither, which would mean a broken dependency graph.
        """
        duration_ms = int((time.monotonic() - start_time) * 1000)
        summary = self._scheduler.get_run_summary(run_id)
        summary_dict = {k.value: v for k, v in summary.items()}
        if self._run_superseded:
            # A plan changed the environment mid-run. Not a failure of the
            # work: the next cycle plans against the new environment.
            status = "superseded"
        elif self._scheduler.has_failures(run_id):
            status = "failed"
        else:
            status = "deadlocked"
        self._emit(
            event_type="run.completed",
            run_id=run_id,
            data=RunEventData(
                status=status,
                summary=summary_dict,
                duration_ms=duration_ms,
            ),
        )
        return RunResult(
            run_id=run_id,
            status=status,
            summary=summary_dict,
            duration_ms=duration_ms,
        )

    def _drain_reconciled_jobs(self) -> bool:
        """Wait for Jobs that outlived the previous scheduler to finish.

        A new run is only planned once they are done: their intervals are still
        missing while they execute, so planning now would run the same model
        intervals a second time, concurrently. Results are recorded against the
        run each task belongs to. Returns False if asked to stop first.
        """
        with self._in_flight_lock:
            if not self._in_flight:
                return True
            waiting = len(self._in_flight)
        logger.info("Waiting for %d Job(s) from before the restart", waiting)
        self._emit(
            event_type="run.phase_changed",
            data=RunEventData(phase="draining", summary={"jobs_running": waiting}),
        )

        self._cycle_active.set()
        heartbeat_thread = self._start_heartbeat()
        try:
            while self._running.is_set():
                with self._in_flight_lock:
                    active_ids = list(self._in_flight)
                if not active_ids:
                    return True
                for dispatch_id in active_ids:
                    status = self._dispatcher.poll(dispatch_id)
                    if status.is_complete:
                        with self._in_flight_lock:
                            tasks = self._in_flight.pop(dispatch_id, [])
                        if tasks:
                            self._process_results(
                                tasks[0].run_id, tasks, status.results
                            )
                self._touch_liveness()
                with self._in_flight_lock:
                    if not self._in_flight:
                        return True
                self._interruptible_sleep(2)
            return False
        finally:
            self._cycle_active.clear()
            heartbeat_thread.join(timeout=5)
            if self._running.is_set():
                with self._in_flight_lock:
                    self._in_flight = {}
            else:
                self._release_in_flight()

    def _release_in_flight(self) -> None:
        """Stop tracking in-flight Jobs, cancelling them only if asked to.

        Runs on the main thread. On an interactive interrupt the Jobs are
        deleted; on termination (a rollout, a node drain) they keep running and
        the next scheduler picks them up through reconciliation.
        """
        with self._in_flight_lock:
            dispatch_ids = list(self._in_flight)
            self._in_flight = {}
        if self._cancel_in_flight_on_stop:
            for dispatch_id in dispatch_ids:
                self._dispatcher.cancel(dispatch_id)

    def _touch_liveness(self) -> None:
        if self._health_state is not None:
            self._health_state.touch()

    def _recover_stale_k8s(self) -> list[str]:
        """K8s-aware stale recovery. Checks Job status before reverting."""
        stale_tasks = self._scheduler.get_stale_running_tasks(
            timeout_seconds=self._config.heartbeat_interval_seconds * 10
        )
        if not stale_tasks:
            return []

        by_job: dict[str | None, list[IntervalTask]] = {}
        for task in stale_tasks:
            by_job.setdefault(task.job_name, []).append(task)

        recovered: list[str] = []
        for job_name, tasks in by_job.items():
            task_ids = [t.task_id for t in tasks]

            if job_name is None:
                self._scheduler.revert_to_pending(task_ids)
                recovered.extend(task_ids)
                for task in tasks:
                    self._emit(
                        event_type="stale.recovered",
                        task_id=task.task_id,
                        model_fqn=task.model_fqn,
                        data=StaleEventData(
                            task_id=task.task_id,
                            model_fqn=task.model_fqn,
                            last_heartbeat=task.heartbeat_at,
                        ),
                    )
                continue

            status = self._dispatcher.check_job_alive(job_name)

            if status == "running":
                self._scheduler.heartbeat(task_ids)
                for task in tasks:
                    self._emit(
                        event_type="stale.skipped",
                        task_id=task.task_id,
                        model_fqn=task.model_fqn,
                        data=StaleEventData(
                            task_id=task.task_id,
                            model_fqn=task.model_fqn,
                            last_heartbeat=task.heartbeat_at,
                        ),
                    )
            elif status == "completed":
                pass
            elif status == "not_found":
                for task in tasks:
                    result = TaskResult(
                        task_id=task.task_id,
                        status="failed",
                        error_message=(
                            f"K8s Job '{job_name}' no longer exists (deleted or expired). "
                            "Task outcome unknown. Re-run manually if needed."
                        ),
                    )
                    self._scheduler.mark_failed(task.run_id, task.task_id, result)
                    self._emit(
                        event_type="task.failed",
                        task_id=task.task_id,
                        model_fqn=task.model_fqn,
                        data=TaskEventData(
                            model_fqn=task.model_fqn,
                            interval_start_ms=task.interval_start_ms,
                            interval_end_ms=task.interval_end_ms,
                            from_state=TaskState.RUNNING.value,
                            to_state=TaskState.FAILED.value,
                            error_message=result.error_message,
                        ),
                    )

        return recovered

    def _start_heartbeat(self) -> threading.Thread:
        def heartbeat():
            while self._cycle_active.is_set():
                with self._in_flight_lock:
                    task_ids = [
                        t.task_id
                        for tasks in self._in_flight.values()
                        for t in tasks
                    ]
                if task_ids:
                    self._scheduler.heartbeat(task_ids)
                time.sleep(self._config.heartbeat_interval_seconds)

        thread = threading.Thread(target=heartbeat, daemon=True)
        thread.start()
        return thread

    def _interruptible_sleep(self, seconds: int) -> None:
        for _ in range(seconds):
            if not self._running.is_set():
                break
            self._touch_liveness()
            time.sleep(1)

    def _handle_sigint(self, signum, frame) -> None:
        # Only set flags here. This runs on the main thread between bytecodes,
        # possibly while the main loop holds _in_flight_lock; taking the lock
        # or calling the Kubernetes API from the handler can deadlock.
        if signum == signal.SIGTERM:
            # Sent by Kubernetes on every rollout, config change and node
            # drain. Worker Jobs keep running; the next scheduler resumes them.
            logger.info("SIGTERM received, stopping. Running Jobs are left to finish.")
        else:
            logger.info("SIGINT received, stopping and cancelling running Jobs...")
            self._cancel_in_flight_on_stop = True
        self._running.clear()

    def _emit(
        self,
        event_type: str,
        run_id: str | None = None,
        task_id: str | None = None,
        model_fqn: str | None = None,
        data: EventData | None = None,
    ) -> None:
        event = Event(
            event_type=event_type,
            timestamp=datetime.now(timezone.utc),
            run_id=run_id,
            task_id=task_id,
            model_fqn=model_fqn,
            data=data,
        )
        self._event_handler.on_event(event)
