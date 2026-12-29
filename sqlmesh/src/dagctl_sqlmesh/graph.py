"""TaskGraphBuilder — builds interval-task dependency graphs from SQLMesh."""

import logging
from bisect import bisect_left, bisect_right
from graphlib import CycleError, TopologicalSorter
from typing import Any

from dagctl.executor import EnvironmentNotReadyError
from dagctl.models import IntervalTask, TaskState, make_task_id

from .sqlmesh_compat import (
    Interval,
    allows_partial_intervals,
    clear_interval_caches,
    deployability,
    due_intervals,
    environment_readiness,
    environment_snapshots,
    fills_intervals_independently,
    get_environment,
    is_view_model,
    model_start_ms,
    recorded_intervals,
    reset_state_sync,
    snapshot_version,
)
from .views import compute_snapshot_dependencies

logger = logging.getLogger(__name__)


def _merge_contiguous(intervals: list[Interval]) -> list[Interval]:
    """Join intervals that follow one another without a gap."""
    merged: list[Interval] = []
    for start, end in sorted(intervals):
        if merged and merged[-1][1] == start:
            merged[-1] = (merged[-1][0], end)
        else:
            merged.append((start, end))
    return merged


def shape_tasks(snapshot: Any, intervals: list[Interval], start_ms: int) -> list[Interval]:
    """Turn a model's due intervals into the pieces of work to schedule.

    One task per interval only where intervals are independent. Otherwise one
    task per unbroken stretch of due intervals, and SQLMesh decides how to
    process it: a single rebuild for a full refresh; in order, by batch size,
    for a model that reads its own past; the newest interval together with
    its lookback window.
    """
    ordered = sorted(intervals)
    if not ordered:
        return []
    if not fills_intervals_independently(snapshot):
        return _merge_contiguous(ordered)

    # A first interval that begins before the model's start (its own, or the
    # one it inherits from what it reads) cannot be run by itself: what is
    # left of it after the start is shorter than one interval, and SQLMesh
    # skips that. It fills that interval together with the one after it, so
    # the two are one task here.
    if (
        not allows_partial_intervals(snapshot)
        and ordered[0][0] < start_ms
        and len(ordered) > 1
        and ordered[0][1] == ordered[1][0]
    ):
        ordered[:2] = [(ordered[0][0], ordered[1][1])]
    return ordered


class TaskGraphBuilder:
    def __init__(self, ctx, environment: str, snapshot_cache=None) -> None:
        self._ctx = ctx
        self._environment = environment
        self._snapshot_cache = snapshot_cache

    def check_intervals(self) -> list[IntervalTask]:
        """Read the environment from state and plan what is due.

        A fresh state connection is opened each time, so that work recorded by
        other processes (workers, a newly applied plan) is seen. Nothing on
        disk is touched: the project's cache directory may be a mounted volume.
        """
        clear_interval_caches()
        reset_state_sync(self._ctx)

        env = get_environment(self._ctx, self._environment)
        not_ready = environment_readiness(env, self._environment)
        if not_ready:
            raise EnvironmentNotReadyError(not_ready)

        if self._snapshot_cache is not None:
            snapshots = self._snapshot_cache.load(self._ctx, env)
        else:
            snapshots = environment_snapshots(self._ctx, env)
        index = deployability(env, snapshots)

        raw: dict[str, list[Interval]] = {}
        for name, intervals in due_intervals(self._ctx, snapshots, index).items():
            snapshot = snapshots[name]
            # Views are created by plans and never run as tasks; standalone
            # audits are not models and cannot be run one at a time.
            if not snapshot.is_model or is_view_model(snapshot):
                continue
            shaped = shape_tasks(snapshot, intervals, model_start_ms(snapshot, snapshots))
            if shaped:
                raw[name] = shaped
                logger.info(f"{len(intervals)} due interval(s) for {name}: {len(shaped)} task(s)")
        logger.info(f"{len(raw)} model(s) with due intervals")
        if not raw:
            return []

        return self._build_task_graph(
            raw,
            compute_snapshot_dependencies(snapshots, set(raw)),
            never_loaded={n for n in raw if not recorded_intervals(snapshots[n], index)},
            versions={n: snapshot_version(snapshots[n]) for n in raw},
            in_order={n for n in raw if not fills_intervals_independently(snapshots[n])},
            reads_everything={n for n in raw if not snapshots[n].is_incremental_by_time_range},
        )

    def _build_task_graph(
        self,
        raw_intervals: dict[str, list[Interval]],
        model_dependencies: dict[str, set[str]],
        never_loaded: set[str] | None = None,
        versions: dict[str, str] | None = None,
        in_order: set[str] | None = None,
        reads_everything: set[str] | None = None,
    ) -> list[IntervalTask]:
        never_loaded = never_loaded or set()
        versions = versions or {}
        in_order = in_order or set()
        reads_everything = reads_everything or set()

        # Step 1: one task per (model, interval)
        task_ids: dict[str, dict[Interval, str]] = {}
        deps_by_task: dict[str, set[str]] = {}
        sorted_intervals: dict[str, list[Interval]] = {}
        for model_fqn, intervals in raw_intervals.items():
            ordered = sorted(intervals)
            sorted_intervals[model_fqn] = ordered
            task_ids[model_fqn] = {}
            for start_ms, end_ms in ordered:
                tid = make_task_id(model_fqn, start_ms, end_ms)
                task_ids[model_fqn][(start_ms, end_ms)] = tid
                deps_by_task[tid] = set()

        # Step 2: a task waits for every upstream task whose time range
        # overlaps its own. Tasks of one model never overlap each other and
        # are sorted, so for one downstream task the overlapping upstream
        # tasks are a contiguous run, found by position.
        #
        # Overlap, not containment: tasks are not always single calendar
        # intervals (a stretch of several, or a first interval joined to the
        # next), so two ranges can overlap without either containing the other.
        for downstream_model, upstream_models in model_dependencies.items():
            if downstream_model not in raw_intervals:
                continue
            for upstream_model in upstream_models:
                if upstream_model == downstream_model:
                    continue
                if upstream_model not in raw_intervals:
                    continue

                upstream = sorted_intervals[upstream_model]
                upstream_starts = [start for start, _ in upstream]
                upstream_ids = task_ids[upstream_model]

                for d_start, d_end in sorted_intervals[downstream_model]:
                    d_tid = task_ids[downstream_model][(d_start, d_end)]

                    # A model that is not built from a time range of its
                    # input (a full refresh, a unique-key merge) reads the
                    # upstream table as a whole, so it waits for all of the
                    # upstream's pending work, whatever the time ranges.
                    if downstream_model in reads_everything:
                        deps_by_task[d_tid].update(upstream_ids.values())
                        continue

                    first = bisect_right(upstream_starts, d_start) - 1
                    if first < 0 or upstream[first][1] <= d_start:
                        first += 1
                    last = bisect_left(upstream_starts, d_end)
                    overlapping = upstream[first:last]
                    for interval in overlapping:
                        deps_by_task[d_tid].add(upstream_ids[interval])

                    # An upstream that has never produced anything has no data
                    # for any interval yet. Wait for its first run even when
                    # its pending work does not line up with this task (a
                    # seed or full-refresh table that starts later, say).
                    if not overlapping and upstream_model in never_loaded and upstream:
                        deps_by_task[d_tid].add(upstream_ids[upstream[0]])

        # Step 3: separate stretches of a model that must be processed in
        # order run one after the other, oldest first.
        for model_fqn in in_order:
            ordered = sorted_intervals.get(model_fqn, [])
            for earlier, later in zip(ordered, ordered[1:]):
                deps_by_task[task_ids[model_fqn][later]].add(task_ids[model_fqn][earlier])

        # Step 4: Assert acyclicity before constructing final task list
        try:
            list(TopologicalSorter(deps_by_task).static_order())
        except CycleError as exc:
            raise ValueError(f"Cycle detected in task graph: {exc}") from exc

        # Step 5: Construct IntervalTasks with frozen dependency sets
        tasks = []
        for model_fqn, ids in task_ids.items():
            for (start_ms, end_ms), tid in ids.items():
                tasks.append(
                    IntervalTask(
                        task_id=tid,
                        run_id="",
                        model_fqn=model_fqn,
                        interval_start_ms=start_ms,
                        interval_end_ms=end_ms,
                        state=TaskState.PENDING,
                        dependencies=frozenset(deps_by_task[tid]),
                        version=versions.get(model_fqn, ""),
                    )
                )

        logger.info(
            f"Built task graph: {len(tasks)} tasks, "
            f"{sum(len(t.dependencies) for t in tasks)} edges"
        )
        return tasks
