"""TaskGraphBuilder — builds interval-task dependency graphs from SQLMesh."""

import logging
from bisect import bisect_left, bisect_right
from graphlib import CycleError, TopologicalSorter
from typing import Any

from dagctl.executor import EnvironmentNotReadyError
from dagctl.models import IntervalTask, TaskState, make_task_id

from .sqlmesh_compat import (
    allows_partial_intervals,
    check_intervals_for_environment,
    clear_interval_caches,
    environment_readiness,
    fills_intervals_independently,
    is_view_model,
    model_start_ms,
    reset_state_sync,
    snapshot_version,
)
from .views import compute_snapshot_dependencies

logger = logging.getLogger(__name__)

Interval = tuple[int, int]


def _merge_contiguous(intervals: list[Interval]) -> list[Interval]:
    """Join intervals that follow one another without a gap."""
    merged: list[Interval] = []
    for start, end in sorted(intervals):
        if merged and merged[-1][1] == start:
            merged[-1] = (merged[-1][0], end)
        else:
            merged.append((start, end))
    return merged


class TaskGraphBuilder:
    def __init__(self, ctx, environment: str) -> None:
        self._ctx = ctx
        self._environment = environment

    def check_intervals(self) -> list[IntervalTask]:
        snapshots, raw = self._get_missing_intervals()
        if not raw:
            return []
        deps = compute_snapshot_dependencies(snapshots, set(raw))
        never_loaded = {name for name in raw if not snapshots[name].intervals}
        versions = {name: snapshot_version(snapshots[name]) for name in raw}
        return self._build_task_graph(raw, deps, never_loaded, versions)

    def _get_missing_intervals(self) -> tuple[dict[str, Any], dict[str, list[Interval]]]:
        """Read the environment's snapshots and their missing intervals from state.

        A fresh state connection is opened each time, so that work recorded by
        other processes (workers, a newly applied plan) is seen. Nothing on
        disk is touched: the project's cache directory may be a mounted volume.
        """
        clear_interval_caches()
        reset_state_sync(self._ctx)

        not_ready = environment_readiness(self._ctx, self._environment)
        if not_ready:
            raise EnvironmentNotReadyError(not_ready)

        results = check_intervals_for_environment(self._ctx, self._environment)

        snapshots: dict[str, Any] = {}
        raw: dict[str, list[Interval]] = {}
        skipped = 0
        for snapshot, snapshot_intervals in results.items():
            name = str(snapshot.name)
            snapshots[name] = snapshot
            if not snapshot_intervals.intervals:
                continue
            if is_view_model(snapshot):
                skipped += 1
                logger.debug(f"Skipping VIEW model {snapshot.name}")
                continue
            intervals = [(int(iv[0]), int(iv[1])) for iv in snapshot_intervals.intervals]

            # An interval that begins before the model's own start is reported
            # as missing when looking at "everything up to now", but SQLMesh
            # will not execute it on its own: the part of it after the start
            # is shorter than one interval. Planning it would dispatch work
            # that can never complete, every cycle.
            start_ms = model_start_ms(snapshot)
            if start_ms is not None and not allows_partial_intervals(snapshot):
                runnable = [iv for iv in intervals if iv[0] >= start_ms]
                if len(runnable) != len(intervals):
                    logger.info(
                        f"Ignoring {len(intervals) - len(runnable)} interval(s) of "
                        f"{snapshot.name} that begin before the model's start"
                    )
                intervals = runnable
            if not intervals:
                continue

            # One task per interval only where intervals are independent.
            # Otherwise one task per unbroken stretch of due intervals, and
            # SQLMesh decides how to process it (a single rebuild for a full
            # refresh; in order, by batch size, for a model that reads its
            # own past).
            if not fills_intervals_independently(snapshot):
                intervals = _merge_contiguous(intervals)

            raw[name] = intervals
            logger.info(f"Found {len(intervals)} missing intervals for {snapshot.name}")

        if skipped:
            logger.info(f"Skipped {skipped} VIEW model(s)")
        logger.info(f"{len(raw)} model(s) with missing intervals")
        return snapshots, raw

    def _build_task_graph(
        self,
        raw_intervals: dict[str, list[Interval]],
        model_dependencies: dict[str, set[str]],
        never_loaded: set[str] | None = None,
        versions: dict[str, str] | None = None,
    ) -> list[IntervalTask]:
        never_loaded = never_loaded or set()
        versions = versions or {}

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

        # Step 2: dependency edges by interval containment.
        # A model's intervals never overlap each other and are aligned to
        # nested units (5 minutes, hour, day, month...), so for one downstream
        # interval the upstream intervals that matter are found by position,
        # not by comparing every pair.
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
                    found = False

                    # Fan-in: upstream is finer-grained (e.g. hourly inside daily)
                    first = bisect_left(upstream_starts, d_start)
                    last = bisect_left(upstream_starts, d_end)
                    for u_start, u_end in upstream[first:last]:
                        if u_end <= d_end:
                            deps_by_task[d_tid].add(upstream_ids[(u_start, u_end)])
                            found = True

                    # Fan-out: upstream is coarser-grained (e.g. daily covers hourly)
                    covering = bisect_right(upstream_starts, d_start) - 1
                    if covering >= 0:
                        u_start, u_end = upstream[covering]
                        if u_start <= d_start and u_end >= d_end:
                            deps_by_task[d_tid].add(upstream_ids[(u_start, u_end)])
                            found = True

                    # An upstream that has never produced anything has no data
                    # for any interval yet. Wait for its first run even when
                    # its pending intervals do not line up with this one (a
                    # seed or full-refresh table that starts later, say).
                    if not found and upstream_model in never_loaded and upstream:
                        deps_by_task[d_tid].add(upstream_ids[upstream[0]])

        # Step 3: Assert acyclicity before constructing final task list
        try:
            list(TopologicalSorter(deps_by_task).static_order())
        except CycleError as exc:
            raise ValueError(f"Cycle detected in task graph: {exc}") from exc

        # Step 4: Construct IntervalTasks with frozen dependency sets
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
