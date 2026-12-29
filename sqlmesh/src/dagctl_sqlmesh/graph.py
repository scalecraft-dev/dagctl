"""TaskGraphBuilder — builds interval-task dependency graphs from SQLMesh."""

import logging
from graphlib import TopologicalSorter, CycleError

from dagctl.models import IntervalTask, TaskState, make_task_id

from .sqlmesh_compat import (
    check_intervals_for_environment,
    clear_context_caches,
    clear_interval_caches,
    is_view_model,
)
from .views import compute_model_dependencies

logger = logging.getLogger(__name__)


class TaskGraphBuilder:
    def __init__(self, ctx, environment: str) -> None:
        self._ctx = ctx
        self._environment = environment

    def check_intervals(self) -> list[IntervalTask]:
        raw = self._get_raw_intervals()
        if not raw:
            return []
        model_names = list(raw.keys())
        deps = compute_model_dependencies(self._ctx, model_names)
        return self._build_task_graph(raw, deps)

    def _get_raw_intervals(self) -> dict[str, list[tuple[int, int]]]:
        clear_interval_caches()
        clear_context_caches(self._ctx)

        results = check_intervals_for_environment(self._ctx, self._environment)

        raw: dict[str, list[tuple[int, int]]] = {}
        skipped = 0
        for snapshot, snapshot_intervals in results.items():
            if not snapshot_intervals.intervals:
                continue
            if is_view_model(snapshot):
                skipped += 1
                logger.debug(f"Skipping VIEW model {snapshot.name}")
                continue
            raw[str(snapshot.name)] = [
                (int(iv[0]), int(iv[1])) for iv in snapshot_intervals.intervals
            ]
            logger.info(
                f"Found {len(snapshot_intervals.intervals)} missing intervals "
                f"for {snapshot.name}"
            )

        if skipped:
            logger.info(f"Skipped {skipped} VIEW model(s)")
        logger.info(f"{len(raw)} model(s) with missing intervals")
        return raw

    def _build_task_graph(
        self,
        raw_intervals: dict[str, list[tuple[int, int]]],
        model_dependencies: dict[str, set[str]],
    ) -> list[IntervalTask]:
        # Step 1: Build task lookup
        task_lookup: dict[str, dict] = {}
        model_tasks: dict[str, list[str]] = {}

        for model_fqn, intervals in raw_intervals.items():
            model_tasks[model_fqn] = []
            for start_ms, end_ms in intervals:
                tid = make_task_id(model_fqn, start_ms, end_ms)
                task_lookup[tid] = {
                    "task_id": tid,
                    "model_fqn": model_fqn,
                    "interval_start_ms": start_ms,
                    "interval_end_ms": end_ms,
                    "deps": set(),
                }
                model_tasks[model_fqn].append(tid)

        # Step 2: Build dependency edges via interval containment
        for downstream_model, upstream_models in model_dependencies.items():
            if downstream_model not in raw_intervals:
                continue
            for d_start, d_end in raw_intervals[downstream_model]:
                d_tid = make_task_id(downstream_model, d_start, d_end)
                for upstream_model in upstream_models:
                    if upstream_model == downstream_model:
                        continue
                    if upstream_model not in raw_intervals:
                        continue
                    for u_start, u_end in raw_intervals[upstream_model]:
                        u_tid = make_task_id(upstream_model, u_start, u_end)
                        # Fan-in: upstream is finer-grained (e.g. hourly inside daily)
                        if u_start >= d_start and u_end <= d_end:
                            task_lookup[d_tid]["deps"].add(u_tid)
                        # Fan-out: upstream is coarser-grained (e.g. daily covers hourly)
                        elif u_start <= d_start and u_end >= d_end:
                            task_lookup[d_tid]["deps"].add(u_tid)

        # Step 3: Assert acyclicity before constructing final task list
        graph_for_sort = {tid: info["deps"] for tid, info in task_lookup.items()}
        try:
            list(TopologicalSorter(graph_for_sort).static_order())
        except CycleError as exc:
            raise ValueError(f"Cycle detected in task graph: {exc}") from exc

        # Step 4: Construct IntervalTasks with frozen dependency sets
        tasks = []
        for info in task_lookup.values():
            tasks.append(
                IntervalTask(
                    task_id=info["task_id"],
                    run_id="",
                    model_fqn=info["model_fqn"],
                    interval_start_ms=info["interval_start_ms"],
                    interval_end_ms=info["interval_end_ms"],
                    state=TaskState.PENDING,
                    dependencies=frozenset(info["deps"]),
                )
            )

        logger.info(
            f"Built task graph: {len(tasks)} tasks, "
            f"{sum(len(t.dependencies) for t in tasks)} edges"
        )
        return tasks
