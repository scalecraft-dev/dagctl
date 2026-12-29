"""Thin wrappers around SQLMesh internals.

All direct use of SQLMesh internals is isolated here so that version
upgrades only require changes in one place.
"""

import inspect
import logging
from bisect import bisect_right
from graphlib import TopologicalSorter
from typing import Any

from sqlmesh import Context
from sqlmesh.core import constants as c
from sqlmesh.core.context import ExecutionContext
from sqlmesh.core.snapshot import DeployabilityIndex
from sqlmesh.core.snapshot.definition import (
    compute_missing_intervals,
    expand_range,
    inclusive_exclusive,
    missing_intervals,
    start_date,
)
from sqlmesh.utils.date import to_timestamp

logger = logging.getLogger(__name__)

Interval = tuple[int, int]


def clear_interval_caches() -> None:
    compute_missing_intervals.cache_clear()
    expand_range.cache_clear()
    inclusive_exclusive.cache_clear()


def reset_state_sync(ctx: Context) -> None:
    if ctx._state_sync:
        ctx._state_sync.close()
        ctx._state_sync = None
    _ = ctx.state_sync


def is_execution_failure(result) -> bool:
    return result.is_failure


# ---------------------------------------------------------------------------
# Environments
# ---------------------------------------------------------------------------


def get_environment(ctx: Context, environment: str):
    """The environment as recorded in state, or None if it does not exist.

    A state store that has never been initialised (no plan has ever been
    applied) counts as the environment not existing.
    """
    try:
        return ctx.state_sync.get_environment(environment)
    except Exception:
        try:
            initialised = bool(ctx.state_sync.get_versions(validate=False).schema_version)
        except Exception:
            initialised = True
        if initialised:
            raise
        return None


def environment_readiness(env, environment: str) -> str | None:
    """Why the environment cannot be scheduled against, or None if it can."""
    if env is None:
        return f"Environment '{environment}' does not exist in SQLMesh state."
    if not env.finalized_ts:
        return (
            f"Environment '{environment}' is being changed by a plan. If no apply is "
            f"running, one was interrupted part-way: apply again to finish it."
        )
    return None


def environment_member(env, model_fqn: str):
    """The environment's entry for a model (its current version), or None."""
    return next((s for s in env.snapshots if str(s.name) == model_fqn), None)


def environment_snapshots(ctx: Context, env) -> dict[str, Any]:
    """Every snapshot of the environment, by name."""
    return {
        str(snapshot.name): snapshot
        for snapshot in ctx.state_sync.get_snapshots(env.snapshots).values()
    }


def deployability(env, snapshots: dict[str, Any]) -> DeployabilityIndex:
    """Which snapshots' work counts as the real thing in this environment.

    In prod every snapshot does. In any other environment, forward-only
    changes and what depends on them are previews: SQLMesh records their work
    separately, and planning or checking against the main record would be
    wrong in both directions.
    """
    if env.name == c.PROD:
        return DeployabilityIndex.all_deployable()
    return DeployabilityIndex.create(snapshots.values())


def recorded_intervals(snapshot, index: DeployabilityIndex) -> list[Interval]:
    intervals = snapshot.intervals if index.is_representative(snapshot) else snapshot.dev_intervals
    return [(int(low), int(high)) for low, high in intervals]


def _merged(intervals) -> list[Interval]:
    merged: list[Interval] = []
    for low, high in sorted(intervals):
        if merged and low <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], high))
        else:
            merged.append((low, high))
    return merged


def _clear_of(intervals: list[Interval], held, *, in_order: bool) -> list[Interval]:
    """The intervals that do not overlap any held-back range. For a model that
    must be processed in order, everything from the first overlap on is out."""
    blocked = _merged(held)
    starts = [low for low, _ in blocked]
    clear: list[Interval] = []
    for low, high in sorted(intervals):
        at = bisect_right(starts, low) - 1
        overlaps = (at >= 0 and blocked[at][1] > low) or (
            at + 1 < len(blocked) and blocked[at + 1][0] < high
        )
        if overlaps:
            if in_order:
                break
            continue
        clear.append((low, high))
    return clear


# Newer SQLMesh versions tell a signal which of its parents' intervals are
# about to run; older ones have no such argument.
_SIGNALS_SEE_PARENT_INTERVALS = (
    "parent_intervals" in inspect.signature(ExecutionContext.__init__).parameters
)


def _signal_context(
    ctx: Context,
    snapshots: dict[str, Any],
    index: DeployabilityIndex,
    snapshot,
    *,
    parent_intervals,
) -> ExecutionContext:
    """The context a model's signals are evaluated in, as `sqlmesh run` builds it."""
    adapter = ctx.snapshot_evaluator.get_adapter(snapshot.model_gateway)
    extra = {"parent_intervals": parent_intervals} if _SIGNALS_SEE_PARENT_INTERVALS else {}
    return ExecutionContext(
        adapter,
        snapshots,
        index,
        default_dialect=adapter.dialect,
        default_catalog=ctx.default_catalog,
        **extra,
    )


def due_intervals(
    ctx: Context, snapshots: dict[str, Any], index: DeployabilityIndex
) -> dict[str, list[Interval]]:
    """What SQLMesh itself would run now: missing intervals, by model.

    Follows what `sqlmesh run` does with signals. A model's intervals are due
    only where its signals report them ready, and an interval a model is
    holding back is held back for everything downstream of it as well:
    without that, a model would run before the data it reads has arrived,
    find nothing, and be recorded as complete. A signal that cannot be
    evaluated counts as "not ready" for all of its model's intervals.
    """
    missing = {
        str(snapshot.name): [(int(low), int(high)) for low, high in intervals]
        for snapshot, intervals in missing_intervals(
            snapshots.values(), deployability_index=index
        ).items()
    }

    parents = {
        name: [str(p.name) for p in snapshot.parents if str(p.name) in snapshots]
        for name, snapshot in snapshots.items()
    }
    due: dict[str, list[Interval]] = {}
    held_back: dict[str, set[Interval]] = {}

    for name in TopologicalSorter(parents).static_order():
        snapshot = snapshots[name]
        intervals = missing.get(name, [])
        held: set[Interval] = set()

        if intervals and snapshot.is_model and snapshot.model.signals:
            # Built outside the try below: only the signal's own code may fail
            # quietly. A mistake here must not look like "not ready" forever.
            signal_context = _signal_context(
                ctx,
                snapshots,
                index,
                snapshot,
                parent_intervals=[
                    interval
                    for parent in parents[name]
                    if not snapshots[parent].is_external
                    for interval in due.get(parent, [])
                ],
            )
            try:
                ready = snapshot.check_ready_intervals(intervals, signal_context)
                ready = [(int(low), int(high)) for low, high in ready]
            except Exception:
                logger.warning(
                    "Could not evaluate the signals of %s; treating its intervals as "
                    "not ready this cycle",
                    snapshot.name,
                    exc_info=True,
                )
                ready = []
            held = set(intervals) - set(ready)
            intervals = ready

        for parent in parents[name]:
            held |= held_back.get(parent, set())
        held_back[name] = held

        if intervals and held:
            intervals = _clear_of(intervals, held, in_order=bool(snapshot.depends_on_past))
        if intervals:
            due[name] = intervals
    return due


def interval_is_recorded(
    ctx: Context, env, model_fqn: str, start_ms: int, end_ms: int
) -> bool:
    """Whether the environment's current version of the model has this interval."""
    info = environment_member(env, model_fqn)
    if info is None:
        return False
    if env.name == c.PROD:
        snapshot = ctx.state_sync.get_snapshots([info.snapshot_id]).get(info.snapshot_id)
        everything_counts = DeployabilityIndex.all_deployable()
        intervals = recorded_intervals(snapshot, everything_counts) if snapshot else []
    else:
        # Whether a snapshot is a preview depends on the whole environment.
        snapshots = environment_snapshots(ctx, env)
        snapshot = snapshots.get(model_fqn)
        intervals = (
            recorded_intervals(snapshot, deployability(env, snapshots)) if snapshot else []
        )
    return any(low <= start_ms and end_ms <= high for low, high in intervals)


# ---------------------------------------------------------------------------
# Snapshots
# ---------------------------------------------------------------------------


def snapshot_version(snapshot_or_info) -> str:
    """Changes whenever the model's definition does, directly or through
    anything it reads. Works for full snapshots and for environment entries."""
    return str(snapshot_or_info.snapshot_id.identifier)


def is_view_model(snapshot) -> bool:
    return snapshot.is_view and not snapshot.is_materialized_view


def model_start_ms(snapshot, snapshots, relative_to_ms: int | None = None) -> int:
    """Where SQLMesh considers the model's history to begin.

    The model's own `start` if it has one, otherwise the earliest start of
    what it reads (found through `snapshots`), otherwise one interval before
    `relative_to_ms` (or now). This is SQLMesh's own rule, used unchanged:
    it decides what a run may execute, so planning has to agree with it.
    """
    return int(
        to_timestamp(
            start_date(
                snapshot,
                snapshots.values() if isinstance(snapshots, dict) else snapshots,
                relative_to=relative_to_ms,
            )
        )
    )


def interval_unit_ms(snapshot) -> int:
    return int(snapshot.node.interval_unit.milliseconds)


def allows_partial_intervals(snapshot) -> bool:
    return bool(snapshot.is_model and snapshot.model.allow_partials)


def fills_intervals_independently(snapshot) -> bool:
    """Whether each interval of the model can be filled on its own, in any order.

    True only for time-partitioned incremental models that neither read their
    own earlier output nor re-process earlier intervals (lookback). Everything
    else is one piece of work however many intervals are due: a full refresh
    rebuilds the whole table once, a model that depends on its past must
    process its intervals in order, and a model with a lookback window only
    re-reads that window when it is run together with the newest interval.
    """
    if not snapshot.is_incremental_by_time_range or snapshot.depends_on_past:
        return False
    return not (snapshot.is_model and snapshot.model.lookback)
