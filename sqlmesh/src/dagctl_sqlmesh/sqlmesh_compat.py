"""Thin wrappers around SQLMesh internals.

All direct use of SQLMesh internals is isolated here so that version
upgrades only require changes in one place.
"""

import logging
from typing import Any

from sqlmesh import Context
from sqlmesh.core import constants as c
from sqlmesh.core.snapshot import DeployabilityIndex
from sqlmesh.core.snapshot.definition import (
    compute_missing_intervals,
    expand_range,
    inclusive_exclusive,
    missing_intervals,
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


def due_intervals(
    ctx: Context, snapshots: dict[str, Any], index: DeployabilityIndex
) -> dict[str, list[Interval]]:
    """What SQLMesh itself would run now: missing intervals, by model.

    Uses the same computation as `sqlmesh run`, including whether each
    model's signals say its intervals are ready. A signal that cannot be
    evaluated holds back only its own model.
    """
    execution_context = None
    due: dict[str, list[Interval]] = {}
    for snapshot, intervals in missing_intervals(
        snapshots.values(), deployability_index=index
    ).items():
        if snapshot.is_model and snapshot.model.signals:
            if execution_context is None:
                execution_context = ctx.execution_context(
                    deployability_index=index, snapshots=snapshots
                )
            try:
                intervals = snapshot.check_ready_intervals(intervals, execution_context)
            except Exception:
                logger.warning(
                    "Could not evaluate the signals of %s; not planning it this cycle",
                    snapshot.name,
                    exc_info=True,
                )
                continue
        if intervals:
            due[str(snapshot.name)] = [(int(low), int(high)) for low, high in intervals]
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


def model_start_ms(snapshot) -> int | None:
    """The model's own start as an epoch timestamp, or None if it has none.

    Relative starts ("1 week ago") are evaluated now, as SQLMesh does when it
    decides what a run may execute.
    """
    start = snapshot.node.start
    return to_timestamp(start) if start else None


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
