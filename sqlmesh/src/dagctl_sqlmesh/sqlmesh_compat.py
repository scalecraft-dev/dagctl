"""Thin wrappers around SQLMesh private API access.

All direct use of SQLMesh internals is isolated here so that version
upgrades only require changes in one place.
"""

import logging

from sqlmesh import Context
from sqlmesh.core.snapshot.definition import (
    compute_missing_intervals,
    expand_range,
    inclusive_exclusive,
)
from sqlmesh.utils.date import to_timestamp

logger = logging.getLogger(__name__)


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


def environment_readiness(ctx: Context, environment: str) -> str | None:
    """Why the environment cannot be scheduled against, or None if it can.

    A state store that has never been initialised (no plan has ever been
    applied) counts as the environment not existing.
    """
    try:
        env = ctx.state_sync.get_environment(environment)
    except Exception:
        try:
            initialised = bool(ctx.state_sync.get_versions(validate=False).schema_version)
        except Exception:
            initialised = True
        if initialised:
            raise
        env = None
    if env is None:
        return f"Environment '{environment}' does not exist in SQLMesh state."
    if not env.finalized_ts:
        return f"Environment '{environment}' is being changed by a plan."
    return None


def snapshot_version(snapshot) -> str:
    """Changes whenever the model's definition does."""
    return str(snapshot.identifier)


def check_intervals_for_environment(ctx: Context, environment: str) -> dict:
    return ctx.check_intervals(
        environment=environment,
        no_signals=True,
        select_models=[],
    )


def environment_snapshots(ctx: Context, environment: str) -> dict | None:
    """Every snapshot of the environment by name, or None if it does not exist."""
    env = ctx.state_sync.get_environment(environment)
    if env is None:
        return None
    return {
        str(snapshot.name): snapshot
        for snapshot in ctx.state_sync.get_snapshots(env.snapshots).values()
    }


def get_environment_state(ctx: Context, environment: str):
    return ctx.state_sync.get_environment(environment)


def is_view_model(snapshot) -> bool:
    return snapshot.is_view and not snapshot.is_materialized_view


def model_start_ms(snapshot) -> int | None:
    """The model's own start as an epoch timestamp, or None if it has none.

    Relative starts ("1 week ago") are evaluated now, as SQLMesh does when it
    decides what a run may execute.
    """
    start = snapshot.node.start
    return to_timestamp(start) if start else None


def fills_intervals_independently(snapshot) -> bool:
    """Whether each interval of the model can be filled on its own, in any order.

    True only for time-partitioned incremental models that do not read their
    own earlier output. Everything else is one piece of work however many
    intervals are due: a full refresh rebuilds the whole table once, and a
    model that depends on its past must process its intervals in order.
    """
    return bool(snapshot.is_incremental_by_time_range and not snapshot.depends_on_past)


def allows_partial_intervals(snapshot) -> bool:
    return bool(snapshot.is_model and snapshot.model.allow_partials)


def interval_is_recorded(
    ctx: Context, environment: str, model_fqn: str, start_ms: int, end_ms: int
) -> bool:
    """Whether the environment's current version of the model has this interval.

    Read from a fresh state connection: the interval may have been recorded
    by this process, by another worker, or by a plan.
    """
    reset_state_sync(ctx)
    env = ctx.state_sync.get_environment(environment)
    if env is None:
        return False
    info = next((s for s in env.snapshots if str(s.name) == model_fqn), None)
    if info is None:
        return False
    snapshot = ctx.state_sync.get_snapshots([info.snapshot_id]).get(info.snapshot_id)
    if snapshot is None:
        return False
    return any(low <= start_ms and end_ms <= high for low, high in snapshot.intervals)
