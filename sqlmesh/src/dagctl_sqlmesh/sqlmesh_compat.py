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


def environment_exists(ctx: Context, environment: str) -> bool:
    """Whether the environment is in state. False for a state store that has
    never been initialised (no plan has ever been applied)."""
    try:
        return ctx.state_sync.get_environment(environment) is not None
    except Exception:
        try:
            initialised = bool(ctx.state_sync.get_versions(validate=False).schema_version)
        except Exception:
            initialised = True
        if initialised:
            raise
        return False


def snapshot_version(snapshot) -> str:
    """Changes whenever the model's definition does."""
    return str(snapshot.identifier)


def check_intervals_for_environment(ctx: Context, environment: str) -> dict:
    return ctx.check_intervals(
        environment=environment,
        no_signals=True,
        select_models=[],
    )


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
