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


def clear_context_caches(ctx: Context) -> None:
    ctx.clear_caches()
    reset_state_sync(ctx)


def is_execution_failure(result) -> bool:
    return result.is_failure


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
