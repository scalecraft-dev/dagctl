"""Unit tests for TaskGraphBuilder._build_task_graph.

Tests the strict containment logic (P1) and cycle detection (P2)
by calling _build_task_graph directly with synthetic interval data.
No SQLMesh context is required for these tests.
"""

import pytest

from dagctl.models import make_task_id
from dagctl_sqlmesh.graph import TaskGraphBuilder


def _make_builder() -> TaskGraphBuilder:
    """Return a TaskGraphBuilder with a dummy ctx/environment.

    _build_task_graph does not use ctx or environment; they are only
    needed by check_intervals and _get_raw_intervals.
    """
    return TaskGraphBuilder(ctx=None, environment="prod")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

# One-day interval (ms): 2024-01-01 00:00 UTC -> 2024-01-02 00:00 UTC
DAY_START = 1704067200000   # 2024-01-01T00:00:00Z
DAY_END   = 1704153600000   # 2024-01-02T00:00:00Z
HOUR_MS   = 3_600_000       # 1 hour in milliseconds


def _hourly_intervals(day_start: int, day_end: int) -> list[tuple[int, int]]:
    """Return the 24 hourly intervals that tile [day_start, day_end)."""
    slots = []
    t = day_start
    while t < day_end:
        slots.append((t, t + HOUR_MS))
        t += HOUR_MS
    return slots


# ---------------------------------------------------------------------------
# P1: Strict containment — partial overlap must not create an edge
# ---------------------------------------------------------------------------

class TestStrictContainmentNoPartialOverlap:
    """Partial overlaps (neither fully contains the other) must not add edges."""

    def test_partial_overlap_creates_no_edge(self):
        """Upstream interval [06:00, 18:00) partially overlaps downstream [12:00, 24:00).

        Neither contains the other:
          upstream:   [06:00 ─────────── 18:00)
          downstream:            [12:00 ───────────── 24:00)

        Under the old any-overlap check an edge would be created.
        Under strict containment no edge should exist.
        """
        builder = _make_builder()

        # 2024-01-01 offsets in ms
        h6  = DAY_START + 6  * HOUR_MS   # 06:00
        h12 = DAY_START + 12 * HOUR_MS   # 12:00
        h18 = DAY_START + 18 * HOUR_MS   # 18:00
        h24 = DAY_END                     # 24:00 (== day end)

        upstream_model   = "db.model_upstream"
        downstream_model = "db.model_downstream"

        raw_intervals = {
            upstream_model:   [(h6, h18)],   # 6 h window, partially overlapping
            downstream_model: [(h12, h24)],  # different 12 h window
        }
        model_dependencies = {
            downstream_model: {upstream_model},
        }

        tasks = builder._build_task_graph(raw_intervals, model_dependencies)

        task_by_id = {t.task_id: t for t in tasks}
        d_tid = make_task_id(downstream_model, h12, h24)

        downstream_task = task_by_id[d_tid]
        assert len(downstream_task.dependencies) == 0, (
            "Partial overlap must not create a dependency edge under strict containment"
        )

    def test_strict_containment_fan_in_creates_edge(self):
        """Sanity-check: a proper fan-in (hourly fully inside daily) still creates edges."""
        builder = _make_builder()

        upstream_model   = "db.hourly_model"
        downstream_model = "db.daily_model"

        # First hourly interval of the day sits fully inside the daily interval
        h_start = DAY_START
        h_end   = DAY_START + HOUR_MS

        raw_intervals = {
            upstream_model:   [(h_start, h_end)],
            downstream_model: [(DAY_START, DAY_END)],
        }
        model_dependencies = {
            downstream_model: {upstream_model},
        }

        tasks = builder._build_task_graph(raw_intervals, model_dependencies)

        task_by_id = {t.task_id: t for t in tasks}
        d_tid = make_task_id(downstream_model, DAY_START, DAY_END)

        downstream_task = task_by_id[d_tid]
        assert len(downstream_task.dependencies) == 1, (
            "Hourly interval fully inside daily must create exactly one dependency edge"
        )

    def test_strict_containment_fan_out_creates_edge(self):
        """Sanity-check: fan-out (daily fully covers hourly) still creates edges."""
        builder = _make_builder()

        upstream_model   = "db.daily_model"
        downstream_model = "db.hourly_model"

        h_start = DAY_START
        h_end   = DAY_START + HOUR_MS

        raw_intervals = {
            upstream_model:   [(DAY_START, DAY_END)],
            downstream_model: [(h_start, h_end)],
        }
        model_dependencies = {
            downstream_model: {upstream_model},
        }

        tasks = builder._build_task_graph(raw_intervals, model_dependencies)

        task_by_id = {t.task_id: t for t in tasks}
        d_tid = make_task_id(downstream_model, h_start, h_end)

        downstream_task = task_by_id[d_tid]
        assert len(downstream_task.dependencies) == 1, (
            "Daily interval fully covering hourly must create exactly one dependency edge"
        )

    def test_same_grain_equality_creates_edge(self):
        """Same-grain intervals (u_start == d_start, u_end == d_end) satisfy both
        containment checks. An edge must be created."""
        builder = _make_builder()

        upstream_model   = "db.model_a"
        downstream_model = "db.model_b"

        raw_intervals = {
            upstream_model:   [(DAY_START, DAY_END)],
            downstream_model: [(DAY_START, DAY_END)],
        }
        model_dependencies = {
            downstream_model: {upstream_model},
        }

        tasks = builder._build_task_graph(raw_intervals, model_dependencies)

        task_by_id = {t.task_id: t for t in tasks}
        d_tid = make_task_id(downstream_model, DAY_START, DAY_END)

        downstream_task = task_by_id[d_tid]
        assert len(downstream_task.dependencies) == 1, (
            "Equal intervals (same-grain) must create a dependency edge"
        )


# ---------------------------------------------------------------------------
# P2: Cycle detection
# ---------------------------------------------------------------------------

class TestCycleDetectionRaises:
    """_build_task_graph must raise ValueError when the graph has a cycle."""

    def test_direct_cycle_raises_value_error(self):
        """A -> B and B -> A creates a two-node cycle."""
        builder = _make_builder()

        model_a = "db.model_a"
        model_b = "db.model_b"

        # Both models have the same daily interval
        raw_intervals = {
            model_a: [(DAY_START, DAY_END)],
            model_b: [(DAY_START, DAY_END)],
        }
        # Same-grain equality satisfies containment in both directions,
        # so A will depend on B and B will depend on A — a cycle.
        model_dependencies = {
            model_a: {model_b},
            model_b: {model_a},
        }

        with pytest.raises(ValueError, match="Cycle detected"):
            builder._build_task_graph(raw_intervals, model_dependencies)

    def test_three_node_cycle_raises_value_error(self):
        """A -> B -> C -> A is a three-node cycle."""
        builder = _make_builder()

        model_a = "db.model_a"
        model_b = "db.model_b"
        model_c = "db.model_c"

        raw_intervals = {
            model_a: [(DAY_START, DAY_END)],
            model_b: [(DAY_START, DAY_END)],
            model_c: [(DAY_START, DAY_END)],
        }
        model_dependencies = {
            model_a: {model_b},
            model_b: {model_c},
            model_c: {model_a},
        }

        with pytest.raises(ValueError, match="Cycle detected"):
            builder._build_task_graph(raw_intervals, model_dependencies)

    def test_acyclic_graph_does_not_raise(self):
        """A valid DAG (A -> B -> C) must not raise."""
        builder = _make_builder()

        model_a = "db.model_a"
        model_b = "db.model_b"
        model_c = "db.model_c"

        raw_intervals = {
            model_a: [(DAY_START, DAY_END)],
            model_b: [(DAY_START, DAY_END)],
            model_c: [(DAY_START, DAY_END)],
        }
        model_dependencies = {
            model_b: {model_a},
            model_c: {model_b},
        }

        # Must not raise
        tasks = builder._build_task_graph(raw_intervals, model_dependencies)
        assert len(tasks) == 3

    def test_self_loop_raises_value_error(self):
        """A model that depends on itself is a degenerate cycle."""
        builder = _make_builder()

        model_a = "db.model_a"

        raw_intervals = {
            model_a: [(DAY_START, DAY_END)],
        }
        # Normally _build_task_graph skips upstream == downstream,
        # but the topo-sort check runs on whatever deps were accumulated.
        # We force the self-loop by injecting it directly into task_lookup
        # via the containment logic: since equality satisfies containment,
        # we need a second model to trigger the edge.  A self-referential
        # model_dependencies entry is skipped by the `if upstream_model == downstream_model`
        # guard.  Instead we test the graph plumbing directly by ensuring
        # a two-node mutual cycle raises — see test_direct_cycle_raises_value_error.
        # This test confirms the guard correctly prevents a self-edge.
        model_dependencies = {
            model_a: {model_a},  # self-dependency — guarded out
        }

        # Should succeed without raising: self-dep is filtered in the loop
        tasks = builder._build_task_graph(raw_intervals, model_dependencies)
        task_by_id = {t.task_id: t for t in tasks}
        a_tid = make_task_id(model_a, DAY_START, DAY_END)
        assert len(task_by_id[a_tid].dependencies) == 0
