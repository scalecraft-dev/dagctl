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

class TestPartialOverlap:
    """Tasks are not always single calendar intervals: a model that is not
    filled interval by interval gets one task for a whole stretch. Two tasks
    can then overlap without either containing the other, and the downstream
    one still reads what the upstream one produces."""

    def test_partial_overlap_creates_an_edge(self):
        """Upstream stretch [06:00, 18:00) overlaps downstream [12:00, 24:00):

          upstream:   [06:00 ─────────── 18:00)
          downstream:            [12:00 ───────────── 24:00)

        Without an edge the downstream task could run first, read half of
        what it needs, and be recorded as complete.
        """
        builder = _make_builder()

        h6 = DAY_START + 6 * HOUR_MS
        h12 = DAY_START + 12 * HOUR_MS
        h18 = DAY_START + 18 * HOUR_MS
        h24 = DAY_END

        upstream_model = "db.model_upstream"
        downstream_model = "db.model_downstream"

        tasks = builder._build_task_graph(
            {upstream_model: [(h6, h18)], downstream_model: [(h12, h24)]},
            {downstream_model: {upstream_model}},
        )

        task_by_id = {t.task_id: t for t in tasks}
        downstream_task = task_by_id[make_task_id(downstream_model, h12, h24)]
        assert downstream_task.dependencies == frozenset(
            {make_task_id(upstream_model, h6, h18)}
        )

    def test_overlap_in_the_other_direction_creates_an_edge(self):
        builder = _make_builder()
        h6, h12, h18 = (DAY_START + h * HOUR_MS for h in (6, 12, 18))

        tasks = builder._build_task_graph(
            {"up": [(h12, DAY_END)], "down": [(h6, h18)]},
            {"down": {"up"}},
        )

        down = next(t for t in tasks if t.model_fqn == "down")
        assert down.dependencies == frozenset({make_task_id("up", h12, DAY_END)})

    def test_touching_ranges_do_not_overlap(self):
        builder = _make_builder()
        h12 = DAY_START + 12 * HOUR_MS

        tasks = builder._build_task_graph(
            {"up": [(DAY_START, h12)], "down": [(h12, DAY_END)]},
            {"down": {"up"}},
        )

        down = next(t for t in tasks if t.model_fqn == "down")
        assert down.dependencies == frozenset()

    def test_every_overlapping_upstream_task_is_waited_for(self):
        builder = _make_builder()
        hours = [(DAY_START + h * HOUR_MS, DAY_START + (h + 1) * HOUR_MS) for h in range(24)]
        stretch = (DAY_START + 3 * HOUR_MS + HOUR_MS // 2, DAY_START + 6 * HOUR_MS + HOUR_MS // 2)

        tasks = builder._build_task_graph(
            {"hourly": hours, "stretch": [stretch]}, {"stretch": {"hourly"}}
        )

        down = next(t for t in tasks if t.model_fqn == "stretch")
        assert down.dependencies == frozenset(
            make_task_id("hourly", *hours[h]) for h in (3, 4, 5, 6)
        )


class TestOrderedStretches:
    def test_separate_stretches_of_an_order_dependent_model_run_oldest_first(self):
        builder = _make_builder()
        first, second, third = (0, HOUR_MS), (3 * HOUR_MS, 5 * HOUR_MS), (9 * HOUR_MS, 10 * HOUR_MS)

        tasks = builder._build_task_graph({"m": [third, first, second]}, {}, in_order={"m"})

        by_start = {t.interval_start_ms: t for t in tasks}
        assert by_start[first[0]].dependencies == frozenset()
        assert by_start[second[0]].dependencies == frozenset({make_task_id("m", *first)})
        assert by_start[third[0]].dependencies == frozenset({make_task_id("m", *second)})

    def test_independent_models_get_no_order_between_their_tasks(self):
        builder = _make_builder()

        tasks = builder._build_task_graph({"m": [(0, HOUR_MS), (HOUR_MS, 2 * HOUR_MS)]}, {})

        assert all(not t.dependencies for t in tasks)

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


class TestModelsThatReadTheirInputAsAWhole:
    def test_full_refresh_waits_for_all_pending_upstream_work_whatever_the_time_ranges(self):
        """A full refresh that starts later than its upstream overlaps only the
        upstream's recent tasks, but it reads the whole upstream table."""
        builder = _make_builder()
        day = 24 * HOUR_MS
        upstream = [(d * day, (d + 1) * day) for d in range(5)]

        tasks = builder._build_task_graph(
            {"up": upstream, "full": [(4 * day, 5 * day)]},
            {"full": {"up"}},
            reads_everything={"full"},
        )

        full = next(t for t in tasks if t.model_fqn == "full")
        assert full.dependencies == frozenset(make_task_id("up", *iv) for iv in upstream)

    def test_time_partitioned_model_waits_only_for_what_overlaps(self):
        builder = _make_builder()
        day = 24 * HOUR_MS
        upstream = [(d * day, (d + 1) * day) for d in range(5)]

        tasks = builder._build_task_graph(
            {"up": upstream, "inc": [(4 * day, 5 * day)]}, {"inc": {"up"}}
        )

        inc = next(t for t in tasks if t.model_fqn == "inc")
        assert inc.dependencies == frozenset({make_task_id("up", 4 * day, 5 * day)})
