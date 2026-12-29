"""Tests for dagctl._health — HealthState logic and HealthServer HTTP endpoints."""

import time
import urllib.request
import urllib.error

import pytest

from dagctl._health import HealthState, HealthServer


# ---------------------------------------------------------------------------
# HealthState unit tests (no HTTP server needed)
# ---------------------------------------------------------------------------


class TestLiveness:
    def test_healthz_200_when_healthy(self):
        """Recent heartbeat keeps the daemon live."""
        state = HealthState(poll_interval_seconds=60)
        # Simulate a heartbeat that just happened.
        state.last_heartbeat_at = time.monotonic()
        state.first_cycle_completed = True

        assert state.is_live() is True

    def test_healthz_503_when_stuck(self):
        """No heartbeat for more than 2× poll_interval means not live."""
        state = HealthState(poll_interval_seconds=60)
        # Backdate the heartbeat well past the 2× window.
        state.last_heartbeat_at = time.monotonic() - (3 * 60)
        state.first_cycle_completed = True

        assert state.is_live() is False

    def test_healthz_200_during_startup_grace(self):
        """No heartbeat yet, but within the startup grace window → live."""
        state = HealthState(startup_grace_seconds=150)
        # Startup just happened; no heartbeat recorded.
        state.startup_time = time.monotonic()
        assert state.last_heartbeat_at is None

        assert state.is_live() is True

    def test_healthz_503_past_startup_grace(self):
        """No heartbeat and startup grace has expired → not live."""
        state = HealthState(startup_grace_seconds=150)
        # Pretend we started 200 seconds ago (past the 150 s grace).
        state.startup_time = time.monotonic() - 200
        assert state.last_heartbeat_at is None

        assert state.is_live() is False


class TestReadiness:
    def test_readyz_200_when_leader_and_cycled(self):
        """Leader that has completed at least one cycle is ready."""
        state = HealthState()
        state.is_leader = True
        state.first_cycle_completed = True

        assert state.is_ready() is True

    def test_readyz_503_when_not_leader(self):
        """Non-leader is never ready, even if a cycle completed."""
        state = HealthState()
        state.is_leader = False
        state.first_cycle_completed = True

        assert state.is_ready() is False

    def test_readyz_503_before_first_cycle(self):
        """Leader that hasn't completed its first cycle is not ready."""
        state = HealthState()
        state.is_leader = True
        state.first_cycle_completed = False

        assert state.is_ready() is False


# ---------------------------------------------------------------------------
# HealthState.update_heartbeat integration
# ---------------------------------------------------------------------------


class TestUpdateHeartbeat:
    def test_update_heartbeat_sets_live_and_cycled(self):
        """update_heartbeat marks first_cycle_completed and is_live."""
        state = HealthState(poll_interval_seconds=60)
        assert state.last_heartbeat_at is None
        assert state.first_cycle_completed is False

        state.update_heartbeat()

        assert state.last_heartbeat_at is not None
        assert state.first_cycle_completed is True
        assert state.is_live() is True


# ---------------------------------------------------------------------------
# HealthServer integration tests — real HTTP over loopback
# ---------------------------------------------------------------------------


def _get(url: str) -> int:
    """Return the HTTP status code for a GET request, or raise on network error."""
    try:
        with urllib.request.urlopen(url, timeout=3) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code


def _start_server(state: HealthState) -> tuple[HealthServer, int]:
    """Start a HealthServer on a random OS-assigned port; return (server, port)."""
    # Port 0 asks the OS to pick a free port.
    srv = HealthServer(port=0, state=state)
    srv.start()
    # Retrieve the actual bound port from the server socket.
    assert srv._server is not None, "server failed to bind"
    port = srv._server.server_address[1]
    return srv, port


class TestHealthServerHTTP:
    def test_live_endpoint_returns_200_when_healthy(self):
        state = HealthState(poll_interval_seconds=60)
        state.last_heartbeat_at = time.monotonic()

        srv, port = _start_server(state)
        try:
            assert _get(f"http://127.0.0.1:{port}/healthz") == 200
        finally:
            srv.stop()

    def test_live_endpoint_returns_503_when_stuck(self):
        state = HealthState(poll_interval_seconds=60)
        # Expired heartbeat — 3× the poll window in the past.
        state.last_heartbeat_at = time.monotonic() - (3 * 60)

        srv, port = _start_server(state)
        try:
            assert _get(f"http://127.0.0.1:{port}/healthz") == 503
        finally:
            srv.stop()

    def test_ready_endpoint_returns_200_when_leader_and_cycled(self):
        state = HealthState()
        state.is_leader = True
        state.first_cycle_completed = True

        srv, port = _start_server(state)
        try:
            assert _get(f"http://127.0.0.1:{port}/readyz") == 200
        finally:
            srv.stop()

    def test_ready_endpoint_returns_503_when_not_ready(self):
        state = HealthState()
        state.is_leader = False

        srv, port = _start_server(state)
        try:
            assert _get(f"http://127.0.0.1:{port}/readyz") == 503
        finally:
            srv.stop()

    def test_unknown_path_returns_404(self):
        state = HealthState()

        srv, port = _start_server(state)
        try:
            assert _get(f"http://127.0.0.1:{port}/not-a-real-path") == 404
        finally:
            srv.stop()


class TestLivenessTimeout:
    """Liveness must tolerate one long, silent project load without a restart."""

    def test_startup_grace_is_at_least_the_liveness_timeout(self):
        state = HealthState(startup_grace_seconds=150, liveness_timeout_seconds=900)
        state.startup_time = time.monotonic() - 600

        assert state.is_live()

        state.startup_time = time.monotonic() - 901
        assert not state.is_live()

    def test_silence_after_progress_is_tolerated_up_to_the_timeout(self):
        state = HealthState(poll_interval_seconds=10, liveness_timeout_seconds=900)
        state.touch()
        state.last_heartbeat_at = time.monotonic() - 600

        assert state.is_live()

        state.last_heartbeat_at = time.monotonic() - 901
        assert not state.is_live()

    def test_touch_keeps_the_daemon_live_without_claiming_a_finished_cycle(self):
        state = HealthState(startup_grace_seconds=0)
        state.set_leader(True)
        assert not state.is_live()

        state.touch()

        assert state.is_live()
        assert not state.is_ready()

    def test_default_window_is_unchanged_without_a_timeout(self):
        state = HealthState(poll_interval_seconds=60)
        state.update_heartbeat()
        state.last_heartbeat_at = time.monotonic() - 125

        assert not state.is_live()
