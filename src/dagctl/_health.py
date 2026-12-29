"""Health check HTTP server for the dagctl daemon.

Exposes /healthz (liveness) and /readyz (readiness) endpoints for Kubernetes
probe consumption. Runs on a daemon thread so it never blocks shutdown.
"""

import json
import logging
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

logger = logging.getLogger(__name__)

_JSON_OK = json.dumps({"status": "ok"}).encode()
_JSON_NOT_LIVE = json.dumps({"status": "not_live"}).encode()
_JSON_NOT_READY = json.dumps({"status": "not_ready"}).encode()
_JSON_NOT_FOUND = json.dumps({"status": "not_found"}).encode()


@dataclass
class HealthState:
    _lock: threading.Lock = field(default_factory=threading.Lock)
    is_leader: bool = False
    last_heartbeat_at: float | None = None  # monotonic time
    first_cycle_completed: bool = False
    poll_interval_seconds: int = 60
    startup_time: float = field(default_factory=time.monotonic)
    startup_grace_seconds: float = 150  # 5 × default lease_duration
    # Longest silence tolerated once the daemon has reported in. Loading a
    # project and checking its intervals happens in one uninterruptible call,
    # so this must cover the slowest such call, not just a poll interval.
    liveness_timeout_seconds: float = 0

    def set_leader(self, value: bool) -> None:
        with self._lock:
            self.is_leader = value

    def update_heartbeat(self) -> None:
        with self._lock:
            self.last_heartbeat_at = time.monotonic()
            self.first_cycle_completed = True

    def touch(self) -> None:
        """Record that the main loop is making progress (not a finished cycle)."""
        with self._lock:
            self.last_heartbeat_at = time.monotonic()

    def is_live(self) -> bool:
        with self._lock:
            now = time.monotonic()
            if self.last_heartbeat_at is None:
                grace = max(self.startup_grace_seconds, self.liveness_timeout_seconds)
                return (now - self.startup_time) < grace
            window = max(2 * self.poll_interval_seconds, self.liveness_timeout_seconds)
            return (now - self.last_heartbeat_at) < window

    def is_ready(self) -> bool:
        with self._lock:
            return self.is_leader and self.first_cycle_completed


def _make_handler(state: HealthState) -> type:
    """Return a request handler class closed over the given HealthState."""

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/healthz":
                alive = state.is_live()
                code = 200 if alive else 503
                body = _JSON_OK if alive else _JSON_NOT_LIVE
            elif self.path == "/readyz":
                ready = state.is_ready()
                code = 200 if ready else 503
                body = _JSON_OK if ready else _JSON_NOT_READY
            else:
                code = 404
                body = _JSON_NOT_FOUND

            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt: str, *args: object) -> None:  # noqa: N802
            # Suppress default stderr logging — use our logger instead so
            # log level / formatting is consistent with the rest of the daemon.
            logger.debug("health: " + fmt, *args)

    return _Handler


class HealthServer:
    def __init__(self, port: int, state: HealthState) -> None:
        self._port = port
        self._state = state
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        """Start ThreadingHTTPServer on a daemon thread."""
        try:
            handler_cls = _make_handler(self._state)
            server = ThreadingHTTPServer(("0.0.0.0", self._port), handler_cls)
            # Prevent slow-client DoS — each connection has a hard timeout.
            server.socket.settimeout(5)
            self._server = server
        except OSError as exc:
            logger.error(
                "health server: failed to bind on port %d: %s — "
                "continuing without health endpoints",
                self._port,
                exc,
            )
            return

        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="health-server",
            daemon=True,
        )
        self._thread.start()
        logger.info("health server: listening on 0.0.0.0:%d", self._port)

    def stop(self, timeout: float = 5.0) -> None:
        """Shutdown the server with a timeout guard."""
        if self._server is None:
            return
        # shutdown() blocks until serve_forever() returns; call from this
        # (non-daemon) thread so the join below has something to wait for.
        self._server.shutdown()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            if self._thread.is_alive():
                logger.warning(
                    "health server: thread did not stop within %.1f s", timeout
                )
        logger.debug("health server: stopped")
