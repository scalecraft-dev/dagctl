"""Lease-based leader election for the dagctl daemon.

Uses the Kubernetes coordination.k8s.io/v1 Lease API to implement
distributed leader election with CAS-safe acquire and periodic renewal.

Usage::

    elector = LeaderElector(namespace="dagctl-system")
    elector.on_started_leading(lambda: print("I am leader"))
    elector.on_stopped_leading(lambda: print("Lost leadership"))
    elector.start()
    # ... daemon work ...
    elector.stop()
"""

import logging
import os
import socket
import threading
import time
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

try:
    from kubernetes import client as k8s_client
    from kubernetes.client.rest import ApiException
except ImportError as _e:
    raise ImportError(
        "Leader election requires the kubernetes package. "
        "Install with: pip install 'dagctl[k8s]'"
    ) from _e

logger = logging.getLogger(__name__)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _default_identity() -> str:
    hostname = socket.gethostname()
    pid = os.getpid()
    return f"{hostname}-{pid}"


class LeaderElector:
    """Lease-based leader election using the Kubernetes Coordination API.

    Protocol summary:
    1. Attempt to create the Lease. Success -> leader.
    2. On 409 Conflict, read existing Lease.
    3. If Lease is not expired, sleep and retry.
    4. If Lease is expired, replace it using the captured resourceVersion (CAS).
       409 on replace -> lost race, retry.
    5. While leading, renew every ``renew_deadline`` seconds.
    6. On renewal failure, yield leadership and fire on_stopped_leading callbacks.
    7. stop() clears holderIdentity best-effort and shuts down the renewal thread.
    """

    def __init__(
        self,
        namespace: str,
        lease_name: str = "dagctl-daemon-leader",
        lease_duration: int = 30,
        renew_deadline: int = 20,
        retry_period: int = 5,
        identity: str | None = None,
    ) -> None:
        self._namespace = namespace
        self._lease_name = lease_name
        self._lease_duration = lease_duration
        self._renew_deadline = renew_deadline
        self._retry_period = retry_period
        self._identity = identity or _default_identity()

        self._is_leader = threading.Event()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

        self._started_leading_callbacks: list[Callable[[], Any]] = []
        self._stopped_leading_callbacks: list[Callable[[], Any]] = []

        self._coord_api = k8s_client.CoordinationV1Api()

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Start the background lease acquisition and renewal thread."""
        if self._thread is not None and self._thread.is_alive():
            logger.warning("LeaderElector.start() called but thread already running")
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="dagctl-leader-elector",
            daemon=True,
        )
        self._thread.start()
        logger.debug("LeaderElector started (identity=%s)", self._identity)

    def stop(self) -> None:
        """Release the lease (best-effort) and stop the renewal thread."""
        self._stop_event.set()
        if self._is_leader.is_set():
            self._release_lease()
        self._is_leader.clear()
        if self._thread is not None:
            self._thread.join(timeout=self._retry_period + 2)
            self._thread = None
        logger.debug("LeaderElector stopped (identity=%s)", self._identity)

    @property
    def is_leader(self) -> bool:
        """True if this instance currently holds the lease."""
        return self._is_leader.is_set()

    def on_started_leading(self, callback: Callable[[], Any]) -> None:
        """Register a callback to fire when leadership is acquired."""
        self._started_leading_callbacks.append(callback)

    def on_stopped_leading(self, callback: Callable[[], Any]) -> None:
        """Register a callback to fire when leadership is lost."""
        self._stopped_leading_callbacks.append(callback)

    # ------------------------------------------------------------------
    # Internal loop
    # ------------------------------------------------------------------

    def _run(self) -> None:
        """Main election loop — runs on the background thread."""
        while not self._stop_event.is_set():
            if self._is_leader.is_set():
                self._renew_loop()
            else:
                self._acquire_loop()

    def _acquire_loop(self) -> None:
        """Try to acquire the lease. Returns after one attempt (success or sleep)."""
        # Step 1: try to create the Lease unconditionally.
        if self._try_create():
            self._become_leader()
            return

        if self._stop_event.is_set():
            return

        # Step 2: read existing Lease.
        try:
            lease = self._coord_api.read_namespaced_lease(
                name=self._lease_name, namespace=self._namespace
            )
        except ApiException as exc:
            if exc.status == 404:
                # Deleted between our create attempt and here — loop will retry.
                logger.debug("Lease disappeared during read, will retry")
                return
            logger.warning("Failed to read Lease: %s", exc, exc_info=True)
            time.sleep(self._retry_period)
            return

        resource_version: str = lease.metadata.resource_version

        # Step 3: check expiry.
        if not self._is_expired(lease):
            logger.debug(
                "Lease held by %s, not expired — sleeping %ds",
                lease.spec.holder_identity,
                self._retry_period,
            )
            time.sleep(self._retry_period)
            return

        # Step 4: CAS acquire.
        if self._try_acquire(resource_version):
            self._become_leader()

    def _renew_loop(self) -> None:
        """Renew the lease repeatedly until stop() is called or renewal fails."""
        while self._is_leader.is_set() and not self._stop_event.is_set():
            if not self._try_renew():
                logger.warning(
                    "Lease renewal failed for %s — yielding leadership", self._identity
                )
                self._yield_leadership()
                return
            time.sleep(self._renew_deadline)
            if self._stop_event.is_set():
                break

    # ------------------------------------------------------------------
    # Lease operations
    # ------------------------------------------------------------------

    def _build_lease(self, resource_version: str | None = None) -> k8s_client.V1Lease:
        now = _utcnow()
        meta = k8s_client.V1ObjectMeta(
            name=self._lease_name,
            namespace=self._namespace,
        )
        if resource_version is not None:
            meta.resource_version = resource_version

        spec = k8s_client.V1LeaseSpec(
            holder_identity=self._identity,
            lease_duration_seconds=self._lease_duration,
            renew_time=now,
        )
        return k8s_client.V1Lease(metadata=meta, spec=spec)

    def _try_create(self) -> bool:
        """Attempt to create the Lease. Returns True on success, False on 409."""
        lease = self._build_lease()
        try:
            self._coord_api.create_namespaced_lease(
                namespace=self._namespace, body=lease
            )
            logger.info("Created new Lease — identity=%s", self._identity)
            return True
        except ApiException as exc:
            if exc.status == 409:
                return False
            logger.warning("Unexpected error creating Lease: %s", exc, exc_info=True)
            time.sleep(self._retry_period)
            return False

    def _try_acquire(self, resource_version: str) -> bool:
        """CAS-replace the expired Lease. Returns True if we won, False on 409."""
        lease = self._build_lease(resource_version=resource_version)
        try:
            self._coord_api.replace_namespaced_lease(
                name=self._lease_name, namespace=self._namespace, body=lease
            )
            logger.info(
                "Acquired expired Lease — identity=%s resourceVersion=%s",
                self._identity,
                resource_version,
            )
            return True
        except ApiException as exc:
            if exc.status == 409:
                logger.debug("CAS acquire lost race for Lease — another instance won")
                return False
            logger.warning("Unexpected error acquiring Lease: %s", exc, exc_info=True)
            time.sleep(self._retry_period)
            return False

    def _try_renew(self) -> bool:
        """Renew the Lease by replacing it with an updated renewTime.

        Reads the current resourceVersion first to satisfy the CAS requirement.
        Returns True on success, False if we lost the lease or hit an error.
        """
        try:
            current = self._coord_api.read_namespaced_lease(
                name=self._lease_name, namespace=self._namespace
            )
        except ApiException as exc:
            logger.warning("Failed to read Lease for renewal: %s", exc, exc_info=True)
            return False

        # Sanity check — make sure we still own the Lease.
        if current.spec.holder_identity != self._identity:
            logger.warning(
                "Lease now held by %s, not us (%s) — yielding",
                current.spec.holder_identity,
                self._identity,
            )
            return False

        resource_version = current.metadata.resource_version
        lease = self._build_lease(resource_version=resource_version)
        try:
            self._coord_api.replace_namespaced_lease(
                name=self._lease_name, namespace=self._namespace, body=lease
            )
            logger.debug("Renewed Lease (identity=%s)", self._identity)
            return True
        except ApiException as exc:
            if exc.status == 409:
                logger.warning("Lease renewal got 409 — lost leadership")
                return False
            logger.warning("Unexpected error renewing Lease: %s", exc, exc_info=True)
            return False

    def _release_lease(self) -> None:
        """Best-effort: clear holderIdentity so the next candidate can acquire immediately."""
        try:
            current = self._coord_api.read_namespaced_lease(
                name=self._lease_name, namespace=self._namespace
            )
            resource_version = current.metadata.resource_version

            meta = k8s_client.V1ObjectMeta(
                name=self._lease_name,
                namespace=self._namespace,
                resource_version=resource_version,
            )
            spec = k8s_client.V1LeaseSpec(
                holder_identity=None,
                lease_duration_seconds=None,
                renew_time=None,
            )
            body = k8s_client.V1Lease(metadata=meta, spec=spec)
            self._coord_api.replace_namespaced_lease(
                name=self._lease_name, namespace=self._namespace, body=body
            )
            logger.info("Released Lease (identity=%s)", self._identity)
        except ApiException as exc:
            # Best-effort — if it fails, the lease will expire naturally.
            logger.debug("Could not release Lease (best-effort, ignoring): %s", exc)

    # ------------------------------------------------------------------
    # State transitions
    # ------------------------------------------------------------------

    def _become_leader(self) -> None:
        self._is_leader.set()
        logger.info("Leadership acquired (identity=%s)", self._identity)
        for cb in self._started_leading_callbacks:
            try:
                cb()
            except Exception:
                logger.warning("on_started_leading callback raised", exc_info=True)

    def _yield_leadership(self) -> None:
        self._is_leader.clear()
        logger.info("Leadership lost (identity=%s)", self._identity)
        for cb in self._stopped_leading_callbacks:
            try:
                cb()
            except Exception:
                logger.warning("on_stopped_leading callback raised", exc_info=True)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _is_expired(self, lease: k8s_client.V1Lease) -> bool:
        """Return True if the Lease's renewTime + leaseDuration is in the past."""
        spec = lease.spec
        if spec is None or spec.renew_time is None:
            # No renew time recorded — treat as expired so we can take it.
            return True

        renew_time: datetime = spec.renew_time
        # Ensure timezone-aware for comparison.
        if renew_time.tzinfo is None:
            renew_time = renew_time.replace(tzinfo=timezone.utc)

        duration = spec.lease_duration_seconds or self._lease_duration
        expiry = renew_time.timestamp() + duration
        return _utcnow().timestamp() >= expiry
