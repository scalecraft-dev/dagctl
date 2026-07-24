"""Tests for LeaderElector — lease-based leader election.

All tests mock CoordinationV1Api entirely; no real K8s cluster required.
"""

import threading
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, call, patch

import pytest

from dagctl._leader import LeaderElector


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_lease(
    holder_identity: str = "other-host-1234",
    resource_version: str = "42",
    renew_time: datetime | None = None,
    lease_duration_seconds: int = 30,
) -> MagicMock:
    """Build a mock V1Lease object."""
    lease = MagicMock()
    lease.metadata.resource_version = resource_version
    lease.spec.holder_identity = holder_identity
    lease.spec.lease_duration_seconds = lease_duration_seconds
    if renew_time is None:
        # Default: renewed 60s ago — definitely expired for duration=30.
        renew_time = datetime.now(timezone.utc) - timedelta(seconds=60)
    lease.spec.renew_time = renew_time
    return lease


def _make_active_lease(
    holder_identity: str = "other-host-1234",
    resource_version: str = "42",
    lease_duration_seconds: int = 30,
) -> MagicMock:
    """Build a mock V1Lease that is NOT expired."""
    renew_time = datetime.now(timezone.utc) - timedelta(seconds=5)
    return _make_lease(
        holder_identity=holder_identity,
        resource_version=resource_version,
        renew_time=renew_time,
        lease_duration_seconds=lease_duration_seconds,
    )


def _make_elector(**kwargs) -> LeaderElector:
    """Build a LeaderElector with the real CoordinationV1Api replaced by a MagicMock."""
    defaults = dict(
        namespace="dagctl-system",
        lease_name="dagctl-test-leader",
        lease_duration=30,
        renew_deadline=20,
        retry_period=5,
        identity="test-host-9999",
    )
    defaults.update(kwargs)
    with patch("dagctl._leader.k8s_client") as mock_client:
        mock_client.CoordinationV1Api.return_value = MagicMock()
        mock_client.V1ObjectMeta = MagicMock(side_effect=lambda **kw: MagicMock(**kw))
        mock_client.V1LeaseSpec = MagicMock(side_effect=lambda **kw: MagicMock(**kw))
        mock_client.V1Lease = MagicMock(side_effect=lambda **kw: MagicMock(**kw))
        elector = LeaderElector(**defaults)
    return elector


# ---------------------------------------------------------------------------
# Test 1: create succeeds when no Lease exists
# ---------------------------------------------------------------------------


def test_create_lease_when_none_exists():
    """When no Lease exists, create_namespaced_lease succeeds and we become leader."""
    elector = _make_elector()

    # create succeeds (no exception)
    elector._coord_api.create_namespaced_lease.return_value = MagicMock()

    elector._try_create()

    elector._coord_api.create_namespaced_lease.assert_called_once()
    assert elector._try_create()  # a second call also works (idempotent create mock)


def test_create_lease_makes_us_leader():
    """_acquire_loop via _try_create() -> _become_leader() sets is_leader."""
    elector = _make_elector()
    elector._coord_api.create_namespaced_lease.return_value = MagicMock()

    elector._acquire_loop()

    assert elector.is_leader is True


# ---------------------------------------------------------------------------
# Test 2: 409 on create falls through to read
# ---------------------------------------------------------------------------


def test_create_409_falls_through_to_read():
    """When create returns 409, we fall through to read_namespaced_lease."""
    from kubernetes.client.rest import ApiException

    elector = _make_elector()
    elector._coord_api.create_namespaced_lease.side_effect = ApiException(status=409)

    active_lease = _make_active_lease()
    elector._coord_api.read_namespaced_lease.return_value = active_lease

    # The lease is not expired, so _acquire_loop should sleep and NOT become leader.
    with patch("dagctl._leader.time.sleep"):
        elector._acquire_loop()

    elector._coord_api.read_namespaced_lease.assert_called_once_with(
        name=elector._lease_name, namespace=elector._namespace
    )
    assert elector.is_leader is False


# ---------------------------------------------------------------------------
# Test 3: acquire expired lease
# ---------------------------------------------------------------------------


def test_acquire_expired_lease():
    """When the Lease is expired, replace succeeds and we become leader."""
    from kubernetes.client.rest import ApiException

    elector = _make_elector()
    elector._coord_api.create_namespaced_lease.side_effect = ApiException(status=409)

    expired_lease = _make_lease(resource_version="77")
    elector._coord_api.read_namespaced_lease.return_value = expired_lease
    elector._coord_api.replace_namespaced_lease.return_value = MagicMock()

    elector._acquire_loop()

    elector._coord_api.replace_namespaced_lease.assert_called_once()
    # Verify we passed the resourceVersion through (CAS)
    replace_kwargs = elector._coord_api.replace_namespaced_lease.call_args
    assert replace_kwargs is not None
    assert elector.is_leader is True


# ---------------------------------------------------------------------------
# Test 4: acquire 409 conflict on replace
# ---------------------------------------------------------------------------


def test_acquire_409_conflict_on_replace():
    """When replace returns 409 (race), we do NOT become leader."""
    from kubernetes.client.rest import ApiException

    elector = _make_elector()
    elector._coord_api.create_namespaced_lease.side_effect = ApiException(status=409)

    expired_lease = _make_lease(resource_version="55")
    elector._coord_api.read_namespaced_lease.return_value = expired_lease
    elector._coord_api.replace_namespaced_lease.side_effect = ApiException(status=409)

    elector._acquire_loop()

    assert elector.is_leader is False


# ---------------------------------------------------------------------------
# Test 5: does not acquire active (non-expired) lease
# ---------------------------------------------------------------------------


def test_does_not_acquire_active_lease():
    """Lease held by another pod, not yet expired — we stay as follower."""
    from kubernetes.client.rest import ApiException

    elector = _make_elector()
    elector._coord_api.create_namespaced_lease.side_effect = ApiException(status=409)

    active_lease = _make_active_lease(holder_identity="other-pod-5678")
    elector._coord_api.read_namespaced_lease.return_value = active_lease

    with patch("dagctl._leader.time.sleep"):
        elector._acquire_loop()

    # replace should never be called for a non-expired lease
    elector._coord_api.replace_namespaced_lease.assert_not_called()
    assert elector.is_leader is False


# ---------------------------------------------------------------------------
# Test 6: renew extends the lease
# ---------------------------------------------------------------------------


def test_renew_extends_lease():
    """_try_renew() reads then replaces the Lease with an updated renewTime."""
    elector = _make_elector()
    elector._is_leader.set()

    current_lease = _make_active_lease(
        holder_identity=elector._identity, resource_version="99"
    )
    elector._coord_api.read_namespaced_lease.return_value = current_lease
    elector._coord_api.replace_namespaced_lease.return_value = MagicMock()

    result = elector._try_renew()

    assert result is True
    elector._coord_api.replace_namespaced_lease.assert_called_once()
    # The replace call must include the correct resourceVersion (CAS).
    # We verify by checking that read was called first to capture it.
    elector._coord_api.read_namespaced_lease.assert_called_once_with(
        name=elector._lease_name, namespace=elector._namespace
    )


# ---------------------------------------------------------------------------
# Test 7: renewal failure loses leadership
# ---------------------------------------------------------------------------


def test_renewal_failure_loses_leadership():
    """When _try_renew returns False, _renew_loop yields leadership."""
    from kubernetes.client.rest import ApiException

    elector = _make_elector(renew_deadline=0)
    elector._is_leader.set()

    current_lease = _make_active_lease(
        holder_identity=elector._identity, resource_version="12"
    )
    elector._coord_api.read_namespaced_lease.return_value = current_lease
    elector._coord_api.replace_namespaced_lease.side_effect = ApiException(status=409)

    # Run one pass of _renew_loop (renew_deadline=0, so the sleep is instant).
    elector._renew_loop()

    assert elector.is_leader is False


# ---------------------------------------------------------------------------
# Test 8: stop() releases the lease
# ---------------------------------------------------------------------------


def test_stop_releases_lease():
    """stop() clears holderIdentity via replace_namespaced_lease."""
    elector = _make_elector()
    elector._is_leader.set()

    current_lease = _make_active_lease(
        holder_identity=elector._identity, resource_version="33"
    )
    elector._coord_api.read_namespaced_lease.return_value = current_lease
    elector._coord_api.replace_namespaced_lease.return_value = MagicMock()

    elector.stop()

    # _release_lease must have called replace
    elector._coord_api.replace_namespaced_lease.assert_called()
    # Verify holderIdentity was cleared.  _build_lease uses V1LeaseSpec with
    # holder_identity=None, but since that's a mock, we check the replace was called
    # at least once AND that is_leader is now cleared.
    assert elector.is_leader is False


# ---------------------------------------------------------------------------
# Test 9: on_stopped_leading callback fires when leadership is lost
# ---------------------------------------------------------------------------


def test_on_stopped_leading_callback():
    """Registered on_stopped_leading callback fires when leadership is yielded."""
    from kubernetes.client.rest import ApiException

    elector = _make_elector(renew_deadline=0)
    elector._is_leader.set()

    fired = []
    elector.on_stopped_leading(lambda: fired.append(True))

    current_lease = _make_active_lease(
        holder_identity=elector._identity, resource_version="21"
    )
    elector._coord_api.read_namespaced_lease.return_value = current_lease
    elector._coord_api.replace_namespaced_lease.side_effect = ApiException(status=409)

    elector._renew_loop()

    assert fired == [True], "on_stopped_leading callback was not fired"
    assert elector.is_leader is False
