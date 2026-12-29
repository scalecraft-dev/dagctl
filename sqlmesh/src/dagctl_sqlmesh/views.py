"""Dependencies between the models that have work to do.

Everything here is read from the environment's snapshots in SQLMesh state,
never from the project files on disk. The scheduler and the workers run what
the environment says; the files in the image may be older or newer than the
plan that was last applied, and must not be able to change execution order.
"""

import logging
from collections.abc import Mapping
from typing import Any

from .sqlmesh_compat import is_view_model

logger = logging.getLogger(__name__)


def _is_passed_through(snapshot: Any) -> bool:
    """True for models that never run as tasks (plain views, embedded models).

    A model that reads one of these effectively reads what it reads, so
    dependencies are followed through it.
    """
    return is_view_model(snapshot) or snapshot.is_embedded


def compute_snapshot_dependencies(
    snapshots_by_name: Mapping[str, Any], candidates: set[str]
) -> dict[str, set[str]]:
    """For each candidate model, the candidate models it depends on.

    `snapshots_by_name` holds every snapshot of the environment; `candidates`
    are the models with missing intervals. A parent that is a candidate is a
    dependency. A parent that is a view or embedded model is looked through.
    Any other parent has nothing pending, so nothing needs to be waited for.
    """
    dependencies: dict[str, set[str]] = {}

    for name in candidates:
        resolved: set[str] = set()
        visited = {name}
        pending = [str(parent.name) for parent in snapshots_by_name[name].parents]

        while pending:
            parent_name = pending.pop()
            if parent_name in visited:
                continue
            visited.add(parent_name)

            if parent_name in candidates:
                resolved.add(parent_name)
                continue

            parent = snapshots_by_name.get(parent_name)
            if parent is not None and _is_passed_through(parent):
                pending.extend(str(p.name) for p in parent.parents)

        dependencies[name] = resolved

    return dependencies
