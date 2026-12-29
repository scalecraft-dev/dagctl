"""SQLMesh executor plugin for dagctl."""

import os

# SQLMesh parses models and snapshots with one process per CPU core it can
# see, which is every core of the node whatever a container's CPU limit, and
# each of those processes needs memory. A few hundred models on a large node
# is enough to exceed a pod's memory limit. dagctl's processes read one at a
# time unless told otherwise. (This must be set before SQLMesh is imported.)
os.environ.setdefault("MAX_FORK_WORKERS", "1")

from .executor import SQLMeshExecutor  # noqa: E402

__all__ = ["SQLMeshExecutor"]
