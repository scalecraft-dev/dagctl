import importlib.metadata
from typing import Protocol, runtime_checkable

from .models import DAGInfo, IntervalTask, TaskResult


@runtime_checkable
class Executor(Protocol):
    def check_intervals(
        self, project_path: str, environment: str
    ) -> list[IntervalTask]: ...

    def execute(
        self, task: IntervalTask, project_path: str, environment: str
    ) -> TaskResult: ...

    def get_dag(self, project_path: str, environment: str) -> DAGInfo: ...


@runtime_checkable
class SupportsJanitor(Protocol):
    """Optional executor capability: clean up what the engine has expired.

    Separate from `Executor` so existing plugins stay valid. `dagctl janitor`
    reports plugins that do not implement it.
    """

    def run_janitor(self, project_path: str) -> None:
        """Remove expired environments and unreferenced physical objects.

        Must raise if the cleanup did not complete.
        """
        ...


@runtime_checkable
class SupportsApply(Protocol):
    """Optional executor capability: apply the project's changes to an environment."""

    def apply(
        self,
        project_path: str,
        environment: str,
        *,
        skip_backfill: bool = False,
        skip_tests: bool = False,
    ) -> str:
        """Make the environment match the project, without prompting.

        Does nothing if they already match. Returns a one-line summary of
        what was done. Must raise if the change could not be applied.
        """
        ...


class EnvironmentNotReadyError(Exception):
    """The target environment cannot be scheduled against right now.

    Either it does not exist yet (no plan has been applied), or a plan is in
    the middle of changing it. Raised by an executor's check_intervals. The
    daemon waits and checks again; a one-off run reports it as an error.
    """


class ExecutorError(Exception):
    """Raised when an executor plugin cannot be resolved."""


def resolve_executor(name: str | None) -> type:
    """Discover an executor plugin via the dagctl.executors entry-point group.

    Returns the executor class. Raises ExecutorError if the name is unknown, or
    if no/multiple plugins are installed and none was explicitly selected.
    """
    eps = importlib.metadata.entry_points(group="dagctl.executors")

    if name:
        for ep in eps:
            if ep.name == name:
                return ep.load()
        available = ", ".join(ep.name for ep in eps) or "(none installed)"
        raise ExecutorError(f"Executor '{name}' not found. Available: {available}")

    ep_list = list(eps)
    if not ep_list:
        raise ExecutorError(
            "No dagctl executors installed. Install the SQLMesh executor from a "
            "checkout of https://github.com/scalecraft-dev/dagctl:\n\n"
            "  pip install ./sqlmesh"
        )
    if len(ep_list) > 1:
        available = ", ".join(ep.name for ep in ep_list)
        raise ExecutorError(
            f"Multiple executors installed: {available}. Use --executor to select one."
        )
    return ep_list[0].load()
