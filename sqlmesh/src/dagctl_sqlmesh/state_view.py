"""Views of SQLMesh state sized to what dagctl is doing.

SQLMesh reads and parses every snapshot of an environment whenever it runs or
inspects it. That is the right default for a tool invoked once per run, and
ruinous for one that does it for every task: at a few hundred models it is
several seconds and over a gigabyte, per task, in every worker Job.

Two things here avoid it without changing what SQLMesh does with the result:

- a worker running one task sees an environment that contains just that
  task's model and what is upstream of it;
- the scheduler keeps parsed snapshots between its checks and re-reads only
  their intervals, which are the part that changes.
"""

import logging
from contextlib import contextmanager
from typing import Any

from sqlmesh import Context
from sqlmesh.core import constants as c
from sqlmesh.core.state_sync.base import DelegatingStateSync

logger = logging.getLogger(__name__)


def upstream_closure(env, model_fqn: str) -> set[str]:
    """The model and everything upstream of it, by name, from the environment's
    own listing (no snapshot has to be loaded to work this out)."""
    by_name = {str(info.name): info for info in env.snapshots}
    keep: set[str] = set()
    pending = [model_fqn]
    while pending:
        name = pending.pop()
        if name in keep or name not in by_name:
            continue
        keep.add(name)
        pending.extend(str(parent.name) for parent in by_name[name].parents)
    return keep


class TaskScopedState(DelegatingStateSync):
    """State in which one environment holds only the models a task needs.

    Everything else is passed straight through, including which plan the
    environment is on and whether it is finalized, so SQLMesh still waits for
    a plan in progress and still notices one landing mid-run.
    """

    def __init__(self, state_sync, environment_name: str, keep: set[str]) -> None:
        super().__init__(state_sync)
        self._environment_name = environment_name
        self._keep = keep

    def get_environment(self, environment: str):
        env = self.state_sync.get_environment(environment)
        if env is None or env.name != self._environment_name:
            return env
        return env.copy(
            update={"snapshots_": [s for s in env.snapshots if str(s.name) in self._keep]}
        )


@contextmanager
def scoped_to_task(ctx: Context, env, model_fqn: str):
    """Within the block, SQLMesh sees `env` as just the task's model and its
    upstream models.

    Not when the environment has before_all / after_all statements: SQLMesh
    runs those with every run and hands them the list of models it has
    loaded, and a macro that builds something from that list (grants, a
    manifest) must see all of them.
    """
    full = ctx.state_sync
    if full.get_environment_statements(env.name):
        yield
        return
    ctx._state_sync = TaskScopedState(full, env.name, upstream_closure(env, model_fqn))
    try:
        yield
    finally:
        ctx._state_sync = full


class EnvironmentSnapshots:
    """An environment's parsed snapshots, kept between the scheduler's checks.

    A snapshot's definition never changes once written; what changes is which
    intervals it has. So definitions are parsed once and intervals are
    re-read on every call. Everything is dropped when the environment moves
    to a new plan, which also covers the few other fields a plan can change.
    Only prod is kept this way.
    """

    def __init__(self) -> None:
        self._environment: str | None = None
        self._plan_id: str | None = None
        self._by_id: dict[Any, Any] = {}

    def load(self, ctx: Context, env) -> dict[str, Any]:
        if env.name != c.PROD:
            # Outside prod, whether a snapshot is a preview can change without
            # this environment's plan changing (a prod plan promotes it).
            # Read everything each time.
            self._by_id = {}
            return {
                str(snapshot.name): snapshot
                for snapshot in ctx.state_sync.get_snapshots(env.snapshots).values()
            }
        if (env.name, env.plan_id) != (self._environment, self._plan_id):
            self._by_id = {}
            self._environment, self._plan_id = env.name, env.plan_id

        wanted = {info.snapshot_id: info for info in env.snapshots}
        self._by_id = {sid: s for sid, s in self._by_id.items() if sid in wanted}

        if self._by_id:
            ctx.state_sync.refresh_snapshot_intervals(list(self._by_id.values()))
        missing = [info for sid, info in wanted.items() if sid not in self._by_id]
        if missing:
            self._by_id.update(ctx.state_sync.get_snapshots(missing))

        return {str(snapshot.name): snapshot for snapshot in self._by_id.values()}
