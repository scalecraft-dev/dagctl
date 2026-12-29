"""`dagctl logs` — retrieve execution logs for a run or task."""

from pathlib import Path

import click


@click.command()
@click.argument("target", required=False, default=None)
@click.option("--latest", is_flag=True, help="Show logs for the most recent run.")
@click.option(
    "--namespace",
    default=None,
    help="K8s namespace to fetch pod logs from. Overrides dagctl.yaml.",
)
@click.option(
    "--state-db",
    default=None,
    envvar="DAGCTL_STATE_DB",
    type=click.Path(),
    help="Path to SQLite state database.",
)
@click.option(
    "--project-path",
    default=".",
    envvar="DAGCTL_PROJECT_PATH",
    type=click.Path(exists=True),
    help="Path to the project directory.",
)
def logs(target, latest, namespace, state_db, project_path):
    """Retrieve execution logs for a run or task.

    TARGET can be a run_id (shows all tasks) or a task_id (shows one task).
    Use --latest to show logs from the most recent run.

    For K8s-dispatched tasks, retrieves pod logs from the cluster.
    For in-process tasks, shows available state information.
    """
    from ._config_file import default_k8s_namespace
    from ._render import render_task_logs
    from ._state.sqlite import SQLiteBackend

    if not target and not latest:
        raise click.UsageError("Provide a run_id or task_id, or use --latest.")

    db_path = Path(state_db) if state_db else Path(project_path) / ".dagctl" / "state.db"
    if not db_path.exists():
        click.echo("No runs found. State database does not exist.")
        return

    namespace = namespace or default_k8s_namespace(project_path)
    backend = SQLiteBackend(db_path)
    try:
        if latest:
            history = backend.get_task_history(limit=1)
            if not history:
                click.echo("No runs found.")
                return
            target = history[0].run_id

        tasks = backend.get_task_states(target)
        if not tasks:
            tasks = [t for t in backend.get_task_history(limit=100) if t.task_id == target]
            if not tasks:
                click.echo(f"No tasks found for '{target}'.")
                return

        for task in tasks:
            render_task_logs(task, namespace)
    finally:
        backend.close()
