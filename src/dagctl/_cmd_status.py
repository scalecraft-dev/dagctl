"""`dagctl status` — show execution state from the most recent run."""

from pathlib import Path

import click


@click.command()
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
    help="Path to the project directory (used to find default state db).",
)
@click.option(
    "--output",
    "output_format",
    type=click.Choice(["console", "json"]),
    default="console",
    help="Output format.",
)
def status(state_db, project_path, output_format):
    """Show execution state from the most recent run."""
    from ._render import render_status
    from ._state.sqlite import SQLiteBackend

    db_path = Path(state_db) if state_db else Path(project_path) / ".dagctl" / "state.db"

    if not db_path.exists():
        click.echo("No runs found. State database does not exist.")
        click.echo(f"Expected at: {db_path}")
        return

    backend = SQLiteBackend(db_path)
    try:
        history = backend.get_task_history(limit=1)
        if not history:
            click.echo("No runs found.")
            return
        run_id = history[0].run_id
        summary = backend.get_run_summary(run_id)
        tasks = backend.get_task_states(run_id)
    finally:
        backend.close()

    render_status(run_id, summary, tasks, output_format)
