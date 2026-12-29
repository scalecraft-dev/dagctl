"""`dagctl janitor` — remove what the engine has expired."""

import click


@click.command()
@click.option(
    "--project-path",
    default=".",
    envvar="DAGCTL_PROJECT_PATH",
    type=click.Path(exists=True),
    help="Path to the project directory.",
)
@click.option(
    "--executor",
    "executor_name",
    default=None,
    envvar="DAGCTL_EXECUTOR",
    help="Executor plugin name. Auto-detected if not specified.",
)
def janitor(project_path, executor_name):
    """Remove expired environments and unreferenced physical objects.

    `dagctl run` never does this itself, so that a slow cleanup cannot hold up
    scheduling. Run this on a schedule (a daily Kubernetes CronJob is typical)
    for every project the daemon runs; without it expired development
    environments and old model versions are never dropped from the warehouse.

    Only environments and objects whose time-to-live has passed are removed.
    """
    from .executor import ExecutorError, SupportsJanitor, resolve_executor

    try:
        executor_cls = resolve_executor(executor_name)
    except ExecutorError as e:
        raise click.UsageError(str(e))

    executor = executor_cls()
    if not isinstance(executor, SupportsJanitor):
        raise click.ClickException(
            f"The '{executor_cls.__name__}' executor does not support janitor runs."
        )

    try:
        executor.run_janitor(project_path)
    except Exception as e:
        raise click.ClickException(f"Janitor failed: {e}")
    finally:
        close = getattr(executor, "close", None)
        if close:
            close()
    click.echo("Janitor finished.")
