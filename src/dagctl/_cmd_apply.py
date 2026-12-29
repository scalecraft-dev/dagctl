"""`dagctl apply` — apply the project's pending changes to an environment."""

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
    "--environment",
    required=True,
    envvar="DAGCTL_ENVIRONMENT",
    help="Environment to apply to (e.g. prod).",
)
@click.option(
    "--executor",
    "executor_name",
    default=None,
    envvar="DAGCTL_EXECUTOR",
    help="Executor plugin name. Auto-detected if not specified.",
)
@click.option(
    "--skip-backfill",
    is_flag=True,
    help=(
        "Do not fill new or changed models as part of the apply; leave that to "
        "the scheduler. The environment points at the new, still empty, tables "
        "until it has."
    ),
)
@click.option("--skip-tests", is_flag=True, help="Do not run the project's unit tests first.")
def apply(project_path, environment, executor_name, skip_backfill, skip_tests):
    """Make an environment match the project, without prompting.

    Compares the project with the environment and applies the difference:
    new and changed models are created, filled (unless --skip-backfill) and
    made live, and MODELS NO LONGER IN THE PROJECT ARE REMOVED from the
    environment. Does nothing when there is no difference. A project with no
    models at all is refused.

    Only what the change adds or modifies is filled, together with what
    those models read from. Other intervals that are merely due are left to
    the scheduler.

    This is the non-interactive step for a deployment pipeline: put whatever
    review or approval you need in front of the pipeline that runs it. It
    can run while `dagctl run` is scheduling the same environment: work that
    is in flight when the change goes live is planned again against the
    result. If a model the change reads from has due intervals of its own,
    both this command and the scheduler may fill them; use --skip-backfill
    if nothing may ever be filled twice.
    """
    import signal
    import sys

    from .cloud.protection import set_target_environment
    from .executor import ExecutorError, SupportsApply, resolve_executor

    # As the first process in a container, SIGTERM would otherwise be ignored:
    # a replaced apply Job would keep going beside its replacement until it
    # was killed. Exit instead (a query that is already running is waited
    # for first); an interrupted apply is finished by the next one.
    signal.signal(signal.SIGTERM, lambda signum, frame: sys.exit(143))

    # Must happen before the project's config is loaded: a hosted config.py
    # checks environment protection when it asks for the state connection.
    set_target_environment(environment)

    try:
        executor_cls = resolve_executor(executor_name)
    except ExecutorError as e:
        raise click.UsageError(str(e))

    executor = executor_cls()
    if not isinstance(executor, SupportsApply):
        raise click.ClickException(
            f"The '{executor_cls.__name__}' executor does not support applying changes."
        )

    try:
        summary = executor.apply(
            project_path, environment, skip_backfill=skip_backfill, skip_tests=skip_tests
        )
    except Exception as e:
        raise click.ClickException(f"Apply to '{environment}' failed: {e}")
    finally:
        close = getattr(executor, "close", None)
        if close:
            close()
    click.echo(summary)
